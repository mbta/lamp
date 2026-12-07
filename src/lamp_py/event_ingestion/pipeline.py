"""Ingest RFC-19 events from S3 into Delta and archive completed objects."""

import argparse
from contextlib import closing
import gzip
import hashlib
import json
import logging
import os
from pathlib import Path
import signal
import time
from typing import Any, Iterator

from botocore.exceptions import ClientError
from deltalake import DeltaTable, WriterProperties, write_deltalake
from deltalake.exceptions import TableNotFoundError
import pyarrow as pa

from lamp_py.aws.ecs import check_for_sigterm, handle_ecs_sigterm
from lamp_py.aws.s3 import get_s3_client
from lamp_py.event_ingestion.config import Config, SourceConfig, load_config, s3_location
from lamp_py.event_ingestion.profiling import SourceProfile, measure
from lamp_py.event_ingestion.projection import Projection, SchemaBundle
from lamp_py.event_ingestion.schema_staging import staged_schemas
from lamp_py.runtime_utils.process_logger import ProcessLogger


def write_rows(projection: Projection, rows: list[dict[str, Any]], profile: SourceProfile | None = None) -> None:
    """Insert previously unseen event identities without schema evolution."""
    if not rows:
        return

    with measure(profile, "arrow_conversion"):
        data = projection.table(rows)
    destination = projection.config.destination

    try:
        with measure(profile, "delta_open"):
            target = DeltaTable(destination)
    except TableNotFoundError:
        with measure(profile, "delta_create"):
            write_deltalake(
                destination,
                data,
                mode="error",
                partition_by=projection.partition_columns,
                writer_properties=WriterProperties(compression="ZSTD"),
            )
        return

    if not pa.schema(target.schema().to_arrow()).equals(data.schema):
        raise ValueError(f"Delta schema differs from configured projection for {projection.event_type}")

    if target.metadata().partition_columns != projection.partition_columns:
        raise ValueError(f"Delta partitioning differs from configuration for {projection.event_type}")

    with measure(profile, "delta_merge"):
        (
            target.merge(
                data,
                predicate="target.lamp_row_id = incoming.lamp_row_id",
                source_alias="incoming",
                target_alias="target",
                writer_properties=WriterProperties(compression="ZSTD"),
            )
            .when_not_matched_insert_all()
            .execute()
        )


def reject_constant(_: str) -> None:
    """Reject non-JSON numeric constants accepted by Python's decoder."""
    raise ValueError("Non-finite JSON number")


def read_events(client: Any, bucket: str, key: str, etag: str) -> Iterator[dict[str, Any]]:
    """Stream NDJSON objects or CloudEvent arrays, optionally gzip-compressed."""
    response = client.get_object(Bucket=bucket, Key=key, IfMatch=etag)
    body = response["Body"]
    location = f"s3://{bucket}/{key}"
    with closing(body):
        stream = gzip.GzipFile(fileobj=body) if key.endswith(".gz") else body
        try:
            lines = stream if key.endswith(".gz") else body.iter_lines()
            for line_number, line in enumerate(lines, start=1):
                if not line.strip():
                    continue
                try:
                    value = json.loads(line, parse_constant=reject_constant)
                except (ValueError, UnicodeDecodeError):
                    raise ValueError(f"Invalid NDJSON at {location}, line {line_number}") from None
                events = value if isinstance(value, list) else [value]
                for event in events:
                    if not isinstance(event, dict) or not isinstance(event.get("type"), str):
                        raise ValueError(f"Invalid event envelope at {location}, line {line_number}")
                    yield event
        finally:
            if stream is not body:
                stream.close()


def archive_object(
    client: Any, source: SourceConfig, key: str, etag: str, profile: SourceProfile | None = None
) -> None:
    """Create the archive without overwriting an unrelated object, then remove the input."""
    bucket, prefix = s3_location(source.archive)
    archive_key = prefix + key[len(source.prefix) :]
    revision = hashlib.sha256(json.dumps([source.bucket, key, etag]).encode()).hexdigest()
    with measure(profile, "s3_archive_copy"):
        try:
            client.copy_object(
                Bucket=bucket,
                Key=archive_key,
                CopySource={"Bucket": source.bucket, "Key": key},
                CopySourceIfMatch=etag,
                IfNoneMatch="*",
                MetadataDirective="REPLACE",
                Metadata={"lamp-source-revision": revision},
            )
        except ClientError as error:
            if error.response["ResponseMetadata"]["HTTPStatusCode"] != 412:
                raise
            # A previous attempt may have copied successfully before failing to delete.
            existing = client.head_object(Bucket=bucket, Key=archive_key)
            if existing.get("Metadata", {}).get("lamp-source-revision") != revision:
                raise ValueError(f"Archive collision at s3://{bucket}/{archive_key}") from error
    with measure(profile, "s3_input_delete"):
        client.delete_object(Bucket=source.bucket, Key=key, IfMatch=etag)


class Ingestion:
    """Run serial ingestion; archive an object only after all its Delta writes succeed."""

    def __init__(self, config: Config, client: Any = None) -> None:
        self.config = config
        self.client = get_s3_client() if client is None else client
        with staged_schemas(config.schema_dir, self.client) as schema_dir:
            bundle = SchemaBundle(schema_dir)
            self.projections = {
                event_type: Projection(event_type, table, bundle) for event_type, table in config.tables.items()
            }

    def input_files(self, source: SourceConfig, profile: SourceProfile | None = None) -> Iterator[tuple[str, str, int]]:
        """Yield incoming objects page by page without retaining or sorting the listing."""
        paginator = self.client.get_paginator("list_objects_v2")
        pages = iter(paginator.paginate(Bucket=source.bucket, Prefix=source.prefix))
        while True:
            with measure(profile, "s3_list"):
                page = next(pages, None)
            if page is None:
                break
            for entry in page.get("Contents", []):
                key = entry["Key"]
                if key.endswith("/") and entry["Size"] == 0:
                    continue
                yield key, entry["ETag"], entry["Size"]

    def ingest_source(self, source: SourceConfig, profile: SourceProfile | None = None) -> None:
        """Process each pending object regardless of name or arrival order."""
        for key, etag, size in self.input_files(source, profile):
            check_for_sigterm()
            if profile is not None:
                profile.objects_attempted += 1
                profile.input_bytes += size
            log = ProcessLogger("ingest_cloudevents", source=source.name, object_key=key)
            log.log_start()
            count, ignored = self.ingest_object(source, key, etag, profile)
            log.add_metadata(events=count, ignored_events=ignored, output_rows=count - ignored)
            archive_object(self.client, source, key, etag, profile)
            if profile is not None:
                profile.objects_archived += 1
            log.log_complete()

    def ingest_object(
        self, source: SourceConfig, key: str, etag: str, profile: SourceProfile | None = None
    ) -> tuple[int, int]:
        """Validate the object's events before writing any of its destination tables."""
        rows: dict[str, list[dict[str, Any]]] = {}
        ignored = 0
        count = 0
        with measure(profile, "read_decode_validate"):
            for event in read_events(self.client, source.bucket, key, etag):
                count += 1
                event_type = event["type"]
                if event_type not in source.types:
                    ignored += 1
                    continue
                rows.setdefault(event_type, []).append(self.projections[event_type].row(event))
        if profile is not None:
            profile.events_read += count
            profile.events_routed += count - ignored
        for event_type, batch in rows.items():
            write_rows(self.projections[event_type], batch, profile)
        return count, ignored

    def run_once(self, *, profile: bool = False) -> None:
        """Run one poll across the configured sources, stopping on the first failure."""
        for source in self.config.sources:
            timings = SourceProfile() if profile else None
            completed = False
            try:
                self.ingest_source(source, timings)
                completed = True
            finally:
                if timings is not None:
                    timings.log(source.name, completed)


def start() -> None:
    """CLI entry point for scheduled one-shot runs or a long-running ECS service."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--once", action="store_true", help="Process currently visible objects and exit")
    parser.add_argument("--profile", action="store_true", help="Log stage timings for each source per poll")
    args = parser.parse_args()
    os.environ["SERVICE_NAME"] = "event_ingestion"
    signal.signal(signal.SIGTERM, handle_ecs_sigterm)
    logging.getLogger().setLevel(logging.INFO)
    log = ProcessLogger("event_ingestion")
    log.log_start()
    try:
        config = load_config(args.config)
        ingestion = Ingestion(config)
        while True:
            check_for_sigterm()
            ingestion.run_once(profile=args.profile)
            if args.once:
                break
            for _ in range(config.poll_seconds):
                check_for_sigterm()
                time.sleep(1)
    except Exception as error:
        log.log_failure(error)
        raise
    log.log_complete()
