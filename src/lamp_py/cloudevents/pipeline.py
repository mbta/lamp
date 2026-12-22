"""Ingest RFC-19 events from S3 into Delta and archive completed objects."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import gzip
import hashlib
from itertools import batched
import json
import logging
import os
from pathlib import Path
import signal
import time
from typing import Any, Iterator

import boto3
from botocore.config import Config as S3ClientConfig
from botocore.exceptions import ClientError
from deltalake import DeltaTable, WriterProperties, write_deltalake
from deltalake.exceptions import TableNotFoundError
import pyarrow as pa

from lamp_py.aws.ecs import check_for_sigterm, handle_ecs_sigterm
from lamp_py.cloudevents.cloudevent_projection import CloudEventProjection
from lamp_py.cloudevents.config import Config, SourceConfig, load_config, s3_location
from lamp_py.cloudevents.schema_staging import staged_schemas
from lamp_py.runtime_utils.process_logger import ProcessLogger
from lamp_py.utils.schema_tools.json_schema import SchemaBundle

INPUT_FILES_PER_BATCH = 100
READ_WORKERS = 30
ARCHIVE_WORKERS = 30
RowsByType = dict[str, list[dict[str, Any]]]


class InvalidEvent(ValueError):
    """An event failed validation or projection for its claimed type."""

    def __init__(self, event_type: str) -> None:
        self.event_type = event_type
        super().__init__(f"Invalid event of type {event_type}")


class DeferredEvent(InvalidEvent):
    """An event is valid apart from fields not yet declared in the schema."""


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


def archive_object(client: Any, source: SourceConfig, key: str, etag: str) -> None:
    """Create the archive without overwriting an unrelated object, then remove the input."""
    bucket, prefix = s3_location(source.archive)
    archive_key = prefix + key[len(source.prefix) :]
    move_object(client, (source.bucket, key), (bucket, archive_key), etag)


def move_object(client: Any, original: tuple[str, str], destination: tuple[str, str], etag: str) -> None:
    """Copy the same revision without overwriting, then conditionally delete the original."""
    source_bucket, key = original
    bucket, destination_key = destination
    revision = hashlib.sha256(json.dumps([source_bucket, key, etag]).encode()).hexdigest()
    try:
        client.copy_object(
            Bucket=bucket,
            Key=destination_key,
            CopySource={"Bucket": source_bucket, "Key": key},
            CopySourceIfMatch=etag,
            IfNoneMatch="*",
            MetadataDirective="REPLACE",
            Metadata={"lamp-source-revision": revision},
        )
    except ClientError as error:
        if error.response["ResponseMetadata"]["HTTPStatusCode"] != 412:
            raise
        # A previous attempt may have copied successfully before failing to delete.
        existing = client.head_object(Bucket=bucket, Key=destination_key)
        if existing.get("Metadata", {}).get("lamp-source-revision") != revision:
            raise ValueError(f"Move destination collision at s3://{bucket}/{destination_key}") from error
    client.delete_object(Bucket=source_bucket, Key=key, IfMatch=etag)


class Ingestion:
    """Process batches serially and archive their inputs after all Delta writes succeed."""

    def __init__(self, config: Config, client: Any = None) -> None:
        self.config = config
        if client is None:
            # Reads and archives run in separate phases, so only the larger pool matters.
            client = boto3.client("s3", config=S3ClientConfig(max_pool_connections=max(READ_WORKERS, ARCHIVE_WORKERS)))
        self.client = client
        self.delta_tables: dict[str, DeltaTable] = {}
        with staged_schemas(config.schema_dir) as schema_dir:
            bundle = SchemaBundle(schema_dir)
            self.projections = {
                event_type: CloudEventProjection(
                    event_type, table.schema, bundle, event_time=table.event_time, partition=table.partition
                )
                for event_type, table in config.tables.items()
            }

    def write_rows(self, event_type: str, rows: list[dict[str, Any]]) -> None:
        """Append validated rows and reuse the committed Delta snapshot on the next write."""
        projection = self.projections[event_type]
        data = projection.table(rows)
        destination = self.config.tables[event_type].destination
        target = self.delta_tables.get(destination)
        if target is None:
            try:
                target = DeltaTable(destination)
            except TableNotFoundError:
                write_deltalake(
                    destination,
                    data,
                    mode="error",
                    partition_by=projection.partition_columns,
                    writer_properties=WriterProperties(compression="ZSTD"),
                )
                # Creation through a URI does not return a handle. Open it on the next append.
                return

            if not pa.schema(target.schema().to_arrow()).equals(data.schema):
                raise ValueError(f"Delta schema differs from configured projection for {event_type}")
            if target.metadata().partition_columns != projection.partition_columns:
                raise ValueError(f"Delta partitioning differs from configuration for {event_type}")
            self.delta_tables[destination] = target

        write_deltalake(
            target,
            data,
            mode="append",
            partition_by=projection.partition_columns,
            writer_properties=WriterProperties(compression="ZSTD"),
        )

    def input_files(self, source: SourceConfig) -> Iterator[tuple[str, str]]:
        """Yield incoming objects page by page without retaining or sorting the listing."""
        paginator = self.client.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=source.bucket, Prefix=source.prefix):
            for entry in page.get("Contents", []):
                key = entry["Key"]
                if key.endswith("/") and entry["Size"] == 0:
                    continue
                yield key, entry["ETag"]

    def ingest_source(self, source: SourceConfig) -> None:
        """Process full batches and flush any remaining files when the listing ends."""
        for batch in batched(self.input_files(source), INPUT_FILES_PER_BATCH):
            self.ingest_batch(source, batch)

    def ingest_batch(self, source: SourceConfig, batch: tuple[tuple[str, str], ...]) -> None:
        """Validate all inputs, commit once per destination, then archive each input."""
        log = ProcessLogger("ingest_cloudevents", source=source.name, object_keys=",".join(key for key, _ in batch))
        log.log_start()

        check_for_sigterm()
        rows, counts, accepted = self.read_batch(source, batch)
        count, ignored = counts
        log.add_metadata(
            events=count, ignored_events=ignored, output_rows=count - ignored, rejected_files=len(batch) - len(accepted)
        )

        check_for_sigterm()
        for event_type, events in rows.items():
            self.write_rows(event_type, events)
        log.add_metadata(output_written=True)

        if accepted:
            self.archive_batch(source, accepted)
        log.log_complete()

    def read_batch(
        self, source: SourceConfig, batch: tuple[tuple[str, str], ...]
    ) -> tuple[RowsByType, tuple[int, int], list[tuple[str, str]]]:
        """Collect valid files and quarantine files that fail event validation."""
        rows: RowsByType = {}
        accepted: list[tuple[str, str]] = []
        total_count = 0
        total_ignored = 0
        for input_file, (object_rows, count, ignored) in self.read_valid_files(source, batch):
            accepted.append(input_file)
            total_count += count
            total_ignored += ignored
            for event_type, events in object_rows.items():
                rows.setdefault(event_type, []).extend(events)
        return rows, (total_count, total_ignored), accepted

    def read_valid_files(
        self, source: SourceConfig, batch: tuple[tuple[str, str], ...]
    ) -> Iterator[tuple[tuple[str, str], tuple[RowsByType, int, int]]]:
        """Return valid file results, leaving additive changes pending and quarantining invalid files."""
        with ThreadPoolExecutor(max_workers=READ_WORKERS) as pool:
            jobs = [pool.submit(self.read_object, source, key, etag) for key, etag in batch]
            for (key, etag), job in zip(batch, jobs, strict=True):
                try:
                    result = job.result()
                except DeferredEvent as error:
                    logging.info(
                        "Leaving file %r in the incoming prefix without ingesting: undeclared fields for %r",
                        key,
                        error.event_type,
                    )
                except InvalidEvent as error:
                    self.quarantine_object(source, key, etag, error.event_type)
                else:
                    yield (key, etag), result

    def quarantine_object(self, source: SourceConfig, key: str, etag: str, event_type: str) -> None:
        """Move an invalid file directly under the source's error prefix."""
        bucket, prefix = s3_location(source.error)
        error_key = prefix + key.rsplit("/", 1)[-1]
        move_object(self.client, (source.bucket, key), (bucket, error_key), etag)
        logging.warning(
            "Quarantined file %r after validation failed for %r: s3://%s/%s", key, event_type, bucket, error_key
        )

    def archive_batch(self, source: SourceConfig, batch: list[tuple[str, str]]) -> None:
        """Run independent copy/delete jobs and propagate failures to the ingestion loop."""
        with ThreadPoolExecutor(max_workers=ARCHIVE_WORKERS) as pool:
            jobs = [pool.submit(archive_object, self.client, source, key, etag) for key, etag in batch]
            for job in jobs:
                job.result()

    def read_object(self, source: SourceConfig, key: str, etag: str) -> tuple[RowsByType, int, int]:
        """Read, route, and validate one input object."""
        rows: RowsByType = {}
        ignored = 0
        count = 0
        deferred_type = None
        for event in read_events(self.client, source.bucket, key, etag):
            count += 1
            event_type = event["type"]
            if event_type not in source.types:
                ignored += 1
                continue
            projection = self.projections[event_type]
            try:
                rows.setdefault(event_type, []).append(projection.row(event))
            except (ValueError, OverflowError) as error:
                if not projection.has_only_undeclared_fields(event):
                    raise InvalidEvent(event_type) from error
                deferred_type = deferred_type or event_type

        if deferred_type is not None:
            raise DeferredEvent(deferred_type)
        return rows, count, ignored

    def run_once(self) -> None:
        """Run one poll across the configured sources, stopping on the first failure."""
        for source in self.config.sources:
            self.ingest_source(source)


def start() -> None:
    """CLI entry point for scheduled one-shot runs or a long-running ECS service."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, help="Override the packaged ${ENVIRONMENT}_config.json")
    parser.add_argument("--once", action="store_true", help="Process currently visible objects and exit")
    args = parser.parse_args()
    config_path = args.config
    if config_path is None:
        environment = os.getenv("ENVIRONMENT")
        if not environment:
            parser.error("set ENVIRONMENT or provide --config")
        config_path = Path(__file__).resolve().with_name(f"{environment}_config.json")

    os.environ["SERVICE_NAME"] = "event_ingestion"
    signal.signal(signal.SIGTERM, handle_ecs_sigterm)
    logging.getLogger().setLevel(logging.INFO)
    log = ProcessLogger("event_ingestion")
    log.log_start()
    try:
        config = load_config(config_path)
        ingestion = Ingestion(config)
        while True:
            check_for_sigterm()
            ingestion.run_once()
            if args.once:
                break
            for _ in range(config.poll_seconds):
                check_for_sigterm()
                time.sleep(1)
    except Exception as error:
        log.log_failure(error)
        raise
    log.log_complete()
