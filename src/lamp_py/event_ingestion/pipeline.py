"""S3-only RFC-19 ingestion with monotonic discovery and retry-safe Delta writes."""

import argparse
from contextlib import closing
from dataclasses import asdict
import gzip
import hashlib
import json
import logging
import os
from pathlib import Path
import re
import signal
import time
from typing import Any, Iterator

from botocore.exceptions import ClientError
from deltalake import DeltaTable, WriterProperties, write_deltalake
from deltalake.exceptions import TableNotFoundError
import pyarrow as pa

from lamp_py.aws.ecs import check_for_sigterm, handle_ecs_sigterm
from lamp_py.aws.s3 import get_s3_client
from lamp_py.event_ingestion.config import Config, SourceConfig, load_config
from lamp_py.event_ingestion.projection import Projection, SchemaBundle
from lamp_py.runtime_utils.process_logger import ProcessLogger


def write_rows(projection: Projection, rows: list[dict[str, Any]]) -> None:
    """Insert previously unseen event/expansion identities without schema evolution."""
    if not rows:
        return
    data = projection.table(rows)
    destination = projection.config.destination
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
        return
    if not pa.schema(target.schema().to_arrow()).equals(data.schema):
        raise ValueError(f"Delta schema differs from configured projection for {projection.event_type}")
    if target.metadata().partition_columns != projection.partition_columns:
        raise ValueError(f"Delta partitioning differs from configuration for {projection.event_type}")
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
    with closing(response["Body"]) as body:
        stream = gzip.GzipFile(fileobj=body) if key.endswith(".gz") else body
        try:
            lines = stream if key.endswith(".gz") else body.iter_lines()
            for line_number, line in enumerate(lines, start=1):
                if not line.strip():
                    continue
                try:
                    value = json.loads(line, parse_constant=reject_constant)
                except (ValueError, UnicodeDecodeError):
                    raise ValueError(f"Invalid NDJSON at s3://{bucket}/{key}, line {line_number}") from None
                events = value if isinstance(value, list) else [value]
                for event in events:
                    if not isinstance(event, dict) or not isinstance(event.get("type"), str):
                        raise ValueError(f"Invalid event envelope at s3://{bucket}/{key}, line {line_number}")
                    yield event
        finally:
            if stream is not body:
                stream.close()


class Ingestion:
    """Run serial ingestion; checkpoint only after every table in an object succeeds."""

    def __init__(self, config: Config, client: Any) -> None:
        self.config = config
        self.client = client
        bundle = SchemaBundle(config.schema_dir)
        self.projections = {
            event_type: Projection(event_type, table, bundle) for event_type, table in config.tables.items()
        }
        self.fingerprints = {
            source.name: hashlib.sha256(
                json.dumps(
                    {
                        "source": asdict(source),
                        "tables": {name: asdict(config.tables[name]) for name in source.types},
                        "schemas": bundle.digest,
                    },
                    sort_keys=True,
                ).encode()
            ).hexdigest()
            for source in config.sources
        }

    def checkpoint_key(self, source: SourceConfig) -> str:
        """Return a source-specific checkpoint object outside the input prefix."""
        return f"{self.config.checkpoint_prefix.rstrip('/')}/{source.name}.json"

    def read_checkpoint(self, source: SourceConfig) -> tuple[dict[str, Any], str | None]:
        """Only a missing checkpoint starts fresh; access/corruption errors stop ingestion."""
        try:
            response = self.client.get_object(Bucket=self.config.checkpoint_bucket, Key=self.checkpoint_key(source))
        except ClientError as error:
            if error.response["Error"]["Code"] not in ("NoSuchKey", "404"):
                raise
            return {"fingerprint": self.fingerprints[source.name], "cursor": None, "objects": {}}, None
        with closing(response["Body"]) as body:
            state = json.load(body)
        if state["fingerprint"] != self.fingerprints[source.name]:
            raise ValueError(f"Configuration/schema changed for {source.name}; an explicit replay/reset is required")
        if not isinstance(state["objects"], dict) or not (state["cursor"] is None or isinstance(state["cursor"], str)):
            raise ValueError(f"Invalid checkpoint for {source.name}")
        return state, response["ETag"]

    def save_checkpoint(self, source: SourceConfig, state: dict[str, Any], etag: str | None) -> str:
        """Conditionally persist progress to detect concurrent workers/reset attempts."""
        condition = {"IfNoneMatch": "*"} if etag is None else {"IfMatch": etag}
        response = self.client.put_object(
            Bucket=self.config.checkpoint_bucket,
            Key=self.checkpoint_key(source),
            Body=json.dumps(state, sort_keys=True).encode(),
            ContentType="application/json",
            **condition,
        )
        return response["ETag"]

    def objects(self, source: SourceConfig) -> list[tuple[str, str, str]]:
        """Discover immutable objects using a source-defined key cursor, not S3 modification time."""
        result = []
        pattern = re.compile(source.key_pattern)
        paginator = self.client.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=source.bucket, Prefix=source.prefix):
            for entry in page.get("Contents", []):
                key = entry["Key"]
                if key.endswith("/"):
                    continue
                match = pattern.fullmatch(key[len(source.prefix) :])
                if match is None:
                    raise ValueError(f"Object does not match source key_pattern: s3://{source.bucket}/{key}")
                cursor = match.group("cursor")
                source.order(cursor)
                result.append((cursor, key, entry["ETag"]))
        return sorted(result, key=lambda item: (source.order(item[0]), item[1]))

    def ingest_source(self, source: SourceConfig) -> None:
        """Consume new objects, retaining all processed identities at the current cursor boundary."""
        state, state_etag = self.read_checkpoint(source)
        discovered = self.objects(source)
        if not discovered:
            return
        ceiling = source.order(discovered[-1][0])
        # S3 pagination is not a snapshot. Once C is observed, the source contract
        # closes all cursors below C; a second listing can safely enumerate them.
        for cursor, key, etag in self.objects(source):
            check_for_sigterm()
            if source.order(cursor) > ceiling:
                break
            lower = state["cursor"] if state["cursor"] is not None else source.start_at
            if lower is not None and source.order(cursor) < source.order(lower):
                continue
            same_boundary = state["cursor"] is not None and source.order(cursor) == source.order(state["cursor"])
            previous_etag = state["objects"].get(key) if same_boundary else None
            if previous_etag is not None:
                if previous_etag != etag:
                    raise ValueError(f"Previously processed S3 object changed: s3://{source.bucket}/{key}")
                continue
            log = ProcessLogger("ingest_cloudevents", source=source.name, object_key=key, cursor=cursor)
            log.log_start()
            self.ingest_object(source, key, etag, log)
            if not same_boundary:
                state["objects"] = {}
            state["cursor"] = cursor
            state["objects"][key] = etag
            state_etag = self.save_checkpoint(source, state, state_etag)
            log.log_complete()

    def ingest_object(self, source: SourceConfig, key: str, etag: str, log: ProcessLogger) -> None:
        """Validate the object's events before writing any of its destination tables."""
        rows: dict[str, list[dict[str, Any]]] = {}
        ignored = 0
        count = 0
        for event in read_events(self.client, source.bucket, key, etag):
            count += 1
            event_type = event["type"]
            if event_type not in source.types:
                ignored += 1
                continue
            rows.setdefault(event_type, []).extend(self.projections[event_type].rows(event))
        for event_type, batch in rows.items():
            write_rows(self.projections[event_type], batch)
        log.add_metadata(events=count, ignored_events=ignored, output_rows=sum(map(len, rows.values())))

    def run_once(self) -> None:
        """Run one poll across the configured sources, stopping on the first failure."""
        for source in self.config.sources:
            self.ingest_source(source)


def start() -> None:
    """CLI entry point for scheduled one-shot runs or a long-running ECS service."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--once", action="store_true", help="Process currently visible objects and exit")
    args = parser.parse_args()
    os.environ["SERVICE_NAME"] = "event_ingestion"
    signal.signal(signal.SIGTERM, handle_ecs_sigterm)
    logging.getLogger().setLevel(logging.INFO)
    log = ProcessLogger("event_ingestion")
    log.log_start()
    try:
        config = load_config(args.config)
        ingestion = Ingestion(config, get_s3_client())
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
