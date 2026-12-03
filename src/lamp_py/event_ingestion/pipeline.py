"""S3 or local RFC-19 ingestion with monotonic discovery and retry-safe Delta writes."""

import argparse
from contextlib import closing
from dataclasses import asdict
import gzip
import hashlib
from io import BytesIO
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
from lamp_py.event_ingestion.config import Config, SourceConfig, load_config
from lamp_py.event_ingestion import local
from lamp_py.event_ingestion.projection import Projection, SchemaBundle
from lamp_py.event_ingestion.schema_staging import staged_schemas
from lamp_py.runtime_utils.process_logger import ProcessLogger


def write_rows(projection: Projection, rows: list[dict[str, Any]]) -> None:
    """Insert previously unseen event identities without schema evolution."""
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


def read_events(client: Any, bucket: str | None, key: str, etag: str) -> Iterator[dict[str, Any]]:
    """Stream NDJSON objects or CloudEvent arrays, optionally gzip-compressed."""
    if bucket:
        response = client.get_object(Bucket=bucket, Key=key, IfMatch=etag)
        body = response["Body"]
        location = f"s3://{bucket}/{key}"
    else:
        data = Path(key).read_bytes()
        if local.digest(data) != etag:
            raise ValueError(f"Local input file changed since discovery: {key}")
        body = BytesIO(data)
        location = key
    with closing(body):
        stream = gzip.GzipFile(fileobj=body) if key.endswith(".gz") else body
        try:
            lines = body.iter_lines() if bucket and not key.endswith(".gz") else stream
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


class Ingestion:
    """Run serial ingestion; checkpoint only after every table in an object succeeds."""

    def __init__(self, config: Config, client: Any = None) -> None:
        self.config = config
        self.client = client
        if self.client is None and (
            str(config.schema_dir).startswith("s3://")
            or config.checkpoint_bucket
            or any(source.bucket for source in config.sources)
        ):
            self.client = get_s3_client()
        with staged_schemas(config.schema_dir, self.client) as schema_dir:
            bundle = SchemaBundle(schema_dir)
            self.projections = {
                event_type: Projection(event_type, table, bundle) for event_type, table in config.tables.items()
            }
        self.fingerprints = {
            source.name: hashlib.sha256(
                json.dumps(
                    {
                        "layout": "full-event-v1",
                        "ordering": "relative-key-v1",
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
        if self.config.checkpoint_dir:
            return str(Path(self.config.checkpoint_dir) / f"{source.name}.json")
        return f"{self.config.checkpoint_prefix.rstrip('/')}/{source.name}.json"

    def checkpoint_content(self, source: SourceConfig) -> tuple[bytes, str] | None:
        """Read a local or S3 checkpoint, distinguishing absence from access errors."""
        if self.config.checkpoint_dir:
            return local.read_checkpoint(Path(self.checkpoint_key(source)))
        try:
            response = self.client.get_object(Bucket=self.config.checkpoint_bucket, Key=self.checkpoint_key(source))
        except ClientError as error:
            if error.response["Error"]["Code"] not in ("NoSuchKey", "404"):
                raise
            return None
        with closing(response["Body"]) as body:
            return body.read(), response["ETag"]

    def read_checkpoint(self, source: SourceConfig) -> tuple[dict[str, Any], str | None]:
        """Only a missing checkpoint starts fresh; access/corruption errors stop ingestion."""
        content = self.checkpoint_content(source)
        if content is None:
            return {"fingerprint": self.fingerprints[source.name], "last_key": None, "last_etag": None}, None
        data, etag = content
        state = json.loads(data)
        if state["fingerprint"] != self.fingerprints[source.name]:
            raise ValueError(f"Configuration/schema changed for {source.name}; an explicit replay/reset is required")
        if not (
            (state["last_key"] is None and state["last_etag"] is None)
            or (isinstance(state["last_key"], str) and isinstance(state["last_etag"], str))
        ):
            raise ValueError(f"Invalid checkpoint for {source.name}")
        return state, etag

    def save_checkpoint(self, source: SourceConfig, state: dict[str, Any], etag: str | None) -> str:
        """Conditionally persist progress to detect concurrent workers/reset attempts."""
        if self.config.checkpoint_dir:
            return local.save_checkpoint(
                Path(self.checkpoint_key(source)), json.dumps(state, sort_keys=True).encode(), etag
            )
        condition = {"IfNoneMatch": "*"} if etag is None else {"IfMatch": etag}
        response = self.client.put_object(
            Bucket=self.config.checkpoint_bucket,
            Key=self.checkpoint_key(source),
            Body=json.dumps(state, sort_keys=True).encode(),
            ContentType="application/json",
            **condition,
        )
        return response["ETag"]

    def input_files(self, source: SourceConfig) -> Iterator[tuple[str, str, str]]:
        """List relative names, read locations and content identities from either storage backend."""
        if source.path:
            root = Path(source.path)
            if root.is_file():
                yield root.name, str(root), local.digest(root.read_bytes())
            elif root.is_dir():
                for path in root.rglob("*"):
                    if path.is_file():
                        yield path.relative_to(root).as_posix(), str(path), local.digest(path.read_bytes())
            else:
                raise FileNotFoundError(f"Local input path does not exist: {root}")
            return
        paginator = self.client.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=source.bucket, Prefix=source.prefix):
            for entry in page.get("Contents", []):
                key = entry["Key"]
                if key.endswith("/"):
                    continue
                yield key[len(source.prefix) :], key, entry["ETag"]

    def objects(self, source: SourceConfig) -> list[tuple[str, str, str]]:
        """Return inputs ordered lexicographically by their complete relative paths."""
        return sorted(self.input_files(source))

    def ingest_source(self, source: SourceConfig) -> None:
        """Consume new objects and checkpoint only the last completed relative key."""
        state, state_etag = self.read_checkpoint(source)
        discovered = self.objects(source)
        if not discovered:
            return
        ceiling = discovered[-1][0]
        # Listings are not snapshots. Once the ceiling is visible, the source
        # contract closes all lower keys; a second listing can enumerate them.
        for relative, key, etag in self.objects(source):
            check_for_sigterm()
            if relative > ceiling:
                break
            lower = state["last_key"] if state["last_key"] is not None else source.start_at
            if lower is not None and relative < lower:
                continue
            if relative == state["last_key"]:
                if etag != state["last_etag"]:
                    raise ValueError(f"Previously processed input object changed: {key}")
                continue
            log = ProcessLogger("ingest_cloudevents", source=source.name, object_key=key)
            log.log_start()
            self.ingest_object(source, key, etag, log)
            state["last_key"] = relative
            state["last_etag"] = etag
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
            rows.setdefault(event_type, []).append(self.projections[event_type].row(event))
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
