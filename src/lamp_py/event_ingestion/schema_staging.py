"""Stage a fresh local snapshot of the configured JSON Schema bundle."""

from contextlib import closing, contextmanager
from pathlib import Path
import shutil
from tempfile import TemporaryDirectory
from typing import Any, Iterator

SCHEMA_STAGING_ROOT = Path("/tmp/lamp-event-ingestion-schemas")


def copy_s3_schemas(source: str, directory: Path, client: Any) -> None:
    """Preserve relative paths without permitting S3 keys to escape the staging directory."""
    bucket, _, prefix = source.removeprefix("s3://").partition("/")
    if not bucket or not prefix.strip("/"):
        raise ValueError("S3 schema_dir must specify a bucket and directory prefix")
    prefix = prefix.rstrip("/") + "/"
    paginator = client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if not key.endswith(".json"):
                continue
            relative = key[len(prefix) :]
            if any(part in ("", ".", "..") or "\0" in part for part in relative.split("/")):
                raise ValueError(f"Invalid relative schema object key: {relative}")
            target = directory / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            response = client.get_object(Bucket=bucket, Key=key, IfMatch=obj["ETag"])
            with closing(response["Body"]) as body, target.open("xb") as output:
                shutil.copyfileobj(body, output)


@contextmanager
def staged_schemas(source: Path | str, client: Any) -> Iterator[Path]:
    """Snapshot local or S3 schemas under the fixed staging root for startup compilation."""
    SCHEMA_STAGING_ROOT.mkdir(mode=0o700, parents=True, exist_ok=True)
    with TemporaryDirectory(dir=SCHEMA_STAGING_ROOT) as staging:
        directory = Path(staging)
        if str(source).startswith("s3://"):
            copy_s3_schemas(str(source), directory, client)
        else:
            local = Path(source)
            if not local.is_dir():
                raise NotADirectoryError(f"Local schema_dir is not a directory: {local}")
            for path in local.rglob("*.json"):
                if path.is_file():
                    target = directory / path.relative_to(local)
                    target.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copyfile(path, target)
        if not any(directory.rglob("*.json")):
            raise ValueError(f"No JSON schemas found in schema_dir: {source}")
        yield directory
