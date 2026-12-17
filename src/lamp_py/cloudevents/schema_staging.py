"""Stage a fresh local snapshot of the configured JSON Schema bundle."""

from contextlib import contextmanager
from pathlib import Path
import shutil
from tempfile import TemporaryDirectory
from typing import Iterator

SCHEMA_STAGING_ROOT = Path("/tmp/lamp-event-ingestion-schemas")


@contextmanager
def staged_schemas(source: Path) -> Iterator[Path]:
    """Snapshot local schemas under the fixed staging root for startup compilation."""
    if not source.is_dir():
        raise NotADirectoryError(f"Local schema_dir is not a directory: {source}")
    SCHEMA_STAGING_ROOT.mkdir(mode=0o700, parents=True, exist_ok=True)
    with TemporaryDirectory(dir=SCHEMA_STAGING_ROOT) as staging:
        directory = Path(staging)
        for path in source.rglob("*.json"):
            if path.is_file():
                target = directory / path.relative_to(source)
                target.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(path, target)
        if not any(directory.rglob("*.json")):
            raise ValueError(f"No JSON schemas found in schema_dir: {source}")
        yield directory
