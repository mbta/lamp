"""Local input snapshots and atomic checkpoints for single-worker ingestion."""

import hashlib
import os
from pathlib import Path
import tempfile


def digest(data: bytes) -> str:
    """Identify an immutable local file by its contents, not its modification time."""
    return hashlib.sha256(data).hexdigest()


def read_checkpoint(path: Path) -> tuple[bytes, str] | None:
    """Only a missing file represents a fresh checkpoint."""
    try:
        data = path.read_bytes()
    except FileNotFoundError:
        return None
    return data, digest(data)


def save_checkpoint(path: Path, data: bytes, expected: str | None) -> str:
    """Replace a checkpoint atomically; callers must run only one local worker."""
    path.parent.mkdir(parents=True, exist_ok=True)
    current = read_checkpoint(path)
    if (current[1] if current else None) != expected:
        raise ValueError("Local checkpoint changed since it was read")
    # A temporary sibling keeps replacement atomic on the same filesystem.
    with tempfile.NamedTemporaryFile(dir=path.parent, prefix=".checkpoint-", delete=False) as temporary:
        temporary_path = Path(temporary.name)
        try:
            temporary.write(data)
            temporary.flush()
            os.fsync(temporary.fileno())
            temporary.close()
            os.replace(temporary_path, path)
        finally:
            temporary_path.unlink(missing_ok=True)
    return digest(data)
