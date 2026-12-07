"""Bounded wall-clock timing for one event source during one poll."""

from contextlib import contextmanager, nullcontext
from dataclasses import asdict, dataclass
import json
import logging
from time import perf_counter
from typing import ContextManager, Iterator


@dataclass
class StageTiming:
    """Aggregate timings without retaining per-object samples."""

    calls: int = 0
    total_ms: float = 0.0
    max_ms: float = 0.0

    def record(self, elapsed_ms: float) -> None:
        """Accumulate one timed invocation."""
        self.calls += 1
        self.total_ms += elapsed_ms
        self.max_ms = max(self.max_ms, elapsed_ms)


class SourceProfile:
    """Summarize ingestion work independently of the size of the backlog."""

    def __init__(self) -> None:
        self.start = perf_counter()
        self.objects_attempted = 0
        self.objects_archived = 0
        self.input_bytes = 0
        self.events_read = 0
        self.events_routed = 0
        self.stages: dict[str, StageTiming] = {}

    @contextmanager
    def measure(self, stage: str) -> Iterator[None]:
        """Record time even if the operation fails."""
        start = perf_counter()
        try:
            yield
        finally:
            elapsed_ms = (perf_counter() - start) * 1000
            self.stages.setdefault(stage, StageTiming()).record(elapsed_ms)

    def log(self, source: str, completed: bool) -> None:
        """Emit one machine-readable summary without event contents or object keys."""
        logging.info(
            "event_ingestion_profile %s",
            json.dumps(
                {
                    "source": source,
                    "status": "complete" if completed else "incomplete",
                    "elapsed_ms": (perf_counter() - self.start) * 1000,
                    "objects_attempted": self.objects_attempted,
                    "objects_archived": self.objects_archived,
                    "input_bytes": self.input_bytes,
                    "events_read": self.events_read,
                    "events_routed": self.events_routed,
                    "stages": {stage: asdict(timing) for stage, timing in self.stages.items()},
                }
            ),
        )


def measure(profile: SourceProfile | None, stage: str) -> ContextManager[None]:
    """Time a stage only when profiling is enabled."""
    return nullcontext() if profile is None else profile.measure(stage)
