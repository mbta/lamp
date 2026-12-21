import logging
import sys

# Python's default logging format (what logging.basicConfig and Alembic's config produce), so
# configuring logging explicitly doesn't change what Lamp already writes to stderr.
LOG_FORMAT = "%(levelname)s:%(name)s:%(message)s"


class ProcessErrorFormatter(logging.Formatter):
    """Prefix continuation lines of process failures for line-splitting log collectors."""

    def format(self, record: logging.LogRecord) -> str:
        text = super().format(record)
        process_uuid = getattr(record, "process_uuid", None)
        if process_uuid is None:
            return text
        first, *rest = text.split("\n")
        return "\n".join([first, *(f"uuid={process_uuid}, {line}" for line in rest)])


def configure_logging(logger: logging.Logger | None = None) -> None:
    """
    Log INFO and above to stderr, prefixing process-failure traceback lines with the process uuid.

    Sets the logger (root by default) to INFO and applies ProcessErrorFormatter to every handler
    writing to stderr, adding one if there is none. Other handlers are left untouched. Safe to
    call repeatedly, e.g. after Alembic replaces the root handler.
    """
    target = logger or logging.getLogger()
    target.setLevel(logging.INFO)
    stderr_handlers = [
        handler
        for handler in target.handlers
        if isinstance(handler, logging.StreamHandler) and handler.stream is sys.stderr
    ]
    for handler in stderr_handlers:
        handler.setFormatter(ProcessErrorFormatter(LOG_FORMAT))

    if not stderr_handlers:
        handler = logging.StreamHandler(sys.stderr)
        handler.setFormatter(ProcessErrorFormatter(LOG_FORMAT))
        target.addHandler(handler)
