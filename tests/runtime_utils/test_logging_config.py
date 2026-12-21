import io
import logging
import sys
from typing import Iterator

import pytest

from lamp_py.runtime_utils.logging_config import ProcessErrorFormatter, configure_logging


@pytest.fixture(name="logger")
def fixture_logger(request: pytest.FixtureRequest) -> Iterator[logging.Logger]:
    """A logger isolated from the root logger, so tests don't touch global logging state."""
    logger = logging.getLogger(f"test_logging_config.{request.node.name}")
    logger.propagate = False
    yield logger
    logger.handlers.clear()


def test_configure_logging_preserves_current_output(logger: logging.Logger, capsys: pytest.CaptureFixture[str]) -> None:
    """Info logs go to stderr in the format Python's implicit default setup already produces."""
    configure_logging(logger)

    logger.info("hello")

    assert capsys.readouterr().err == f"INFO:{logger.name}:hello\n"


def test_configure_logging_reuses_stderr_handler(logger: logging.Logger, capsys: pytest.CaptureFixture[str]) -> None:
    """Repeated setup does not add another stderr handler or print a line twice."""
    handler = logging.StreamHandler()
    logger.addHandler(handler)

    configure_logging(logger)
    configure_logging(logger)

    assert logger.handlers == [handler]
    logger.warning("once")
    assert capsys.readouterr().err == f"WARNING:{logger.name}:once\n"


def test_configure_logging_formats_every_stderr_handler(logger: logging.Logger) -> None:
    """Every handler writing to stderr gets the prefix formatter, so no output path drops the uuid."""
    handlers = [logging.StreamHandler(sys.stderr), logging.StreamHandler(sys.stderr)]
    for handler in handlers:
        logger.addHandler(handler)

    configure_logging(logger)

    assert all(isinstance(handler.formatter, ProcessErrorFormatter) for handler in handlers)


def test_configure_logging_preserves_unrelated_handlers(
    logger: logging.Logger, capsys: pytest.CaptureFixture[str]
) -> None:
    """A pre-existing non-stderr handler keeps its records and is not removed or reformatted."""
    output = io.StringIO()
    handler = logging.StreamHandler(output)
    handler.setFormatter(logging.Formatter("other:%(message)s"))
    logger.addHandler(handler)

    configure_logging(logger)
    logger.warning("once")

    assert handler in logger.handlers
    assert output.getvalue() == "other:once\n"
    assert capsys.readouterr().err == f"WARNING:{logger.name}:once\n"


def test_formatter_prefixes_continuation_lines_with_process_uuid() -> None:
    """Each line after the first carries the uuid, so line-splitting collectors keep correlation."""
    try:
        raise ValueError("bad input\nsecond line")
    except ValueError as exception:
        record = logging.LogRecord(
            "root", logging.ERROR, __file__, 1, "status=failed", None, (ValueError, exception, exception.__traceback__)
        )
    record.process_uuid = "abc"

    first, *rest = ProcessErrorFormatter("%(levelname)s:%(message)s").format(record).split("\n")

    assert first == "ERROR:status=failed"
    assert rest[0] == "uuid=abc, Traceback (most recent call last):"
    assert rest[-2:] == ["uuid=abc, ValueError: bad input", "uuid=abc, second line"]
    assert all(line.startswith("uuid=abc, ") for line in rest)


def test_formatter_leaves_records_without_process_uuid_unchanged() -> None:
    """Ordinary log records render exactly as the standard formatter would."""
    record = logging.LogRecord("root", logging.INFO, __file__, 1, "one\ntwo", None, None)

    assert ProcessErrorFormatter("%(message)s").format(record) == "one\ntwo"
