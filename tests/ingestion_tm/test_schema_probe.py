import logging
from collections.abc import Callable
from dataclasses import dataclass
from unittest.mock import MagicMock

import pyarrow
import pytest
import sqlalchemy as sa

from lamp_py.ingestion_tm import schema_probe


@dataclass
class FakeJob:
    """Minimal TMExport shape used by the probe."""

    tm_table: str
    columns: list[str]

    @property
    def export_schema(self) -> pyarrow.Schema:
        """Expected columns; types are not compared by the probe."""
        return pyarrow.schema([(name, pyarrow.int64()) for name in self.columns])


def test_probe_warns_per_table_and_continues(monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture) -> None:
    """Each table problem is isolated, and the connection is disposed once."""
    jobs = [
        FakeJob("TMMain.dbo.READY", ["ID"]),
        FakeJob("TMMain.dbo.MISSING_COLUMN", ["ID", "NAME"]),
        FakeJob("TMDailyLog.dbo.INVISIBLE", ["ID"]),
        FakeJob("TMDailyLog.dbo.FORBIDDEN", ["ID"]),
        FakeJob("Other.dbo.UNSUPPORTED", ["ID"]),
    ]
    responses: dict[str, list[dict[str, str]] | Exception] = {
        "READY": [{"COLUMN_NAME": "id", "DATA_TYPE": "bigint"}, {"COLUMN_NAME": "EXTRA", "DATA_TYPE": "varchar"}],
        "MISSING_COLUMN": [{"COLUMN_NAME": "ID", "DATA_TYPE": "int"}],
        "INVISIBLE": [],
        "FORBIDDEN": PermissionError("access denied"),
    }
    queried: list[str] = []

    def select_as_list(query: sa.TextClause) -> list[dict[str, str]]:
        table = query.compile().params["table_name"]
        queried.append(table)
        response = responses[table]
        if isinstance(response, Exception):
            raise response
        return response

    db = MagicMock()
    db.select_as_list.side_effect = select_as_list
    factory = MagicMock(return_value=db)
    monkeypatch.setattr(schema_probe, "MSSQLManager", factory)
    monkeypatch.setattr(schema_probe, "get_ingestion_jobs", lambda: jobs)

    with caplog.at_level(logging.INFO):
        schema_probe.probe_v29_schema("v29-host", 14330)

    factory.assert_called_once_with(host="v29-host", port=14330)
    assert queried == ["READY", "MISSING_COLUMN", "INVISIBLE", "FORBIDDEN"]
    warnings = [record.getMessage() for record in caplog.records if record.levelno == logging.WARNING]
    assert len(warnings) == 5  # four table warnings and one non-successful summary
    assert "columns=['id:bigint', 'EXTRA:varchar']" in caplog.text
    assert "columns=['ID:int']" in caplog.text
    assert "tables_checked=5, tables_warned=4" in caplog.text
    assert any("4 of 5 tables warned" in message for message in warnings)
    assert any("TMMain.dbo.MISSING_COLUMN is missing columns: ['NAME']" in message for message in warnings)
    assert any("TMDailyLog.dbo.INVISIBLE has no visible columns" in message for message in warnings)
    assert any("access denied" in message for message in warnings)
    assert any("Unsupported TransitMaster database: Other" in message for message in warnings)
    db.engine.dispose.assert_called_once()


def test_probe_logs_successful_summary(monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture) -> None:
    """A complete schema check is distinguishable from a partial check."""
    job = FakeJob("TMMain.dbo.READY", ["ID"])
    db = MagicMock()
    db.select_as_list.return_value = [{"COLUMN_NAME": "ID", "DATA_TYPE": "bigint"}]
    monkeypatch.setattr(schema_probe, "MSSQLManager", MagicMock(return_value=db))
    monkeypatch.setattr(schema_probe, "get_ingestion_jobs", lambda: [job])

    with caplog.at_level(logging.INFO):
        schema_probe.probe_v29_schema("v29-host", 14330)

    assert "tables_checked=1, tables_warned=0" in caplog.text
    assert "columns=['ID:bigint']" in caplog.text
    assert not [record for record in caplog.records if record.levelno >= logging.WARNING]
    db.engine.dispose.assert_called_once()


def _unreachable_server(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(schema_probe, "MSSQLManager", MagicMock(side_effect=ConnectionError("v29 unreachable")))


def _cleanup_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    db = MagicMock()
    db.engine.dispose.side_effect = OSError("close failed")
    monkeypatch.setattr(schema_probe, "MSSQLManager", MagicMock(return_value=db))
    monkeypatch.setattr(schema_probe, "get_ingestion_jobs", lambda: [])


@pytest.mark.parametrize(
    ("configure_failure", "expected_warnings"),
    [
        pytest.param(_unreachable_server, ["v29 unreachable"], id="connection-error"),
        pytest.param(_cleanup_fails, ["close failed", "cleanup_ok=False"], id="cleanup-error"),
    ],
)
def test_probe_failures_are_warnings(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    configure_failure: Callable[[pytest.MonkeyPatch], None],
    expected_warnings: list[str],
) -> None:
    """Connection and cleanup failures are logged as warnings and never raised."""
    configure_failure(monkeypatch)

    with caplog.at_level(logging.WARNING):
        schema_probe.probe_v29_schema("v29-host", 14330)

    for warning in expected_warnings:
        assert warning in caplog.text
    assert not [record for record in caplog.records if record.levelno >= logging.ERROR]
