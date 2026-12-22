"""Tests for CloudEvent ingestion config selection at startup."""

from pathlib import Path
import sys

import pytest
from pytest_mock import MockerFixture

from lamp_py.cloudevents import pipeline


@pytest.mark.parametrize(
    ("environment", "override"),
    [("staging", None), ("prod", None), ("prod", "local.json"), (None, "local.json")],
)
def test_start_selects_config(
    environment: str | None,
    override: str | None,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    mocker: MockerFixture,
) -> None:
    """Use a package-relative config by default and honor explicit overrides."""
    args = ["cloudevents", "--once"]
    if override is not None:
        args.extend(["--config", override])
        expected = Path(override)
    else:
        expected = Path(pipeline.__file__).resolve().parent / f"{environment}_config.json"
    monkeypatch.setattr(sys, "argv", args)
    monkeypatch.chdir(tmp_path)
    if environment is None:
        monkeypatch.delenv("ENVIRONMENT", raising=False)
    else:
        monkeypatch.setenv("ENVIRONMENT", environment)
    monkeypatch.setenv("SERVICE_NAME", "test")
    load_config = mocker.patch.object(pipeline, "load_config")
    mocker.patch.object(pipeline, "Ingestion")
    mocker.patch.object(pipeline, "ProcessLogger")
    mocker.patch.object(pipeline, "check_for_sigterm")
    mocker.patch.object(pipeline.signal, "signal")
    mocker.patch.object(pipeline, "logging")

    pipeline.start()

    load_config.assert_called_once_with(expected)


def test_start_requires_environment_or_config(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Show a CLI usage error instead of trying to load a config for a missing environment."""
    monkeypatch.setattr(sys, "argv", ["cloudevents"])
    monkeypatch.delenv("ENVIRONMENT", raising=False)

    with pytest.raises(SystemExit) as error:
        pipeline.start()

    assert error.value.code == 2
    assert "set ENVIRONMENT or provide --config" in capsys.readouterr().err
