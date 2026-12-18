from contextlib import nullcontext
from unittest.mock import Mock, call

import pytest

from lamp_py.__version__ import VERSION
from lamp_py.runtime_utils import env_validation
from lamp_py.runtime_utils.env_validation import initialize_sentry, validate_environment

REQUIRED = ["VAR_A", "VAR_B", "VAR_C"]


@pytest.mark.parametrize(
    ("missing", "expectation"),
    [
        pytest.param([], nullcontext(), id="all-present"),
        pytest.param(
            ["VAR_B", "VAR_C"],
            pytest.raises(EnvironmentError, match=r"\['VAR_B', 'VAR_C'\]"),
            id="reports-every-missing-name",
        ),
    ],
)
def test_validate_environment_required_variables(
    monkeypatch: pytest.MonkeyPatch, missing: list[str], expectation: pytest.RaisesExc
) -> None:
    """Validation passes when every required name is set and reports all missing names otherwise."""
    monkeypatch.setenv("SERVICE_NAME", "test")
    for name in REQUIRED:
        monkeypatch.setenv(name, "value")
    for name in missing:
        monkeypatch.delenv(name)

    with expectation:
        validate_environment(required_variables=REQUIRED.copy())


@pytest.mark.parametrize(
    ("dsn", "expected_calls"),
    [
        pytest.param(None, [], id="skips-without-dsn"),
        pytest.param(
            "https://key@example.invalid/1",
            [call(environment="staging", release=VERSION, send_default_pii=False, server_name="test_service")],
            id="initializes-with-dsn",
        ),
    ],
)
def test_initialize_sentry(monkeypatch: pytest.MonkeyPatch, dsn: str | None, expected_calls: list) -> None:
    """Sentry is initialized only when a DSN is set, using the ECS environment, release, and service name."""
    if dsn is None:
        monkeypatch.delenv("SENTRY_DSN", raising=False)
    else:
        monkeypatch.setenv("SENTRY_DSN", dsn)
    monkeypatch.setenv("ECS_TASK_GROUP", "lamp-staging")
    monkeypatch.setenv("SERVICE_NAME", "test_service")
    init = Mock()
    monkeypatch.setattr(env_validation.sentry_sdk, "init", init)
    monkeypatch.setattr(env_validation.sentry_sdk.api, "is_initialized", lambda: True)

    initialize_sentry()

    assert init.call_args_list == expected_calls
