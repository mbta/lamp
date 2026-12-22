from contextlib import nullcontext

import pytest

from lamp_py.runtime_utils.env_validation import validate_environment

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
