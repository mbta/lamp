from unittest.mock import Mock

import pytest

from lamp_py.runtime_utils import alembic_migration


@pytest.mark.parametrize("operation", ["upgrade", "downgrade"])
@pytest.mark.parametrize("fails", [False, True])
def test_migration_restores_logging_even_on_failure(
    monkeypatch: pytest.MonkeyPatch, operation: str, fails: bool
) -> None:
    """Restore Lamp's stderr formatter before returning or propagating an Alembic error."""
    config = object()
    monkeypatch.setattr(alembic_migration, "get_alembic_config", lambda db_name: config)
    restore = Mock()
    monkeypatch.setattr(alembic_migration, "configure_logging", restore)

    def run_migration(*args: object, **kwargs: object) -> None:
        if fails:
            raise RuntimeError("migration failed")

    migrate = Mock(side_effect=run_migration)
    monkeypatch.setattr(alembic_migration.command, operation, migrate)
    wrapper = getattr(
        alembic_migration, "alembic_upgrade_to_head" if operation == "upgrade" else "alembic_downgrade_to_base"
    )
    if fails:
        with pytest.raises(RuntimeError, match="migration failed"):
            wrapper("metadata_dev")
    else:
        wrapper("metadata_dev")

    migrate.assert_called_once_with(config, revision="head" if operation == "upgrade" else "base")
    restore.assert_called_once_with()
