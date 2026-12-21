import os
import logging

from alembic.config import Config
from alembic import command

from lamp_py.runtime_utils.logging_config import configure_logging


def get_alembic_config(db_name: str) -> Config:
    """
    get alembic configuration for specified db_name

    will raise NotImplementedError if db_name is not supported
    """
    here = os.path.dirname(os.path.abspath(__file__))
    alembic_cfg_file = os.path.join(here, "..", "..", "..", "alembic.ini")
    alembic_cfg_file = os.path.abspath(alembic_cfg_file)
    logging.info("getting alembic config for %s from %s", db_name, alembic_cfg_file)

    db_names = (
        "performance_manager_dev",
        "performance_manager_staging",
        "performance_manager_prod",
        "metadata_dev",
        "metadata_staging",
        "metadata_prod",
    )

    if db_name not in db_names:
        raise NotImplementedError(f"Migration for {db_name} not implemented.")

    return Config(alembic_cfg_file, ini_section=db_name)


def alembic_upgrade_to_head(db_name: str) -> None:
    """
    upgrade db_name to head revision
    """
    alembic_cfg = get_alembic_config(db_name)
    try:
        command.upgrade(alembic_cfg, revision="head")
    finally:
        # Alembic's fileConfig replaces the root handler even when migration fails.
        configure_logging()


def alembic_downgrade_to_base(db_name: str) -> None:
    """
    downgrade db_name to base revision
    """
    alembic_cfg = get_alembic_config(db_name)
    try:
        command.downgrade(alembic_cfg, revision="base")
    finally:
        configure_logging()
