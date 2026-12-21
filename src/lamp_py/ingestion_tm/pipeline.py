#!/usr/bin/env python

import logging
import os

from lamp_py.aws.ecs import check_for_parallel_tasks
from lamp_py.ingestion_tm.ingest import ingest_tables
from lamp_py.ingestion_tm.schema_probe import probe_v29_schema
from lamp_py.runtime_utils.env_validation import validate_environment
from lamp_py.runtime_utils.logging_config import configure_logging
from lamp_py.runtime_utils.process_logger import ProcessLogger

logging.getLogger().setLevel("INFO")
DESCRIPTION = """Entry Point For TM Ingestion Scripts"""


def start() -> None:
    """configure and start the transitmaster ingestion process"""
    configure_logging()
    # configure the environment
    os.environ["SERVICE_NAME"] = "ingestion_tm"

    validate_environment(
        required_variables=[
            "SPRINGBOARD_BUCKET",
            "TM_DB_HOST",
            "TM_DB_NAME",
            "TM_DB_USER",
            "TM_DB_PASSWORD",
            "TM_DB_PORT",
            "ECS_CLUSTER",
            "ECS_TASK_GROUP",
        ],
        private_variables=[
            "TM_DB_PASSWORD",
        ],
        optional_variables=[
            "TM_V29_HOST",
            "TM_V29_PORT",
        ],
    )

    check_for_parallel_tasks()

    # run the main method
    ingest_tables(os.environ["TM_DB_HOST"], int(os.environ["TM_DB_PORT"]))

    # The probe is optional, so incomplete or malformed v29 settings are warnings rather than failures.
    v29_host = os.environ.get("TM_V29_HOST")
    v29_port = os.environ.get("TM_V29_PORT", "")
    if v29_host and v29_port.isdecimal():
        probe_v29_schema(v29_host, int(v29_port))
    else:
        ProcessLogger("tm_v29_schema_probe").log_warning(EnvironmentError("TM_V29_HOST and TM_V29_PORT must be set"))


if __name__ == "__main__":
    start()
