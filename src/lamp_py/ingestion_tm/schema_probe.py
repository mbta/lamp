from typing import List

import sqlalchemy as sa

from lamp_py.ingestion_tm.ingest import get_ingestion_jobs
from lamp_py.ingestion_tm.tm_export import TMExport
from lamp_py.mssql.mssql_utils import MSSQLManager
from lamp_py.runtime_utils.process_logger import ProcessLogger

# Database names cannot be bound as SQL parameters, so only known names are interpolated.
SUPPORTED_DATABASES = frozenset({"TMMain", "TMDailyLog"})


class SchemaMismatchError(LookupError):
    """A table is invisible or lacks columns required by its export."""


def columns_query(database: str) -> sa.TextClause:
    """Return a metadata query for one table in a supported TransitMaster database."""
    if database not in SUPPORTED_DATABASES:
        raise ValueError(f"Unsupported TransitMaster database: {database}")

    return sa.text(
        f"SELECT COLUMN_NAME, DATA_TYPE FROM {database}.INFORMATION_SCHEMA.COLUMNS "
        "WHERE TABLE_SCHEMA = :schema_name AND TABLE_NAME = :table_name ORDER BY ORDINAL_POSITION"
    )


def probe_table(db: MSSQLManager, job: TMExport) -> bool:
    """Log the v29 schema and return whether the required columns are visible."""
    logger = ProcessLogger("tm_v29_schema_probe_table", tm_table=job.tm_table)
    logger.log_start()
    try:
        database, schema, table = job.tm_table.split(".")
        rows = db.select_as_list(columns_query(database).bindparams(schema_name=schema, table_name=table))
        actual = {row["COLUMN_NAME"].upper() for row in rows}
        if not actual:
            raise SchemaMismatchError(f"{job.tm_table} has no visible columns")

        missing = sorted({field.name.upper() for field in job.export_schema} - actual)
        logger.add_metadata(
            column_count=len(rows),
            columns=[f"{row['COLUMN_NAME']}:{row['DATA_TYPE']}" for row in rows],
            missing_columns=missing,
        )
        if missing:
            raise SchemaMismatchError(f"{job.tm_table} is missing columns: {missing}")

        logger.log_complete()
        return True
    except Exception as exception:
        logger.log_warning(exception)
        return False


def probe_v29_schema(host: str, port: int) -> None:
    """
    Log v29 column names and types, checking required legacy column names.

    Data types and extra columns are logged but not compared yet.
    """
    logger = ProcessLogger("tm_v29_schema_probe", host=host, port=port)
    logger.log_start()
    try:
        jobs: List[TMExport] = get_ingestion_jobs()
        db = MSSQLManager(host=host, port=port)
    except Exception as exception:
        logger.log_warning(exception)
        return

    # probe_table and dispose_engine log and absorb their own failures.
    table_warnings = sum(not probe_table(db, job) for job in jobs)
    cleanup_ok = dispose_engine(db)

    logger.add_metadata(tables_checked=len(jobs), tables_warned=table_warnings)
    if table_warnings or not cleanup_ok:
        logger.log_warning(
            SchemaMismatchError(f"v29 probe: {table_warnings} of {len(jobs)} tables warned; cleanup_ok={cleanup_ok}")
        )
    else:
        logger.log_complete()


def dispose_engine(db: MSSQLManager) -> bool:
    """Close the probe connection pool, returning whether cleanup succeeded."""
    logger = ProcessLogger("tm_v29_schema_probe_cleanup")
    logger.log_start()
    try:
        db.engine.dispose()
        logger.log_complete()
        return True
    except Exception as exception:
        logger.log_warning(exception)
        return False
