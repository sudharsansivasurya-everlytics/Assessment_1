"""Manually triggered DAG that loads Task 1's outcome files into Doris."""

import logging
import sys
from pathlib import Path

DAGS_DIRECTORY = str(Path(__file__).resolve().parent)
if DAGS_DIRECTORY not in sys.path:
    sys.path.insert(0, DAGS_DIRECTORY)

from airflow.exceptions import AirflowException
from airflow.sdk import dag, get_current_context, task
from pendulum import datetime

from doris_connection import create_doris_client
from doris_loader import (
    ensure_doris_tables,
    load_rejected_files,
    load_validated_files,
)
from minio_connection import create_minio_client
from task1_config import get_task1_config


LOGGER = logging.getLogger(__name__)


@dag(
    dag_id="actives_raw_table_loader",
    description="Load validated and rejected Actives files from MinIO into Doris raw and reject tables.",
    start_date=datetime(2025, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "SSS", "retries": 2},
    tags=["assessment", "actives", "doris", "task-2"],
)
def actives_raw_table_loader():
    @task(task_id="ensure_doris_tables")
    def create_doris_tables() -> bool:
        """Create the requested Doris tables before the standalone load starts."""
        doris_connection = create_doris_client()
        try:
            table_names = ensure_doris_tables(doris_connection)
            LOGGER.info("Doris tables are ready in the configured database: %s", table_names)
        finally:
            doris_connection.close()
        return True

    @task(task_id="load_raw_table")
    def load_raw_table(tables_ready: bool) -> dict:
        """Load each not-yet-loaded validated or rejected file, with per-file audit counts."""
        if not tables_ready:
            raise AirflowException("Doris tables were not initialized.")

        config = get_task1_config()
        context = get_current_context()
        doris_connection = create_doris_client()
        try:
            s3_client = create_minio_client()
            validated_summary = load_validated_files(
                doris_connection,
                s3_client,
                config["bucket_name"],
                config["validated_prefix"],
                context["dag_run"].run_id,
            )
            rejected_summary = load_rejected_files(
                doris_connection,
                s3_client,
                config["bucket_name"],
                config["rejected_prefix"],
                context["dag_run"].run_id,
            )
        finally:
            doris_connection.close()

        summary = {
            "validated_files_seen": validated_summary["files_seen"],
            "rejected_files_seen": rejected_summary["files_seen"],
            "validated_files_loaded": validated_summary["files_loaded"],
            "rejected_files_loaded": rejected_summary["files_loaded"],
            "files_skipped": validated_summary["files_skipped"] + rejected_summary["files_skipped"],
            "loaded_rows": validated_summary["loaded_rows"],
            "rejected_rows": validated_summary["rejected_rows"] + rejected_summary["rejected_rows"],
            "duplicate_rows_dropped": validated_summary["duplicate_rows_dropped"],
            "superseded_rows": validated_summary["superseded_rows"],
            "file_errors": validated_summary["file_errors"] + rejected_summary["file_errors"],
        }

        LOGGER.info("Doris raw-table load summary: %s", summary)
        if summary["file_errors"]:
            raise AirflowException(
                "One or more outcome files could not be loaded; successful files are recorded "
                f"and will be skipped on retry: {summary['file_errors']}"
            )
        return summary

    tables_ready = create_doris_tables()
    load_raw_table(tables_ready)


actives_raw_table_loader_dag = actives_raw_table_loader()
