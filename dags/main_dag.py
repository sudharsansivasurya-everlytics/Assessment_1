"""End-to-end Airflow DAG that validates, routes, and loads Actives files."""

import logging  # Lets each task write clear progress and count messages to Airflow logs.
import sys
import time  # Measure how long listing, history checks, and file processing take.
from concurrent.futures import ThreadPoolExecutor  # Overlap slow MinIO reads for better batch throughput.
from datetime import datetime as PythonDateTime, timezone
from pathlib import Path

DAGS_DIRECTORY = str(Path(__file__).resolve().parent)
if DAGS_DIRECTORY not in sys.path:
    sys.path.insert(0, DAGS_DIRECTORY)

from airflow.exceptions import AirflowException  # Marks unresolved file I/O as a retryable task failure.
from airflow.sdk import dag, get_current_context, task  # Use Airflow 3's public task APIs and runtime context helper.
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from pendulum import datetime  # Provide Airflow with a timezone-aware DAG start date.

from file_validation import (  # Import the pure-Python checks that do not call MinIO themselves.
    FILENAME_PATTERN,
    incoming_sort_key,
    load_sequence_high_watermarks,
    validation_check_results,
)
from doris_connection import create_doris_client, is_doris_replica_unavailable
from doris_loader import (
    insert_task1_validation_checks,
    make_file_validation_id,
    upsert_file_validation_audit,
)
from minio_connection import create_minio_client  # Build a boto3 client from Airflow's minio_default connection.
from minio_file_handler import (  # Import the small S3 operations used by the validation workflow.
    download_object_to_spool,
    ensure_folder_marker,
    get_processed_object_digest,
    list_objects,
    move_object,
)
from task2_loader import add_raw_table_loader_task, create_doris_tables_task
from task1_config import (  # Load runtime paths and shared outcome roots from one config module.
    LEGACY_REJECTED_ROOT_PREFIX,
    LEGACY_VALIDATED_ROOT_PREFIX,
    REJECTED_ROOT_PREFIX,
    VALIDATED_ROOT_PREFIX,
    get_task1_config,
)


LOGGER = logging.getLogger(__name__)  # Use this module's logger so messages appear in the right Airflow task logs.
MAX_PARALLEL_FILE_PREPARATIONS = 3  # Keep concurrency modest so MinIO and the worker are not overloaded.


def _prepare_landing_object(
    s3_client,
    bucket_name: str,
    object_info: dict,
) -> tuple[int, str, str | None, list[dict]]:
    """Download and check one file; the main task applies duplicate/sequence rules in order."""
    source_key = object_info["Key"]
    file_stream = None

    try:
        LOGGER.info(
            "Starting download and format checks: %s (%s bytes)",
            source_key,
            object_info.get("Size", "unknown"),
        )
        file_stream, object_size, digest = download_object_to_spool(
            s3_client,
            bucket_name,
            source_key,
        )
        format_reason, check_results = validation_check_results(
            source_key,
            object_size,
            file_stream,
        )
        LOGGER.info(
            "Finished download and format checks: %s (%s bytes, reason=%s)",
            source_key,
            object_size,
            format_reason or "passed",
        )
        return object_size, digest, format_reason, check_results
    finally:
        if file_stream is not None:
            file_stream.close()  # Release the temporary spool before the ordered move decision.


@dag(
    dag_id="end_to_end_etl_working_dag",
    dag_display_name="End to end ETL working dag",
    description=(
        "Validate and route Actives files, then load validated and rejected rows into Doris."
    ),
    start_date=datetime(2025, 1, 1, tz="UTC"),  # Airflow will consider this DAG eligible to run from this date.
    schedule=None,  # Run only when a user triggers it manually.
    catchup=False,  # Do not create runs for every missed day when Airflow starts later.
    max_active_runs=1,  # Prevent overlapping batches from racing over the same landing objects.
    is_paused_upon_creation=False,
    default_args={"owner": "SSS", "retries": 2},  # Retry task-level service failures up to two times.
    tags=["assessment", "actives", "validation", "doris"],
)
def end_to_end_etl_working_dag():
    @task(task_id="check_landing_files")
    def check_landing_files(tables_ready: bool) -> int:
        """Check the landing prefix and log a friendly message when it is empty."""
        if not tables_ready:
            raise AirflowException("Doris tables were not initialized.")

        config = get_task1_config()  # Read the non-secret bucket and prefix settings for this environment.
        s3_client = create_minio_client()  # Get MinIO endpoint and credentials from the Airflow Connection.
        landing_objects = list_objects(
            s3_client,
            config["bucket_name"],
            config["landing_prefix"],
        )  # Read object metadata only; this step does not download or move files.
        file_count = len(landing_objects)  # Count all non-folder objects found under the landing prefix.

        if file_count == 0:
            LOGGER.info(
                "No files found in the provided path: s3://%s/%s",
                config["bucket_name"],
                config["landing_prefix"],
            )  # Tell the user clearly that this run has no input files to validate.
        else:
            LOGGER.info(
                "Found %s files in s3://%s/%s",
                file_count,
                config["bucket_name"],
                config["landing_prefix"],
            )  # Record how many files are waiting before validation starts.

        return file_count  # Pass only a small count through XCom, not a potentially large object listing.

    @task(task_id="validate_and_reject")
    def validate_and_reject(landing_file_count: int) -> dict:
        """Validate every landing object, move it once, and return this run's counts."""
        batch_started = time.perf_counter()  # Track elapsed time so slow phases are visible in the task log.
        config = get_task1_config()  # Load the same runtime paths used by the landing check.

        # Log the first check's result, but re-list below so files arriving just after the check are not missed.
        if landing_file_count == 0:
            LOGGER.info(
                "Landing check found no files; confirming the path before validation: s3://%s/%s",
                config["bucket_name"],
                config["landing_prefix"],
            )

        s3_client = create_minio_client()  # Read the endpoint and API credentials from the Airflow connection.

        # Create visible assessment folders even when this run has no input files yet.
        ensure_folder_marker(
            s3_client,
            config["bucket_name"],
            config["validated_prefix"],
        )
        ensure_folder_marker(
            s3_client,
            config["bucket_name"],
            config["rejected_prefix"],
        )
        # Re-list immediately before processing so this task uses current objects, not stale file data from XCom.
        landing_objects = list_objects(
            s3_client,
            config["bucket_name"],
            config["landing_prefix"],
        )
        if not landing_objects:
            LOGGER.info(
                "No files found in the provided path: s3://%s/%s",
                config["bucket_name"],
                config["landing_prefix"],
            )  # Input objects may have been removed after the check task completed.
            return {
                "landing_files_seen": 0,
                "validated": 0,
                "rejected": 0,
                "rejection_reasons": {},
                "processing_errors": 0,
            }

        LOGGER.info(
            "Starting validation batch: landing_files=%s, first_check_count=%s",
            len(landing_objects),
            landing_file_count,
        )
        context = get_current_context()
        dag_run_id = context["dag_run"].run_id
        attempt_number = context["ti"].try_number
        validated_objects = list_objects(
            s3_client,
            config["bucket_name"],
            LEGACY_VALIDATED_ROOT_PREFIX,
        ) + list_objects(
            s3_client,
            config["bucket_name"],
            VALIDATED_ROOT_PREFIX,
        )  # Include old results and the new assessment folder in processed history.
        rejected_objects = list_objects(
            s3_client,
            config["bucket_name"],
            LEGACY_REJECTED_ROOT_PREFIX,
        ) + list_objects(
            s3_client,
            config["bucket_name"],
            REJECTED_ROOT_PREFIX,
        )  # Rejected files under both layouts count as processed history.
        processed_objects = validated_objects + rejected_objects  # Combine both outcomes into one history list.

        LOGGER.info(
            "Processed history listed: validated=%s, rejected=%s, total=%s",
            len(validated_objects),
            len(rejected_objects),
            len(processed_objects),
        )

        # Exact duplicates must have equal byte sizes, so ignore unrelated history before reading checksums.
        duplicate_candidate_sizes = {
            int(item.get("Size", 0))
            for item in landing_objects
            if int(item.get("Size", 0)) > 0
            and FILENAME_PATTERN.fullmatch(item["Key"].rsplit("/", 1)[-1]) is not None
        }
        matching_history_objects = [
            item
            for item in processed_objects
            if int(item.get("Size", 0)) in duplicate_candidate_sizes
        ]
        LOGGER.info(
            "Checking exact duplicates against %s of %s processed objects (matching input sizes=%s)",
            len(matching_history_objects),
            len(processed_objects),
            sorted(duplicate_candidate_sizes),
        )

        # Keep old file hashes grouped by size; files with other sizes cannot be exact duplicates.
        processed_hashes_by_size = {}
        history_count = len(matching_history_objects)

        def load_history_digest(item: dict) -> tuple[int, str]:
            """Read one historical checksum; callers use a shared thread-safe S3 client."""
            LOGGER.info(
                "Checking historical checksum: %s (%s bytes)",
                item["Key"],
                item.get("Size", "unknown"),
            )
            digest = get_processed_object_digest(
                s3_client,
                config["bucket_name"],
                item["Key"],
            )
            return int(item.get("Size", 0)), digest

        # These checksum requests are independent, so overlap their MinIO network waits.
        with ThreadPoolExecutor(max_workers=MAX_PARALLEL_FILE_PREPARATIONS) as executor:
            for index, (object_size, digest) in enumerate(
                executor.map(load_history_digest, matching_history_objects),
                start=1,
            ):
                processed_hashes_by_size.setdefault(object_size, set()).add(digest)
                if index % 25 == 0 or index == history_count:
                    LOGGER.info(
                        "Loaded duplicate history checksums: %s/%s",
                        index,
                        history_count,
                    )

        LOGGER.info(
            "Processed history checks complete in %.1f seconds",
            time.perf_counter() - batch_started,
        )
        sequence_high_watermarks = load_sequence_high_watermarks(processed_objects)  # Keep the latest processed sequence for each region.

        rejection_counts = {}  # Count rejected objects by their first failed validation rule.
        validated_count = 0  # Count files newly moved into the validated prefix during this run.
        processing_errors = []  # Remember service/I/O failures so the rest of the batch can still be attempted.

        # Sort by region and sequence so valid files are checked in feed order within each batch.
        ordered_objects = sorted(landing_objects, key=incoming_sort_key)
        worker_count = min(MAX_PARALLEL_FILE_PREPARATIONS, len(ordered_objects))
        doris_connection = create_doris_client()
        doris_cursor = doris_connection.cursor()
        pending_futures = {}
        next_to_submit = 0

        # Prepare a small number of files in parallel, then apply duplicate, sequence, and move rules in order.
        with ThreadPoolExecutor(max_workers=worker_count) as executor:
            while next_to_submit < worker_count:
                pending_futures[next_to_submit] = executor.submit(
                    _prepare_landing_object,
                    s3_client,
                    config["bucket_name"],
                    ordered_objects[next_to_submit],
                )
                next_to_submit += 1

            for index, object_info in enumerate(ordered_objects):
                source_key = object_info["Key"]  # An S3 key is the full path of this object inside the bucket.
                filename = source_key.rsplit("/", 1)[-1]
                validation_id = make_file_validation_id(dag_run_id, attempt_number, source_key)
                validation_started_at = PythonDateTime.now(timezone.utc).replace(tzinfo=None)
                audit_record = {
                    "validation_id": validation_id,
                    "source_file_key": source_key,
                    "file_name": filename,
                    "file_size": int(object_info.get("Size", 0)),
                    "sha256": None,
                    "status": "PROCESSING",
                    "rejection_reason": None,
                    "destination_key": None,
                    "dag_run_id": dag_run_id,
                    "attempt_number": attempt_number,
                    "started_at": validation_started_at,
                    "completed_at": None,
                    "error_message": None,
                }
                check_results = []
                audit_checks_written = False
                future = pending_futures.pop(index)

                # Start the next download before waiting, keeping up to three independent reads in flight.
                if next_to_submit < len(ordered_objects):
                    pending_futures[next_to_submit] = executor.submit(
                        _prepare_landing_object,
                        s3_client,
                        config["bucket_name"],
                        ordered_objects[next_to_submit],
                    )
                    next_to_submit += 1

                LOGGER.info(
                    "Applying ordered rules to landing file %s/%s: %s",
                    index + 1,
                    len(ordered_objects),
                    source_key,
                )

                try:
                    object_size, digest, reason, check_results = future.result()
                    audit_record["file_size"] = object_size
                    audit_record["sha256"] = digest
                    filename_match = FILENAME_PATTERN.fullmatch(filename)

                    # Duplicate and sequence rules run after all six file-format checks pass.
                    duplicate = reason is None and digest in processed_hashes_by_size.get(object_size, set())
                    if reason is None:
                        check_results.append(
                            {
                                "check_number": 7,
                                "check_name": "not_duplicate",
                                "check_status": "FAIL" if duplicate else "PASS",
                                "reason": "duplicate" if duplicate else "",
                                "details": (
                                    "Exact content already exists in processed history."
                                    if duplicate
                                    else "No exact content duplicate was found."
                                ),
                            }
                        )
                        if duplicate:
                            reason = "duplicate"
                    else:
                        check_results.append(
                            {
                                "check_number": 7,
                                "check_name": "not_duplicate",
                                "check_status": "SKIPPED",
                                "reason": "",
                                "details": "Skipped after an earlier check failed.",
                            }
                        )

                    region = None
                    sequence = None
                    if filename_match is not None:
                        region = filename_match.group("region").upper()
                        sequence = int(filename_match.group("sequence"))

                    # Sequence decisions stay ordered, even while downloads and format checks overlap.
                    if reason is None and region is not None and sequence is not None:
                        previous_sequence = sequence_high_watermarks.get(region, -1)
                        sequence_invalid = sequence <= previous_sequence
                        check_results.append(
                            {
                                "check_number": 8,
                                "check_name": "sequence_order",
                                "check_status": "FAIL" if sequence_invalid else "PASS",
                                "reason": "sequence_invalid" if sequence_invalid else "",
                                "details": (
                                    f"Sequence={sequence}; previous high-watermark={previous_sequence} "
                                    f"for region={region}."
                                ),
                            }
                        )
                        if sequence_invalid:
                            reason = "sequence_invalid"
                    else:
                        check_results.append(
                            {
                                "check_number": 8,
                                "check_name": "sequence_order",
                                "check_status": "SKIPPED",
                                "reason": "",
                                "details": "Skipped after an earlier check failed or filename could not be parsed.",
                            }
                        )

                    relative_key = source_key[len(config["landing_prefix"]):]  # Keep nested folders below landing/.
                    if reason is None:
                        # A file with no failure reason passed all validation checks.
                        destination_key = f"{config['validated_prefix']}{relative_key}"
                    else:
                        # Put rejected files in a folder named after the first rule they failed.
                        destination_key = f"{config['rejected_prefix']}{reason}/{relative_key}"

                    audit_record["rejection_reason"] = reason
                    audit_record["destination_key"] = destination_key
                    upsert_file_validation_audit(doris_cursor, audit_record)
                    insert_task1_validation_checks(
                        doris_cursor,
                        validation_id,
                        source_key,
                        filename,
                        dag_run_id,
                        check_results,
                        validation_started_at,
                    )
                    audit_checks_written = True

                    moved_key = move_object(
                        s3_client,
                        config["bucket_name"],
                        source_key,
                        destination_key,
                        digest,
                        config["validated_prefix"],
                    )
                    audit_record["status"] = "VALIDATED" if reason is None else "REJECTED"
                    audit_record["destination_key"] = moved_key
                    audit_record["completed_at"] = PythonDateTime.now(timezone.utc).replace(tzinfo=None)
                    upsert_file_validation_audit(doris_cursor, audit_record)
                    if reason is None:
                        validated_count += 1
                        LOGGER.info(
                            "VALIDATED file=%s destination=%s sha256=%s",
                            source_key,
                            moved_key,
                            digest,
                        )
                    else:
                        rejection_counts[reason] = rejection_counts.get(reason, 0) + 1
                        LOGGER.warning(
                            "REJECTED file=%s reason=%s destination=%s sha256=%s",
                            source_key,
                            reason,
                            moved_key,
                            digest,
                        )

                    processed_hashes_by_size.setdefault(object_size, set()).add(digest)
                    if region is not None and sequence is not None:
                        sequence_high_watermarks[region] = max(
                            sequence,
                            sequence_high_watermarks.get(region, -1),
                        )

                except Exception as error:  # Isolate service and file errors so one bad object does not stop the batch.
                    if is_doris_replica_unavailable(error):
                        try:
                            doris_cursor.close()
                        finally:
                            doris_connection.close()
                        raise AirflowException(
                            "Doris cannot write the validation audit because the required replica has no live "
                            "backend. Processing stopped at the first affected file. Restore the Doris backend "
                            "or repair the table replica, then rerun this DAG."
                        ) from error

                    processing_errors.append(source_key)
                    audit_record["status"] = "ERROR"
                    audit_record["error_message"] = str(error)[:2000]
                    audit_record["completed_at"] = PythonDateTime.now(timezone.utc).replace(tzinfo=None)
                    if not check_results:
                        error_check_names = (
                            "filename_pattern",
                            "nonzero_size",
                            "has_data_row",
                            "readable_csv",
                            "expected_header",
                            "consistent_field_count",
                            "not_duplicate",
                            "sequence_order",
                        )
                        check_results = [
                            {
                                "check_number": number,
                                "check_name": name,
                                "check_status": "ERROR",
                                "reason": "processing_error",
                                "details": "File processing failed before this check could be audited.",
                            }
                            for number, name in enumerate(error_check_names, start=1)
                        ]
                    try:
                        upsert_file_validation_audit(doris_cursor, audit_record)
                        if not audit_checks_written:
                            insert_task1_validation_checks(
                                doris_cursor,
                                validation_id,
                                source_key,
                                filename,
                                dag_run_id,
                                check_results,
                                validation_started_at,
                            )
                    except Exception as audit_error:
                        if is_doris_replica_unavailable(audit_error):
                            try:
                                doris_cursor.close()
                            finally:
                                doris_connection.close()
                            raise AirflowException(
                                "Doris cannot write the validation audit because the required replica has no "
                                "live backend. Processing stopped at the first affected file. Restore the "
                                "Doris backend or repair the table replica, then rerun this DAG."
                            ) from audit_error
                        LOGGER.exception(
                            "Could not persist validation audit for file=%s",
                            source_key,
                        )
                    LOGGER.exception(
                        "Could not process file=%s; continuing with the remaining files: %s",
                        source_key,
                        error,
                    )

        doris_cursor.close()
        doris_connection.close()

        summary = {  # This dictionary becomes the XCom result passed to the two count tasks.
            "landing_files_seen": len(landing_objects),  # Count input objects found at the beginning of this run.
            "validated": validated_count,  # Count accepted files moved during this run.
            "rejected": sum(rejection_counts.values()),  # Count files rejected during this run, across all reasons.
            "rejection_reasons": rejection_counts,  # Keep the breakdown so each rejection reason is visible.
            "processing_errors": len(processing_errors),  # Separate temporary service failures from validation failures.
        }
        LOGGER.info(
            "Validation batch summary: %s; elapsed_seconds=%.1f",
            summary,
            time.perf_counter() - batch_started,
        )

        if processing_errors:  # Fail only after every landing file had a chance to be processed.
            raise AirflowException(
                "Files remain in landing after processing errors: "
                f"{processing_errors}"
            )

        return summary  # Let Airflow store the counts and pass them to downstream tasks.

    @task(task_id="verified_count")
    def report_verified_count(summary: dict) -> int:
        """Log and return the number of files verified in this run."""
        count = summary.get("validated", 0)  # Read the accepted-file count produced by validate_and_reject.
        LOGGER.info("Verified files in this run: %s", count)  # Show the result in this task's Airflow log.
        return count  # Save the count as this task's XCom result for the Airflow UI.

    @task(task_id="rejected_count")
    def report_rejected_count(summary: dict) -> int:
        """Log and return the number of files rejected in this run."""
        count = summary.get("rejected", 0)  # Read the rejected-file count produced by validate_and_reject.
        LOGGER.info("Rejected files in this run: %s", count)  # Show the result in this task's Airflow log.
        return count  # Save the count as this task's XCom result for the Airflow UI.

    tables_ready = create_doris_tables_task()
    landing_file_count = check_landing_files(tables_ready)
    validation_summary = validate_and_reject(landing_file_count)  # Validate before loading.
    verified_count = report_verified_count(validation_summary)
    rejected_count = report_rejected_count(validation_summary)
    load_raw_table = add_raw_table_loader_task(
        tables_ready,
        upstream_tasks=(verified_count, rejected_count),
    )
    sync_openmetadata = TriggerDagRunOperator(
        task_id="trigger_openmetadata_metadata_sync",
        trigger_dag_id="openmetadata_airflow_metadata_sync",
        wait_for_completion=False,
        reset_dag_run=True,
        trigger_rule="all_done",
    )
    load_raw_table >> sync_openmetadata


end_to_end_etl_working_dag_instance = end_to_end_etl_working_dag()
