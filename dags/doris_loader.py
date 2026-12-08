"""Doris table setup and the Task 2 raw-table loader."""

import csv
import gzip
import hashlib
import io
import json
import logging
import os
import re
import sqlite3
import zlib
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path

from file_validation import (
    CSV_DELIMITER,
    EXPECTED_COLUMNS,
    FILENAME_PATTERN,
    _checked_text_lines,
    incoming_sort_key,
)
from doris_connection import is_doris_replica_unavailable
from minio_file_handler import download_object_to_spool, get_processed_object_digest, list_objects


LOGGER = logging.getLogger(__name__)
INSERT_BATCH_SIZE = 500
LOAD_AUDIT_COLUMNS = (
    "file_id",
    "source_file_key",
    "file_name",
    "sha256",
    "status",
    "row_count",
    "loaded_rows",
    "rejected_rows",
    "duplicate_rows_dropped",
    "superseded_rows",
    "dag_run_id",
    "started_at",
    "completed_at",
    "error_message",
)

RAW_FIELDS_BY_HEADER = {
    header: header.lower().replace("_", "")
    for header in EXPECTED_COLUMNS
}
RAW_COLUMNS = tuple(RAW_FIELDS_BY_HEADER[header] for header in EXPECTED_COLUMNS)
RAW_INSERT_COLUMNS = (
    "iccid",
    "file_name",
    *(column for column in RAW_COLUMNS if column != "iccid"),
    "loaded_at",
)
REJECT_INSERT_COLUMNS = (
    "file_name",
    "row_number",
    "reject_reason",
    *RAW_COLUMNS,
    "rejected_at",
)


def ensure_doris_tables(connection) -> list[str]:
    """Create the five requested tables in the database selected by doris_default."""
    ddl_path = Path(__file__).resolve().parents[1] / "include" / "doris_tables.sql"
    ddl_text = ddl_path.read_text(encoding="utf-8")
    statements = [
        statement.strip()
        for statement in re.split(r";\s*(?:\r?\n|$)", ddl_text)
        if statement.strip()
    ]

    # Remove leading SQL comment lines from statements that follow a previous semicolon.
    cleaned_statements = []
    for statement in statements:
        lines = [line for line in statement.splitlines() if not line.lstrip().startswith("--")]
        cleaned = "\n".join(lines).strip()
        if cleaned:
            cleaned_statements.append(cleaned)

    with connection.cursor() as cursor:
        for statement in cleaned_statements:
            cursor.execute(statement)
    return [
        "actives_file_validation_audit",
        "actives_task1_validation_audit",
        "actives_file_load_audit",
        "raw_actives_daily",
        "raw_actives_daily_rejected",
    ]


def make_file_validation_id(dag_run_id: str, attempt_number: int, source_file_key: str) -> str:
    """Build a stable ID for one file-validation attempt."""
    raw_value = f"{dag_run_id}\0{attempt_number}\0{source_file_key}".encode("utf-8")
    return hashlib.sha256(raw_value).hexdigest()


def upsert_file_validation_audit(cursor, record: dict) -> None:
    """Upsert one validation outcome using the requested audit-table columns."""
    columns = (
        "file_name",
        "status",
        "reject_reason",
        "region",
        "instance_num",
        "sequence_num",
        "file_timestamp",
        "content_sha256",
        "file_size_bytes",
        "source_key",
        "destination_key",
        "details",
        "processed_a",
    )
    filename_match = FILENAME_PATTERN.fullmatch(record.get("file_name", ""))
    file_timestamp = None
    if filename_match:
        try:
            file_timestamp = datetime.strptime(filename_match.group("timestamp"), "%Y%m%d%H%M%S")
        except ValueError:
            pass

    status = record.get("status")
    details = record.get("error_message") or record.get("details")
    if not details:
        details = f"Validation outcome: {status or 'unknown'}."
    values = {
        "file_name": record.get("file_name"),
        "status": status,
        "reject_reason": record.get("rejection_reason"),
        "region": filename_match.group("region") if filename_match else None,
        "instance_num": filename_match.group("instance") if filename_match else None,
        "sequence_num": filename_match.group("sequence") if filename_match else None,
        "file_timestamp": file_timestamp,
        "content_sha256": record.get("sha256"),
        "file_size_bytes": record.get("file_size"),
        "source_key": record.get("source_file_key"),
        "destination_key": record.get("destination_key"),
        "details": details,
        "processed_a": record.get("completed_at") or record.get("started_at"),
    }
    placeholders = ", ".join(["%s"] * len(columns))
    sql = (
        f"INSERT INTO actives_file_validation_audit ({', '.join(columns)}) "
        f"VALUES ({placeholders})"
    )
    cursor.execute(sql, tuple(values[column] for column in columns))


def insert_task1_validation_checks(
    cursor,
    validation_id: str,
    source_file_key: str,
    file_name: str,
    dag_run_id: str,
    check_results: list[dict],
    checked_at: datetime,
) -> None:
    """Append one auditable row for each ordered Task 1 rule check."""
    rows = []
    for result in check_results:
        check_number = int(result["check_number"])
        audit_id = hashlib.sha256(
            f"{validation_id}\0{check_number}".encode("utf-8")
        ).hexdigest()
        rows.append(
            (
                audit_id,
                validation_id,
                source_file_key,
                file_name,
                check_number,
                result["check_name"],
                result["check_status"],
                result.get("reason") or None,
                result.get("details", ""),
                dag_run_id,
                checked_at,
            )
        )

    if rows:
        cursor.executemany(
            "INSERT INTO actives_task1_validation_audit "
            "(check_audit_id, validation_id, source_file_key, file_name, check_number, "
            "check_name, check_status, reason, details, dag_run_id, checked_at) "
            "VALUES (" + ", ".join(["%s"] * 11) + ")",
            rows,
        )


def make_load_file_id(bucket_name: str, source_file_key: str, sha256: str) -> str:
    """Identify a file by its MinIO location and exact bytes."""
    return hashlib.sha256(
        f"{bucket_name}\0{source_file_key}\0{sha256}".encode("utf-8")
    ).hexdigest()


def _utc_now_naive() -> datetime:
    """Return a UTC timestamp suitable for a Doris DATETIME column."""
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _upsert_load_audit(cursor, record: dict) -> None:
    """Insert or update the durable file-level idempotency record."""
    placeholders = ", ".join(["%s"] * len(LOAD_AUDIT_COLUMNS))
    sql = (
        f"INSERT INTO actives_file_load_audit ({', '.join(LOAD_AUDIT_COLUMNS)}) "
        f"VALUES ({placeholders})"
    )
    cursor.execute(sql, tuple(record.get(column) for column in LOAD_AUDIT_COLUMNS))


def _file_load_succeeded(cursor, file_id: str) -> bool:
    cursor.execute(
        "SELECT status FROM actives_file_load_audit WHERE file_id = %s LIMIT 1",
        (file_id,),
    )
    result = cursor.fetchone()
    return bool(result and result[0] in {"SUCCEEDED", "REJECTED_FILE_LOADED"})


def _row_reject_reason(row: list[str]) -> str | None:
    values = dict(zip(EXPECTED_COLUMNS, row))
    if not values["ICCID"].strip():
        return "NULL_OR_EMPTY_ICCID"
    if not values["CustomerNumber"].strip():
        return "NULL_OR_EMPTY_CUSTOMER_NUMBER"

    company_id = values["CompanyID"].strip()
    if not company_id:
        return "NULL_OR_ZERO_COMPANY_ID"
    try:
        if Decimal(company_id).is_zero():
            return "NULL_OR_ZERO_COMPANY_ID"
    except InvalidOperation:
        pass  # The assessment rejects zero, while non-empty nonnumeric IDs remain text values.
    return None


def _display_file_name(file_key: str) -> str:
    """Return the source basename, removing MinIO's collision suffix when present."""
    basename = os.path.basename(file_key)
    return re.sub(r"\.[0-9a-f]{64}$", "", basename)


def _insert_batch(cursor, table_name: str, columns: tuple[str, ...], rows: list[tuple]) -> None:
    if not rows:
        return
    quoted_columns = ", ".join(f"`{column}`" for column in columns)
    placeholders = ", ".join(["%s"] * len(columns))
    sql = f"INSERT INTO {table_name} ({quoted_columns}) VALUES ({placeholders})"
    cursor.executemany(sql, rows)


def _source_order(file_name: str) -> tuple[str, int, str] | None:
    match = FILENAME_PATTERN.fullmatch(os.path.basename(file_name))
    if not match:
        return None
    return (
        match.group("region").upper(),
        int(match.group("sequence")),
        match.group("timestamp"),
    )


def _incoming_is_at_least_as_new(existing_file_name: str | None, incoming_file_name: str) -> bool:
    """Keep retries from an older feed sequence from replacing newer raw rows."""
    if not existing_file_name or os.path.basename(existing_file_name) == incoming_file_name:
        return True
    existing_order = _source_order(existing_file_name)
    incoming_order = _source_order(incoming_file_name)
    if existing_order is None or incoming_order is None:
        return True
    if existing_order[0] == incoming_order[0]:
        return incoming_order[1:] >= existing_order[1:]
    # Sequences are region-specific; across regions, use the filename timestamp.
    return (incoming_order[2], incoming_order[0]) >= (existing_order[2], existing_order[0])


def _raw_insert_values(row: list[str], file_name: str, loaded_at: datetime) -> tuple:
    values_by_header = dict(zip(EXPECTED_COLUMNS, row))
    # ICCID is the unique key, so normalize its outer whitespace before dedupe and storage.
    values_by_header["ICCID"] = values_by_header["ICCID"].strip()
    return (
        values_by_header["ICCID"],
        file_name,
        *(values_by_header[header] for header in EXPECTED_COLUMNS if header != "ICCID"),
        loaded_at,
    )


def _reject_insert_values(
    file_name: str,
    row_number: int,
    reason: str,
    row: list[str],
    rejected_at: datetime,
) -> tuple:
    return (
        _display_file_name(file_name),
        row_number,
        reason,
        *row,
        rejected_at,
    )


def _stage_file_rows(
    cursor,
    sqlite_db,
    file_stream,
    source_file_key: str,
    loaded_at: datetime,
) -> tuple[int, int, int]:
    """Write rejects idempotently and stage the latest valid row per ICCID on disk."""
    reject_batch = []
    row_count = 0
    rejected_count = 0
    candidate_valid_count = 0
    binary_stream = (
        gzip.GzipFile(fileobj=file_stream, mode="rb")
        if source_file_key.endswith(".csv.gz")
        else file_stream
    )
    text_stream = io.TextIOWrapper(
        binary_stream,
        encoding="utf-8-sig",
        errors="strict",
        newline="",
    )
    try:
        reader = csv.reader(_checked_text_lines(text_stream), delimiter=CSV_DELIMITER, strict=True)
        header = next(reader, None)
        if header != list(EXPECTED_COLUMNS):
            raise ValueError("Validated file header no longer matches the assessment columns.")

        for row_number, row in enumerate(reader, start=1):
            if not row:
                continue
            row_count += 1
            if len(row) != len(EXPECTED_COLUMNS):
                raise ValueError(
                    f"Data row {row_number} has {len(row)} fields; expected {len(EXPECTED_COLUMNS)}."
                )

            reason = _row_reject_reason(row)
            if reason:
                reject_batch.append(
                    _reject_insert_values(
                        os.path.basename(source_file_key),
                        row_number,
                        reason,
                        row,
                        loaded_at,
                    )
                )
                rejected_count += 1
                if len(reject_batch) >= INSERT_BATCH_SIZE:
                    _insert_batch(
                        cursor,
                        "raw_actives_daily_rejected",
                        REJECT_INSERT_COLUMNS,
                        reject_batch,
                    )
                    reject_batch.clear()
                continue

            candidate_valid_count += 1
            normalized_iccid = row[EXPECTED_COLUMNS.index("ICCID")].strip()
            staged_row = list(row)
            staged_row[EXPECTED_COLUMNS.index("ICCID")] = normalized_iccid
            sqlite_db.execute(
                "INSERT INTO valid_rows (iccid, row_number, row_json) VALUES (?, ?, ?) "
                "ON CONFLICT(iccid) DO UPDATE SET row_number = excluded.row_number, row_json = excluded.row_json",
                (normalized_iccid, row_number, json.dumps(staged_row, ensure_ascii=False)),
            )
    finally:
        text_stream.close()

    if reject_batch:
        _insert_batch(cursor, "raw_actives_daily_rejected", REJECT_INSERT_COLUMNS, reject_batch)

    unique_valid_count = sqlite_db.execute("SELECT COUNT(*) FROM valid_rows").fetchone()[0]
    dropped_duplicates = candidate_valid_count - unique_valid_count
    return row_count, rejected_count, dropped_duplicates


def _write_staged_raw_rows(
    cursor,
    sqlite_db,
    file_name: str,
    loaded_at: datetime,
) -> tuple[int, int]:
    """Upsert staged rows, while preserving data from newer source files."""
    loaded_count = 0
    superseded_count = 0
    sqlite_cursor = sqlite_db.execute(
        "SELECT iccid, row_json FROM valid_rows ORDER BY row_number"
    )

    while True:
        staged = sqlite_cursor.fetchmany(INSERT_BATCH_SIZE)
        if not staged:
            break
        iccids = [item[0] for item in staged]
        placeholders = ", ".join(["%s"] * len(iccids))
        cursor.execute(
            f"SELECT iccid, file_name FROM raw_actives_daily WHERE iccid IN ({placeholders})",
            tuple(iccids),
        )
        existing_files = {row[0]: row[1] for row in cursor.fetchall()}

        insert_rows = []
        for iccid, row_json in staged:
            existing_file_name = existing_files.get(iccid)
            if not _incoming_is_at_least_as_new(existing_file_name, file_name):
                superseded_count += 1
                continue
            feed_row = json.loads(row_json)
            insert_rows.append(_raw_insert_values(feed_row, os.path.basename(file_name), loaded_at))

        _insert_batch(cursor, "raw_actives_daily", RAW_INSERT_COLUMNS, insert_rows)
        loaded_count += len(insert_rows)

    return loaded_count, superseded_count


def load_validated_files(
    connection,
    s3_client,
    bucket_name: str,
    validated_prefix: str,
    dag_run_id: str,
) -> dict:
    """Load validated files to Doris, isolating failures by file and skipping successful reruns."""
    cursor = connection.cursor()
    summary = {
        "files_seen": 0,
        "files_loaded": 0,
        "files_skipped": 0,
        "loaded_rows": 0,
        "rejected_rows": 0,
        "duplicate_rows_dropped": 0,
        "superseded_rows": 0,
        "file_errors": [],
    }
    try:
        validated_objects = list_objects(s3_client, bucket_name, validated_prefix)
        feed_objects = [
            item
            for item in validated_objects
            if item["Key"].rsplit("/", 1)[-1].endswith((".csv", ".csv.gz"))
        ]
        feed_objects.sort(key=incoming_sort_key)
        summary["files_seen"] = len(feed_objects)

        for object_info in feed_objects:
            source_file_key = object_info["Key"]
            file_name = _display_file_name(source_file_key)
            file_sha256 = None
            file_id = None
            file_stream = None
            started_at = _utc_now_naive()
            audit_record = None
            sqlite_db = None

            try:
                file_sha256 = get_processed_object_digest(s3_client, bucket_name, source_file_key)
                file_id = make_load_file_id(bucket_name, source_file_key, file_sha256)
                if _file_load_succeeded(cursor, file_id):
                    summary["files_skipped"] += 1
                    LOGGER.info(
                        "Skipping previously loaded file: s3://%s/%s sha256=%s",
                        bucket_name,
                        source_file_key,
                        file_sha256,
                    )
                    continue

                audit_record = {
                    "file_id": file_id,
                    "source_file_key": source_file_key,
                    "file_name": file_name,
                    "sha256": file_sha256,
                    "status": "PROCESSING",
                    "row_count": 0,
                    "loaded_rows": 0,
                    "rejected_rows": 0,
                    "duplicate_rows_dropped": 0,
                    "superseded_rows": 0,
                    "dag_run_id": dag_run_id,
                    "started_at": started_at,
                    "completed_at": None,
                    "error_message": None,
                }
                _upsert_load_audit(cursor, audit_record)

                file_stream, _, downloaded_sha256 = download_object_to_spool(
                    s3_client,
                    bucket_name,
                    source_file_key,
                )
                if downloaded_sha256 != file_sha256:
                    file_stream.close()
                    raise RuntimeError("Validated object checksum changed while it was being downloaded.")

                sqlite_db = sqlite3.connect("")
                sqlite_db.execute("PRAGMA temp_store = FILE")
                sqlite_db.execute(
                    "CREATE TABLE valid_rows (iccid TEXT PRIMARY KEY, row_number INTEGER NOT NULL, row_json TEXT NOT NULL)"
                )
                try:
                    row_count, rejected_count, dropped_duplicates = _stage_file_rows(
                        cursor,
                        sqlite_db,
                        file_stream,
                        source_file_key,
                        started_at,
                    )
                    sqlite_db.commit()
                finally:
                    file_stream.close()

                loaded_count, superseded_count = _write_staged_raw_rows(
                    cursor,
                    sqlite_db,
                    file_name,
                    started_at,
                )
                completed_at = _utc_now_naive()
                audit_record.update(
                    {
                        "status": "SUCCEEDED",
                        "row_count": row_count,
                        "loaded_rows": loaded_count,
                        "rejected_rows": rejected_count,
                        "duplicate_rows_dropped": dropped_duplicates,
                        "superseded_rows": superseded_count,
                        "completed_at": completed_at,
                    }
                )
                _upsert_load_audit(cursor, audit_record)
                summary["files_loaded"] += 1
                summary["loaded_rows"] += loaded_count
                summary["rejected_rows"] += rejected_count
                summary["duplicate_rows_dropped"] += dropped_duplicates
                summary["superseded_rows"] += superseded_count
                LOGGER.info(
                    "Loaded file=%s rows_seen=%s loaded=%s rejected=%s duplicate_rows_dropped=%s superseded=%s",
                    source_file_key,
                    row_count,
                    loaded_count,
                    rejected_count,
                    dropped_duplicates,
                    superseded_count,
                )
            except Exception as error:
                if is_doris_replica_unavailable(error):
                    raise RuntimeError(
                        "Doris cannot load the validated file because the required tablet replica has no live "
                        "backend. Loading stopped at the first affected file. Restore the Doris backend or "
                        "repair the table replica, then rerun this DAG."
                    ) from error
                error_message = str(error)[:2000]
                summary["file_errors"].append(source_file_key)
                LOGGER.exception(
                    "Could not load validated file=%s; continuing with other files: %s",
                    source_file_key,
                    error,
                )
                if audit_record is not None:
                    audit_record.update(
                        {
                            "status": "FAILED",
                            "completed_at": _utc_now_naive(),
                            "error_message": error_message,
                        }
                    )
                    try:
                        _upsert_load_audit(cursor, audit_record)
                    except Exception:
                        LOGGER.exception("Could not record failed-load audit for file=%s", source_file_key)
            finally:
                if file_stream is not None:
                    file_stream.close()
                if sqlite_db is not None:
                    sqlite_db.close()

        return summary
    finally:
        cursor.close()


def _rejection_reason_from_key(source_file_key: str, rejected_prefix: str) -> str:
    relative_key = source_file_key[len(rejected_prefix):]
    reason = relative_key.split("/", 1)[0]
    return reason or "unknown"


def load_rejected_files(
    connection,
    s3_client,
    bucket_name: str,
    rejected_prefix: str,
    dag_run_id: str,
) -> dict:
    """Copy Task 1 rejected-file rows (or a file-level marker) into Doris' rejected table."""
    cursor = connection.cursor()
    summary = {
        "files_seen": 0,
        "files_loaded": 0,
        "files_skipped": 0,
        "rejected_rows": 0,
        "file_errors": [],
    }
    try:
        rejected_objects = list_objects(s3_client, bucket_name, rejected_prefix)
        rejected_objects.sort(key=lambda item: item["Key"])
        summary["files_seen"] = len(rejected_objects)

        for object_info in rejected_objects:
            source_file_key = object_info["Key"]
            file_name = _display_file_name(source_file_key)
            task1_reason = _rejection_reason_from_key(source_file_key, rejected_prefix)
            file_reject_reason = f"FILE_REJECTED_{task1_reason.upper()}"[:64]
            file_sha256 = None
            file_id = None
            file_stream = None
            sqlite_db = None
            audit_record = None
            started_at = _utc_now_naive()
            inserted_rejected_rows = 0

            try:
                file_sha256 = get_processed_object_digest(s3_client, bucket_name, source_file_key)
                file_id = make_load_file_id(bucket_name, source_file_key, file_sha256)
                if _file_load_succeeded(cursor, file_id):
                    summary["files_skipped"] += 1
                    LOGGER.info(
                        "Skipping previously loaded rejected file: s3://%s/%s",
                        bucket_name,
                        source_file_key,
                    )
                    continue

                audit_record = {
                    "file_id": file_id,
                    "source_file_key": source_file_key,
                    "file_name": file_name,
                    "sha256": file_sha256,
                    "status": "PROCESSING_REJECTED_FILE",
                    "row_count": 0,
                    "loaded_rows": 0,
                    "rejected_rows": 0,
                    "duplicate_rows_dropped": 0,
                    "superseded_rows": 0,
                    "dag_run_id": dag_run_id,
                    "started_at": started_at,
                    "completed_at": None,
                    "error_message": None,
                }
                _upsert_load_audit(cursor, audit_record)

                file_stream, _, downloaded_sha256 = download_object_to_spool(
                    s3_client,
                    bucket_name,
                    source_file_key,
                )
                if downloaded_sha256 != file_sha256:
                    raise RuntimeError("Rejected object checksum changed while it was being downloaded.")

                sqlite_db = sqlite3.connect("")
                sqlite_db.execute("PRAGMA temp_store = FILE")
                sqlite_db.execute(
                    "CREATE TABLE rejected_rows (row_number INTEGER PRIMARY KEY, row_json TEXT NOT NULL)"
                )
                content_error = None
                physical_row_count = 0
                uncompressed_name = re.sub(r"\.[0-9a-f]{64}$", "", file_name)
                is_gzip = uncompressed_name.endswith(".csv.gz")
                try:
                    binary_stream = (
                        gzip.GzipFile(fileobj=file_stream, mode="rb")
                        if is_gzip
                        else file_stream
                    )
                    text_stream = io.TextIOWrapper(
                        binary_stream,
                        encoding="utf-8-sig",
                        errors="strict",
                        newline="",
                    )
                    try:
                        reader = csv.reader(
                            _checked_text_lines(text_stream),
                            delimiter=CSV_DELIMITER,
                            strict=True,
                        )
                        header = next(reader, None)
                        if header != list(EXPECTED_COLUMNS):
                            raise ValueError("Rejected file does not have the expected 46-column header.")

                        for row_number, row in enumerate(reader, start=1):
                            if not row:
                                continue
                            physical_row_count += 1
                            if len(row) != len(EXPECTED_COLUMNS):
                                raise ValueError(
                                    f"Rejected file row {row_number} has {len(row)} fields; "
                                    f"expected {len(EXPECTED_COLUMNS)}."
                                )
                            sqlite_db.execute(
                                "INSERT INTO rejected_rows (row_number, row_json) VALUES (?, ?)",
                                (row_number, json.dumps(row, ensure_ascii=False)),
                            )
                    finally:
                        text_stream.close()
                except (UnicodeError, csv.Error, OSError, EOFError, zlib.error, ValueError) as error:
                    content_error = error
                    LOGGER.warning(
                        "Rejected file cannot be mapped to the raw schema; recording file-level rejection: "
                        "file=%s reason=%s detail=%s",
                        source_file_key,
                        task1_reason,
                        error,
                    )
                finally:
                    file_stream.close()

                sqlite_db.commit()
                if content_error is not None or physical_row_count == 0:
                    placeholder_row = [None] * len(EXPECTED_COLUMNS)
                    placeholder = _reject_insert_values(
                        file_name,
                        0,
                        file_reject_reason,
                        placeholder_row,
                        started_at,
                    )
                    _insert_batch(
                        cursor,
                        "raw_actives_daily_rejected",
                        REJECT_INSERT_COLUMNS,
                        [placeholder],
                    )
                    inserted_rejected_rows = 1
                else:
                    sqlite_cursor = sqlite_db.execute(
                        "SELECT row_number, row_json FROM rejected_rows ORDER BY row_number"
                    )
                    while True:
                        staged = sqlite_cursor.fetchmany(INSERT_BATCH_SIZE)
                        if not staged:
                            break
                        rows = []
                        for row_number, row_json in staged:
                            feed_row = json.loads(row_json)
                            reason = _row_reject_reason(feed_row) or file_reject_reason
                            rows.append(
                                _reject_insert_values(
                                    file_name,
                                    row_number,
                                    reason,
                                    feed_row,
                                    started_at,
                                )
                            )
                        _insert_batch(cursor, "raw_actives_daily_rejected", REJECT_INSERT_COLUMNS, rows)
                        inserted_rejected_rows += len(rows)

                completed_at = _utc_now_naive()
                audit_record.update(
                    {
                        "status": "REJECTED_FILE_LOADED",
                        "row_count": physical_row_count,
                        "loaded_rows": 0,
                        "rejected_rows": inserted_rejected_rows,
                        "completed_at": completed_at,
                        "error_message": str(content_error)[:2000] if content_error else None,
                    }
                )
                _upsert_load_audit(cursor, audit_record)
                summary["files_loaded"] += 1
                summary["rejected_rows"] += inserted_rejected_rows
                LOGGER.info(
                    "Loaded Task 1 rejected file into Doris: file=%s reason=%s source_rows=%s "
                    "rejection_rows=%s file_level_record=%s",
                    source_file_key,
                    task1_reason,
                    physical_row_count,
                    inserted_rejected_rows,
                    bool(content_error) or physical_row_count == 0,
                )
            except Exception as error:
                if is_doris_replica_unavailable(error):
                    raise RuntimeError(
                        "Doris cannot load the rejected file because the required tablet replica has no live "
                        "backend. Loading stopped at the first affected file. Restore the Doris backend or "
                        "repair the table replica, then rerun this DAG."
                    ) from error
                summary["file_errors"].append(source_file_key)
                LOGGER.exception(
                    "Could not load Task 1 rejected file=%s; continuing with other files: %s",
                    source_file_key,
                    error,
                )
                if audit_record is not None:
                    audit_record.update(
                        {
                            "status": "FAILED",
                            "rejected_rows": inserted_rejected_rows,
                            "completed_at": _utc_now_naive(),
                            "error_message": str(error)[:2000],
                        }
                    )
                    try:
                        _upsert_load_audit(cursor, audit_record)
                    except Exception:
                        LOGGER.exception("Could not record rejected-file load audit for %s", source_file_key)
            finally:
                if file_stream is not None:
                    file_stream.close()
                if sqlite_db is not None:
                    sqlite_db.close()

        return summary
    finally:
        cursor.close()
