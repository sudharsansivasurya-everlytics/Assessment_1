Overview
========

Welcome to Astronomer! This project was generated after you ran 'astro dev init' using the Astronomer CLI. This readme describes the contents of the project, as well as how to run Apache Airflow on your local machine.

Project Contents
================

Your Astro project contains the following files and folders:

- `dags/main_dag.py`: Defines the manually triggered end-to-end Actives ETL DAG.
- `dags/task2_loader.py`: Supplies Doris table-creation and loading tasks to that DAG.
- `dags/minio_connection.py`: Creates an S3 client from the `minio_default` Airflow connection.
- `dags/file_validation.py`: Checks file names, CSV structure, encoding, and sequence numbers.
- `dags/minio_file_handler.py`: Lists, downloads, hashes, and moves MinIO objects.
- `dags/task1_config.py`: Defines fixed defaults and loads non-secret runtime paths from an Airflow Variable.
- `dags/doris_connection.py` and `dags/doris_loader.py`: Connect to Doris, create the requested tables, audit validation, and load validated rows idempotently.
- `include/doris_tables.sql`: DDL for the two Task 1 audit tables and three Task 2 raw/load tables.
- Dockerfile: This file contains a versioned Astro Runtime Docker image that provides a differentiated Airflow experience. If you want to execute other commands or overrides at runtime, specify them here.
- include: This folder contains any additional files that you want to include as part of your project. It is empty by default.
- packages.txt: Install OS-level packages needed for your project by adding them to this file. It is empty by default.
- requirements.txt: Install Python packages needed by your DAGs and the Astro Runtime.
- plugins: Add custom or community plugins for your project to this file. It is empty by default.
- airflow_settings.yaml: Use this local-only file to specify Airflow Connections, Variables, and Pools instead of entering them in the Airflow UI as you develop Dags in this project.

Deploy Your Project Locally
===========================

Start Airflow on your local machine by running 'astro dev start'.

This command will spin up five Docker containers on your machine, each for a different Airflow component:

- Postgres: Airflow's Metadata Database
- Scheduler: The Airflow component responsible for monitoring and triggering tasks
- Dag Processor: The Airflow component responsible for parsing Dags
- API Server: The Airflow component responsible for serving the Airflow UI and API
- Triggerer: The Airflow component responsible for triggering deferred tasks

When all five containers are ready the command will open the browser to the Airflow UI at http://localhost:8080/. You should also be able to access your Postgres Database at 'localhost:5432/postgres' with username 'postgres' and password 'postgres'.

Note: If you already have either of the above ports allocated, you can either [stop your existing Docker containers or change the port](https://www.astronomer.io/docs/astro/cli/troubleshoot-locally#ports-are-not-available-for-my-local-airflow-webserver).

Deploy Your Project to Astronomer
=================================

If you have an Astronomer account, pushing code to a Deployment on Astronomer is simple. For deploying instructions, refer to Astronomer documentation: https://www.astronomer.io/docs/astro/deploy-code/

Contact
=======

The Astronomer CLI is maintained with love by the Astronomer team. To report a bug or suggest a change, reach out to our support.

End-to-end ETL working DAG
===============================

### What the workflow does

The `end_to_end_etl_working_dag` DAG (shown in Airflow as **End to end ETL working dag**) processes objects in bucket `crushftp` under `mediation/landing/`, validates and routes them, then loads the outcomes into Doris. It runs only when triggered manually from the Airflow UI; starting the local Astro environment does not schedule a run. It only reads new source files from `landing/`; already moved files are not read again as input.

The tasks run in this order:

1. `ensure_doris_tables` creates the audit and raw tables before validation starts.
2. `check_landing_files` lists the landing prefix and logs `No files found in the provided path: ...` when it is empty.
3. `validate_and_reject` checks the landing prefix again immediately before processing, validates each file, audits its eight checks, and moves it to the correct destination.
4. `verified_count` and `rejected_count` report this run's outcomes.
5. `load_raw_table` starts only after both count tasks succeed, then loads validated and rejected outcomes into Doris.

The check task passes only a small object count to the validator through Airflow XCom; it does not pass a potentially large file listing. The two count tasks receive the summary from `validate_and_reject` through XCom. These are per-run counts, not totals of every object already stored in the outcome folders. Their values appear in each task's log and XCom result.

### Checks and destination paths

Each input file is checked in the assessment's order. The first failed check determines the rejection folder:

1. The filename must match the assessment's region, instance, feed, sequence, timestamp, and `.csv` or `.csv.gz` format.
2. The object must contain at least one byte.
3. The file must contain at least one data row below its header.
4. The content must be readable UTF-8 text (a UTF-8 BOM is allowed); `.csv.gz` content is decompressed before parsing.
5. The header must exactly match the assessment's 46 column names in order, and every data row must have the same number of fields as the header.
6. The file's SHA-256 checksum must not match a previously processed file.
7. Its sequence number must be greater than the last processed sequence for that region.

Passing files move to `mediation/SSS Assessment 1/validated/<original path below landing>/`. Failed files move to `mediation/SSS Assessment 1/rejected/<reason>/<original path below landing>/`. The validator creates visible assessment folder markers in MinIO even when no files are waiting; reason folders appear as files are rejected. The first failed check determines the reason folder. Existing objects under the previous validated/rejected paths stay where they are, but remain part of duplicate and sequence history:

| Reason | Meaning |
| --- | --- |
| `pattern_mismatch` | The filename does not match the required pattern. |
| `zero_size` | The object has no bytes. |
| `not_text_format` | The content is not readable UTF-8 CSV text or valid gzip data. |
| `header_only` | The file has no nonblank data rows. |
| `invalid_column_count` | The header differs from the expected columns or a data row has the wrong width. |
| `duplicate` | The exact file bytes were already processed. |
| `sequence_invalid` | The sequence is not greater than the processed high-watermark for its region. |

CSV parsing uses semicolons, as required by the assessment. Blank lines are ignored. Previously validated and rejected files both count as processed history for duplicate and sequence checks.

### Safe moves and failures

Objects are moved by copying to the outcome prefix and deleting the landing copy only after the copy succeeds. The DAG stores a SHA-256 checksum on copied objects so later duplicate checks can avoid downloading them. If a run stops after a copy but before deleting the landing object, that remaining landing object is picked up on retry and handled against the processed-file history; repeated rejection destinations are handled without overwriting an existing object.

Rule failures are normal rejections: the DAG logs the reason, moves the file, and continues with the batch. S3 or local I/O errors are logged per file; the DAG continues with other files and raises at the end if any source file remains unresolved, allowing Airflow's configured retries to try again.

### MinIO connection and read-only count check

The local `airflow_settings.yaml` defines the `minio_default` AWS connection for this environment. The S3 API endpoint is `http://34.130.209.7:32010`; port `30957` is for the MinIO web UI and is not used by the DAG. Keep connection credentials in this gitignored local file or enter them in Airflow's UI; do not commit them. The Extra field can include `region_name` (default `us-east-1`), `addressing_style` (default `path`), and `scheme` (default `http` when the endpoint has no scheme).

Fixed assessment rules, such as the filename pattern, expected header, CSV delimiter, and chunk sizes, are Python constants in the helper modules. Environment-specific paths and bucket name are stored in the Airflow Variable `actives_file_validation_config` as JSON and can be edited under **Admin → Variables**. The MinIO endpoint and API credentials belong in the Airflow Connection `minio_default`; credentials must not be placed in Variables or source code. Airflow Variables are loaded at task runtime rather than while the scheduler parses the DAG.

To run the workflow, start the local Astro environment with `astro dev start`, import the local MinIO/Doris connections and variable with `astro dev object import`, then trigger `end_to_end_etl_working_dag` once. The DAG creates the Doris tables, completes file validation and routing, and then loads the results.

Task 2: Doris raw-table loading
==============================

The `load_raw_table` task is the final stage of `end_to_end_etl_working_dag`. It scans both Task 1 outcome prefixes. Validated files are parsed as the assessment's 46-column semicolon CSV feed (`.csv` and `.csv.gz`) and accepted rows go to `raw_actives_daily`. Rows with missing `iccid`, missing `customernumber`, or empty/zero `companyid` go to `raw_actives_daily_rejected` with the assessment reason code and original row values. Task 1 rejected files are also represented in `raw_actives_daily_rejected`: parseable files contribute each original row with a `FILE_REJECTED_<reason>` code, while unreadable files or files with a different header/row shape get one file-level record with `row_number=0`. A bad file is logged and isolated; the task continues through the remaining files, then raises so Airflow can retry failures.

The Task 1 validation DAG validates and routes files in MinIO and records file outcomes and individual checks in Doris. The Task 2 loader creates and uses these tables in the Doris database selected by the Airflow connection:

| Table | Purpose |
| --- | --- |
| `actives_file_validation_audit` | Latest outcome for each source file, including status, rejection reason, routing destination, and checksum. |
| `actives_task1_validation_audit` | One row for each ordered Task 1 file rule, including pass, fail, skip, or processing error. |
| `actives_file_load_audit` | Durable file-level load status, row counts, checksum, and retry/idempotency key. |
| `raw_actives_daily` | Accepted feed rows with source filename and UTC `loaded_at`. |
| `raw_actives_daily_rejected` | Task 2 row rejects and Task 1 rejected-file rows or file-level records, using the requested raw-column list. |

`actives_file_validation_audit` uses the requested `file_name`, `status`, `reject_reason`, `region`, `instance_num`, `sequence_num`, `file_timestamp`, `content_sha256`, `file_size_bytes`, `source_key`, `destination_key`, `details`, and `processed_a` columns. `processed_a` stores the latest audit update time. The table keeps the latest outcome per file name.

### Doris connection

The local `airflow_settings.yaml` defines `doris_default` from the provided connection sheet: host `34.130.209.7`, mapped MySQL-client port `31545`, username `root`, an empty password because the sheet leaves that field blank, and Schema `SSS_assessment_db`. Doris rejected `SSS assessment db` as an invalid database name, so spaces are replaced with underscores. The connection creates this database with `CREATE DATABASE IF NOT EXISTS` before selecting it. The account needs permission to create the database and five tables and insert/update their rows. Doris accepts MySQL protocol clients (the FE's default in-cluster query port is `9030`); this project uses PyMySQL. The dependency is in `requirements.txt`, so rebuild/restart the Astro environment after changing requirements.

The end-to-end DAG begins with `ensure_doris_tables`, which applies [include/doris_tables.sql](include/doris_tables.sql) with `CREATE TABLE IF NOT EXISTS`. This makes the audit tables available before Task 1 writes its validation records. The tables use one replica, matching the assessment's supplied DDL; change that property in the SQL file if the cluster requires a different replication count. Doris requires unique-key columns at the start of a table definition, so `iccid` is first in the raw table while all assessment fields remain available by name.

### Ordered Doris results

Doris does not guarantee row order unless a query uses `ORDER BY`. The raw table also stores `iccid` first because it is the unique key; [include/doris_read_queries.sql](include/doris_read_queries.sql) selects columns in the requested display order and sorts raw rows by `file_name, iccid` and rejected rows by `file_name, row_number, reject_reason`.

### Loader assumptions

- `iccid` is the row de-duplication key because the supplied Doris DDL declares it as the unique key. Within one file, the last occurrence of an ICCID wins. Across files, the feed sequence and timestamp from the filename determine which row is newer; an older retry cannot overwrite a newer file's row.
- The loader stores the source filename (basename) in both raw tables' `file_name` columns, matching the requested rejected-row layout. For rejected rows it records the specific row rule (`NULL_OR_EMPTY_ICCID`, `NULL_OR_EMPTY_CUSTOMER_NUMBER`, or `NULL_OR_ZERO_COMPANY_ID`) when applicable; otherwise a Task 1 rejected file retains its file-level reason. It checks required fields after trimming whitespace and trims ICCID before loading. Other feed values stay as supplied.
- `actives_file_load_audit.file_id` is a SHA-256 identity of the bucket, object key, and file contents. A `SUCCEEDED` file is skipped on reruns. Partial writes are safe to retry because raw rows and rejected rows have deterministic unique keys.
- `loaded_at` and audit timestamps are UTC. A non-empty, nonnumeric `companyid` is retained; only empty or numerically zero values are rejected.

## Automatic OpenMetadata sync

`openmetadata_airflow_metadata_sync` refreshes the `assessment_airflow_local` Airflow pipeline service, Doris database metadata, and MinIO storage metadata after every `end_to_end_etl_working_dag` run. Doris uses the database selected by `doris_default`. The MinIO sync is limited to the `crushftp` bucket selected by the Task 1 configuration. On first run, the sync DAG creates `assessment_doris` and `assessment_minio` services through the OpenMetadata API, bypassing the broken Doris UI Test Connection workflow. The MinIO service is registered as an S3 storage service because OpenMetadata 2.0.0 provides an S3 connector for S3-compatible endpoints.

The `crushftp/openmetadata.json` manifest describes seven containers: `mediation/landing`, the `mahmood` and `sreeja` validated/rejected paths, and `mediation/SSS Assessment 1/validated` plus `mediation/SSS Assessment 1/rejected`. The SSS Assessment 1 validated path is described as semicolon-delimited CSV; the rejected path is unstructured data. MinIO does not provide AWS CloudWatch metrics. The OpenMetadata 2.0.0 S3 connector logs metric lookup warnings and records bucket object counts and sizes as zero, while continuing to ingest bucket and manifest metadata.

The Doris and MinIO workflows use the local compatibility image `openmetadata/ingestion:2.0.0-doris-test-compat`, which must be available to the Docker daemon used by this local Astro project. Build it with:

```powershell
docker build --build-arg RUNTIME_USER=airflow `
  -t openmetadata/ingestion:2.0.0-doris-test-compat `
  .\openmetadata-doris-compat
```

This local Astro setup runs ingestion images through Docker. `docker-compose.override.yml` mounts the Docker socket into the scheduler; this gives Airflow scheduler tasks control of the local Docker daemon. Keep this setup in a trusted local development environment and do not deploy the socket mount to a shared or production Airflow scheduler.

Before triggering the ETL DAG:

1. The current OpenMetadata address uses HTTP. This project can use it as configured, but the bot token will be sent without transport encryption. Prefer HTTPS when the server endpoint supports it.
2. In OpenMetadata, create or select an ingestion bot and generate its JWT token. See [OpenMetadata authentication](https://docs.open-metadata.org/v1.12.x/api-reference/authentication).
3. In the local Airflow UI, open **Admin > Connections** and create `openmetadata_default` if it is missing. Set the connection type to **HTTP**, Host to `http://34.130.209.7:32712/api`, and the bot JWT in **Password**. The bot must be allowed to create database/storage services and ingest metadata.
4. Keep `doris_default` and `minio_default` configured with their existing endpoints and credentials. The sync reads both connections at task runtime; their credentials are not stored in the DAG code.
5. Keep `assessment_airflow_source` configured for the existing Airflow pipeline sync: connection type **HTTP**, host `http://host.docker.internal:8080`, and the local Airflow API username/password in **Login** and **Password**.
6. Rebuild/restart the local Astro environment so the providers and DAG changes are loaded. The sync DAG has no independent time schedule; the ETL DAG triggers it after every run.

Docker Desktop and the local Airflow environment must be running when you trigger the ETL DAG. OpenMetadata's remote scheduler cannot reach this workstation's local Airflow endpoint; this project runs the matching OpenMetadata connectors alongside the local Airflow instance.
