# OpenMetadata 2.0.0 Doris test-connection compatibility patch

OpenMetadata 2.0.0's automation importer looks for a module-level
`metadata.ingestion.source.database.doris.connection.test_connection`, while
the Doris connector exposes that logic as `DorisConnection.test_connection`.
The base image also lacks the Doris SQLAlchemy dialect. The image build adds
the 2.0.0-era `pydoris-custom` driver, explicitly imports its dialect from the
connection module, and adds a module-level adapter around
`test_connection_db_schema_sources`.

This assessment project's `openmetadata_airflow_metadata_sync` DAG uses the
patched image to ingest Doris and MinIO metadata after every ETL run. The
image is separate from the Astro Airflow image and must be available to the
local Docker daemon that runs `DockerOperator` tasks.

The patch also fixes OpenMetadata's built-in Doris UI connection test only
after it is deployed to the remote OpenMetadata Airflow/ingestion runner.
Building it locally for this assessment DAG does not change that remote
runner.

## Build for the local assessment DAG

Inspect the base image's configured runtime user:

```powershell
docker image inspect docker.getcollate.io/openmetadata/ingestion:2.0.0 --format '{{.Config.User}}'
```

If it reports `airflow`, build the local tag expected by the DAG:

```powershell
docker build `
  --build-arg RUNTIME_USER=airflow `
  -t openmetadata/ingestion:2.0.0-doris-test-compat `
  .\openmetadata-doris-compat
```

If the image reports a numeric user, pass that value instead of `airflow`.

## Deploy for the OpenMetadata UI test

For the remote OpenMetadata Airflow/ingestion runner, push the image to a
registry that runner can access:

```powershell
docker tag openmetadata/ingestion:2.0.0-doris-test-compat `
  <registry>/openmetadata-ingestion:2.0.0-doris-test-compat
docker push <registry>/openmetadata-ingestion:2.0.0-doris-test-compat
```

Point the remote runner at that registry tag and recreate its scheduler/worker
or ingestion task pods. The exact setting depends on whether OpenMetadata was
deployed with Compose or Helm. Then retry **Test Connection** for Doris. The
host, port, and credentials do not need to change.

To roll back, restore the original ingestion image tag and recreate the same
runner components.
