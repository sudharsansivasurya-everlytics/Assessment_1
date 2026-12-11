"""Synchronize this Airflow instance, Doris, and MinIO metadata to OpenMetadata."""

from __future__ import annotations

from datetime import timedelta
from urllib.parse import quote

import yaml
from airflow.hooks.base import BaseHook
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.sdk import dag, task
from pendulum import datetime


OPENMETADATA_IMAGE = "docker.getcollate.io/openmetadata/ingestion:2.0.0"
OPENMETADATA_COMPAT_IMAGE = "openmetadata/ingestion:2.0.0-doris-test-compat"
OPENMETADATA_SERVICE_NAME = "assessment_airflow_local"
DORIS_SERVICE_NAME = "assessment_doris"
MINIO_SERVICE_NAME = "assessment_minio"
AIRFLOW_DAG_FILTER = "^end_to_end_etl_working_dag$"
INGESTION_COMMAND = (
    "import os, yaml; "
    "from metadata.workflow.metadata import MetadataWorkflow; "
    "workflow = MetadataWorkflow.create(yaml.safe_load(os.environ['config'])); "
    "workflow.execute(); workflow.raise_from_status(); "
    "workflow.print_status(); workflow.stop()"
)


def _connection_value(connection_id: str, field: str) -> str:
    """Read a required field from an Airflow Connection at task runtime."""
    connection = BaseHook.get_connection(connection_id)
    value = getattr(connection, field)
    if not value:
        raise ValueError(
            f"Airflow Connection {connection_id!r} must define {field!r}."
        )
    return value


def _openmetadata_api_host() -> str:
    """Return the OpenMetadata API base URL from its Airflow connection."""
    host = _connection_value("openmetadata_default", "host").rstrip("/")
    return host if host.endswith("/api") else f"{host}/api"


def _doris_service_connection_config() -> dict:
    """Build Doris connector settings from the existing Airflow connection."""
    connection = BaseHook.get_connection("doris_default")
    if not connection.host or not connection.port:
        raise ValueError("Airflow Connection 'doris_default' must define host and port.")
    if not connection.login:
        raise ValueError("Airflow Connection 'doris_default' must define a username.")

    config = {
        "type": "Doris",
        "hostPort": f"{connection.host}:{connection.port}",
        "username": connection.login,
    }
    if connection.password:
        config["password"] = connection.password
    if connection.schema:
        config["databaseSchema"] = connection.schema
    return config


def _minio_service_connection_config() -> dict:
    """Build the OpenMetadata S3 config from the MinIO Airflow connection."""
    connection = BaseHook.get_connection("minio_default")
    extra = connection.extra_dejson or {}
    endpoint_url = extra.get("endpoint_url") or connection.host
    if not endpoint_url:
        raise ValueError("Airflow Connection 'minio_default' must define its endpoint.")
    if "://" not in endpoint_url:
        endpoint_url = f"{extra.get('scheme', 'http')}://{endpoint_url}"

    access_key = connection.login or extra.get("aws_access_key_id")
    secret_key = connection.password or extra.get("aws_secret_access_key")
    if not access_key or not secret_key:
        raise ValueError(
            "Airflow Connection 'minio_default' must define its access key and secret key."
        )

    from task1_config import get_task1_config

    return {
        "type": "S3",
        "awsConfig": {
            "awsAccessKeyId": access_key,
            "awsSecretAccessKey": secret_key,
            "awsRegion": extra.get("region_name", "us-east-1"),
            "endPointURL": endpoint_url,
        },
        "bucketNames": [get_task1_config()["bucket_name"]],
    }


def _ensure_openmetadata_service(
    service_collection: str,
    service_type: str,
    service_name: str,
    connection_config: dict,
) -> None:
    """Create a catalog service over the API if the service does not exist yet."""
    import requests

    api_host = _openmetadata_api_host()
    token = _connection_value("openmetadata_default", "password")
    headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/json",
        "Content-Type": "application/json",
    }
    service_url = (
        f"{api_host}/v1/services/{service_collection}/name/"
        f"{quote(service_name, safe='')}"
    )
    response = requests.get(service_url, headers=headers, timeout=(10, 30))
    if response.status_code == 200:
        service = response.json()
        if service.get("serviceType") != service_type:
            raise ValueError(
                f"OpenMetadata service {service_name!r} already exists "
                "with a different service type."
            )
        return
    if response.status_code != 404:
        response.raise_for_status()

    create_response = requests.post(
        f"{api_host}/v1/services/{service_collection}",
        headers=headers,
        json={
            "name": service_name,
            "serviceType": service_type,
            "connection": {"config": connection_config},
        },
        timeout=(10, 30),
    )
    create_response.raise_for_status()


@task(task_id="ensure_doris_database_service")
def ensure_doris_database_service() -> None:
    """Create the Doris service through the API when UI Test Connection is unavailable."""
    _ensure_openmetadata_service(
        service_collection="databaseServices",
        service_type="Doris",
        service_name=DORIS_SERVICE_NAME,
        connection_config=_doris_service_connection_config(),
    )


@task(task_id="ensure_minio_storage_service")
def ensure_minio_storage_service() -> None:
    """Create the MinIO S3-compatible storage service through the OpenMetadata API."""
    _ensure_openmetadata_service(
        service_collection="storageServices",
        service_type="S3",
        service_name=MINIO_SERVICE_NAME,
        connection_config=_minio_service_connection_config(),
    )


class OpenMetadataIngestionOperator(DockerOperator):
    """Run the matching OpenMetadata ingestion image without exposing secrets in XCom."""

    def execute(self, context):
        airflow_host = _connection_value("assessment_airflow_source", "host")
        airflow_username = _connection_value("assessment_airflow_source", "login")
        airflow_password = _connection_value("assessment_airflow_source", "password")
        openmetadata_token = _connection_value("openmetadata_default", "password")
        workflow_config = {
            "source": {
                "type": "airflow",
                "serviceName": OPENMETADATA_SERVICE_NAME,
                "serviceConnection": {
                    "config": {
                        "type": "Airflow",
                        "hostPort": airflow_host,
                        "numberOfStatus": 10,
                        "connection": {
                            "type": "RestAPI",
                            "authConfig": {
                                "username": airflow_username,
                                "password": airflow_password,
                            },
                            "apiVersion": "auto",
                            "verifySSL": True,
                        },
                    }
                },
                "sourceConfig": {
                    "config": {
                        "type": "PipelineMetadata",
                        "pipelineFilterPattern": {
                            "includes": [AIRFLOW_DAG_FILTER],
                        },
                    }
                },
            },
            "sink": {"type": "metadata-rest", "config": {}},
            "workflowConfig": {
                "loggerLevel": "INFO",
                "openMetadataServerConfig": {
                    "hostPort": _openmetadata_api_host(),
                    "authProvider": "openmetadata",
                    "securityConfig": {"jwtToken": openmetadata_token},
                },
            },
        }

        # DockerOperator keeps private_environment out of rendered task fields.
        self._private_environment = {
            "config": yaml.safe_dump(workflow_config, sort_keys=False),
        }
        return super().execute(context)


class DorisMetadataIngestionOperator(DockerOperator):
    """Extract Doris tables and columns and publish them to OpenMetadata."""

    def execute(self, context):
        openmetadata_token = _connection_value("openmetadata_default", "password")
        workflow_config = {
            "source": {
                "type": "doris",
                "serviceName": DORIS_SERVICE_NAME,
                "serviceConnection": {
                    "config": _doris_service_connection_config(),
                },
                "sourceConfig": {
                    "config": {
                        "type": "DatabaseMetadata",
                        "includeTables": True,
                        "includeViews": True,
                    }
                },
            },
            "sink": {"type": "metadata-rest", "config": {}},
            "workflowConfig": {
                "loggerLevel": "INFO",
                "openMetadataServerConfig": {
                    "hostPort": _openmetadata_api_host(),
                    "authProvider": "openmetadata",
                    "securityConfig": {"jwtToken": openmetadata_token},
                },
            },
        }

        # DockerOperator keeps the token and source password out of rendered task fields.
        self._private_environment = {
            "config": yaml.safe_dump(workflow_config, sort_keys=False),
        }
        return super().execute(context)


class MinioMetadataIngestionOperator(DockerOperator):
    """Extract MinIO bucket and manifest metadata through OpenMetadata's S3 connector."""

    def execute(self, context):
        openmetadata_token = _connection_value("openmetadata_default", "password")
        workflow_config = {
            "source": {
                "type": "s3",
                "serviceName": MINIO_SERVICE_NAME,
                "serviceConnection": {
                    "config": _minio_service_connection_config(),
                },
                "sourceConfig": {
                    "config": {
                        "type": "StorageMetadata",
                    }
                },
            },
            "sink": {"type": "metadata-rest", "config": {}},
            "workflowConfig": {
                "loggerLevel": "INFO",
                "openMetadataServerConfig": {
                    "hostPort": _openmetadata_api_host(),
                    "authProvider": "openmetadata",
                    "securityConfig": {"jwtToken": openmetadata_token},
                },
            },
        }

        # The bucket's existing openmetadata.json manifest supplies file structure details.
        # Keep the bot token and MinIO keys out of rendered task fields and XCom.
        self._private_environment = {
            "config": yaml.safe_dump(workflow_config, sort_keys=False),
        }
        return super().execute(context)


@dag(
    dag_id="openmetadata_airflow_metadata_sync",
    description=(
        "Refresh MinIO, Doris, and Airflow pipeline metadata after every ETL run."
    ),
    schedule=None,
    start_date=datetime(2025, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    default_args={
        "owner": "SSS",
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
    },
    tags=["openmetadata", "metadata-sync"],
)
def openmetadata_airflow_metadata_sync():
    ensure_doris_service = ensure_doris_database_service()
    ensure_minio_service = ensure_minio_storage_service()

    OpenMetadataIngestionOperator(
        task_id="sync_airflow_pipeline_metadata",
        image=OPENMETADATA_IMAGE,
        entrypoint=["python", "-c", INGESTION_COMMAND],
        environment={"pipelineType": "metadata"},
        docker_url="unix:///var/run/docker.sock",
        auto_remove="success",
        mount_tmp_dir=False,
        api_version="auto",
        execution_timeout=timedelta(minutes=20),
    )

    doris_metadata_ingestion = DorisMetadataIngestionOperator(
        task_id="sync_doris_database_metadata",
        image=OPENMETADATA_COMPAT_IMAGE,
        entrypoint=["python", "-c", INGESTION_COMMAND],
        environment={"pipelineType": "metadata"},
        docker_url="unix:///var/run/docker.sock",
        auto_remove="success",
        mount_tmp_dir=False,
        api_version="auto",
        execution_timeout=timedelta(minutes=30),
    )
    ensure_doris_service >> doris_metadata_ingestion

    minio_metadata_ingestion = MinioMetadataIngestionOperator(
        task_id="sync_minio_storage_metadata",
        image=OPENMETADATA_COMPAT_IMAGE,
        entrypoint=["python", "-c", INGESTION_COMMAND],
        environment={"pipelineType": "metadata"},
        docker_url="unix:///var/run/docker.sock",
        auto_remove="success",
        mount_tmp_dir=False,
        api_version="auto",
        execution_timeout=timedelta(minutes=30),
    )
    ensure_minio_service >> minio_metadata_ingestion


openmetadata_airflow_metadata_sync()
