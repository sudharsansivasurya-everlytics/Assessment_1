"""Synchronize this Airflow instance's pipeline metadata to OpenMetadata."""

from __future__ import annotations

from datetime import timedelta

import yaml
from airflow.hooks.base import BaseHook
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.sdk import dag
from pendulum import datetime


OPENMETADATA_IMAGE = "docker.getcollate.io/openmetadata/ingestion:2.0.0"
OPENMETADATA_SERVICE_NAME = "assessment_airflow_local"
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


class OpenMetadataIngestionOperator(DockerOperator):
    """Run the matching OpenMetadata ingestion image without exposing secrets in XCom."""

    def execute(self, context):
        airflow_host = _connection_value("assessment_airflow_source", "host")
        airflow_username = _connection_value("assessment_airflow_source", "login")
        airflow_password = _connection_value("assessment_airflow_source", "password")
        openmetadata_host = _connection_value("openmetadata_default", "host").rstrip("/")
        openmetadata_token = _connection_value("openmetadata_default", "password")

        api_host = (
            openmetadata_host
            if openmetadata_host.endswith("/api")
            else f"{openmetadata_host}/api"
        )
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
                    "hostPort": api_host,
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


@dag(
    dag_id="openmetadata_airflow_metadata_sync",
    description="Refresh this project's Airflow metadata when the ETL DAG completes successfully.",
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


openmetadata_airflow_metadata_sync()
