"""Create a MinIO S3 client from an Airflow connection."""

import boto3  # MinIO implements the S3 API, so boto3 can send the requests.
from airflow.sdk import Connection  # Retrieve credentials from Airflow only when a task is running.
from botocore.config import Config  # Configure the request signature and S3 URL style.
from task1_config import MINIO_CONNECTION_ID  # Use the one central constant for the Airflow connection ID.


def create_minio_client(connection_id: str = MINIO_CONNECTION_ID):
    """Build the S3 client using settings stored in Airflow, not in code."""
    connection = Connection.get(connection_id)  # Airflow provides the saved connection to this running task.
    extra = connection.extra_dejson  # Extra stores optional S3 settings such as region and addressing style.

    endpoint_url = extra.get("endpoint_url") or connection.host  # Prefer endpoint_url in Extra, then fall back to Host.
    if not endpoint_url:
        raise ValueError(
            f"Airflow connection {connection_id!r} needs a Host or "
            "endpoint_url Extra value."
        )

    # A URL scheme tells boto3 whether to use HTTP or HTTPS; add HTTP when Host is only a hostname and port.
    if "://" not in endpoint_url:
        scheme = extra.get("scheme", "http")
        endpoint_url = f"{scheme}://{endpoint_url}"

    client_options = {  # Collect the options boto3 needs to reach and authenticate with MinIO.
        "service_name": "s3",  # Use S3 operations that MinIO provides.
        "endpoint_url": endpoint_url,  # Use the MinIO API port, not the separate browser UI port.
        "aws_access_key_id": connection.login or extra.get("aws_access_key_id"),
        "aws_secret_access_key": connection.password
        or extra.get("aws_secret_access_key"),
        "region_name": extra.get("region_name", "us-east-1"),
        "config": Config(  # MinIO expects signed S3 API requests and commonly uses path-style URLs.
            signature_version="s3v4",  # Use AWS Signature Version 4 to sign the request.
            s3={"addressing_style": extra.get("addressing_style", "path")},  # Default to /bucket/key URL format.
        ),
    }

    # When configured, `verify` controls TLS certificate verification for HTTPS endpoints.
    if "verify" in extra:
        client_options["verify"] = extra["verify"]

    return boto3.client(**client_options)
