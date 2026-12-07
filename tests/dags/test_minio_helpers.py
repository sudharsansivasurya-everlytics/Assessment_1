"""Focused checks for MinIO connection setup and streaming downloads."""

import hashlib
import io
from types import SimpleNamespace
from unittest.mock import patch

from botocore.exceptions import ClientError

from dags.minio_connection import create_minio_client
from dags.minio_file_handler import (
    BUCKET_NAME,
    download_object_to_spool,
    head_object_if_exists,
)


def test_connection_settings_build_an_s3_client():
    connection = SimpleNamespace(
        host="minio.example:9000",
        login="access-key",
        password="secret-key",
        extra_dejson={"scheme": "https", "region_name": "us-west-2"},
    )

    with (
        patch("dags.minio_connection.Connection.get", return_value=connection),
        patch("dags.minio_connection.boto3.client", return_value="s3-client") as client,
    ):
        result = create_minio_client()

    assert result == "s3-client"
    options = client.call_args.kwargs
    assert options["service_name"] == "s3"
    assert options["endpoint_url"] == "https://minio.example:9000"
    assert options["aws_access_key_id"] == "access-key"
    assert options["aws_secret_access_key"] == "secret-key"
    assert options["region_name"] == "us-west-2"


def test_download_streams_object_and_returns_size_and_hash():
    contents = b"sample object contents"
    body = io.BytesIO(contents)
    client = SimpleNamespace(
        get_object=lambda **options: {"Body": body},
    )

    file_stream, size, digest = download_object_to_spool(client, "landing/file.csv")
    try:
        assert file_stream.read() == contents
        assert size == len(contents)
        assert digest == hashlib.sha256(contents).hexdigest()
        assert body.closed
    finally:
        file_stream.close()


def test_missing_object_returns_none():
    error = ClientError(
        {
            "Error": {"Code": "NoSuchKey"},
            "ResponseMetadata": {"HTTPStatusCode": 404},
        },
        "HeadObject",
    )

    class MissingObjectClient:
        def head_object(self, **options):
            assert options == {"Bucket": BUCKET_NAME, "Key": "missing.csv"}
            raise error

    assert head_object_if_exists(MissingObjectClient(), "missing.csv") is None
