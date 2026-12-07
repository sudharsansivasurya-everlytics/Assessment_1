"""List, read, hash, and safely move objects in the MinIO bucket."""

import hashlib
import tempfile
from typing import BinaryIO

from botocore.exceptions import ClientError

CHUNK_SIZE = 1024 * 1024  # Read one MiB at a time.
SPOOL_MEMORY_LIMIT = 64 * 1024 * 1024  # Larger files are written to temporary disk storage.
BUCKET_NAME = "crushftp"  # Default for older two-argument helper calls; the DAG passes its Airflow Variable value.


def _resolve_bucket_and_key(bucket_name: str, object_key: str | None) -> tuple[str, str]:
    """Support older helper calls while allowing the DAG to pass a configured bucket explicitly."""
    if object_key is None:
        return BUCKET_NAME, bucket_name
    return bucket_name, object_key


def list_objects(
    s3_client,
    bucket_name: str,
    prefix: str | None = None,
) -> list[dict]:
    """List every real object under a prefix, following all S3 response pages."""
    if prefix is None:  # Keep the old (client, prefix) call working for local helper users.
        bucket_name, prefix = BUCKET_NAME, bucket_name
    objects = []  # Accumulate object metadata across pages so callers can sort or count the complete prefix.
    paginator = s3_client.get_paginator("list_objects_v2")  # MinIO may split a large listing into several pages.

    # The paginator keeps requesting the next page until every matching object has been returned.
    for page in paginator.paginate(Bucket=bucket_name, Prefix=prefix):
        for item in page.get("Contents", []):
            # S3 can contain folder marker objects; they are not input files.
            if not item["Key"].endswith("/"):
                objects.append(item)

    return objects


def head_object_if_exists(
    s3_client,
    bucket_name: str,
    object_key: str | None = None,
):
    """Return object metadata, or None when the destination key does not exist."""
    bucket_name, object_key = _resolve_bucket_and_key(bucket_name, object_key)
    try:
        # HEAD reads metadata only, so this avoids downloading the object's contents.
        return s3_client.head_object(Bucket=bucket_name, Key=object_key)
    except ClientError as error:
        error_code = error.response.get("Error", {}).get("Code")
        status_code = error.response.get("ResponseMetadata", {}).get(
            "HTTPStatusCode"
        )
        # Treat only a genuine not-found response as an absent key; permission and server errors must surface.
        if status_code == 404 or error_code in {"404", "NoSuchKey", "NotFound"}:
            return None
        raise


def ensure_folder_marker(s3_client, bucket_name: str, prefix: str) -> None:
    """Create an empty S3 object so MinIO displays an otherwise-empty folder prefix."""
    if not prefix.endswith("/"):
        raise ValueError(f"Folder prefix must end with '/': {prefix!r}")

    if head_object_if_exists(s3_client, bucket_name, prefix) is None:
        # S3-compatible storage has no real directories; a zero-byte key ending in '/' makes one visible.
        s3_client.put_object(Bucket=bucket_name, Key=prefix, Body=b"")


def hash_object(
    s3_client,
    bucket_name: str,
    object_key: str | None = None,
) -> str:
    """Calculate a SHA-256 fingerprint by streaming an existing object in small chunks."""
    bucket_name, object_key = _resolve_bucket_and_key(bucket_name, object_key)
    response = s3_client.get_object(Bucket=bucket_name, Key=object_key)
    body = response["Body"]
    digest = hashlib.sha256()

    try:
        while True:  # Read until the S3 response body reports end-of-file.
            chunk = body.read(CHUNK_SIZE)
            if not chunk:
                break
            digest.update(chunk)
    finally:
        body.close()

    return digest.hexdigest()


def get_processed_object_digest(
    s3_client,
    bucket_name: str,
    object_key: str | None = None,
) -> str:
    """Use saved checksum metadata, or hash older objects that lack it."""
    bucket_name, object_key = _resolve_bucket_and_key(bucket_name, object_key)
    object_head = s3_client.head_object(Bucket=bucket_name, Key=object_key)
    saved_digest = object_head.get("Metadata", {}).get("sha256")
    if saved_digest:  # New files already store this digest during their copy to an outcome prefix.
        return saved_digest
    # Older files may not have custom metadata, so compute their checksum once as a fallback.
    return hash_object(s3_client, bucket_name, object_key)


def download_object_to_spool(
    s3_client,
    bucket_name: str,
    object_key: str | None = None,
) -> tuple[BinaryIO, int, str]:
    """Download one object to a temporary stream and return its byte size and SHA-256 hash."""
    bucket_name, object_key = _resolve_bucket_and_key(bucket_name, object_key)
    response = s3_client.get_object(Bucket=bucket_name, Key=object_key)
    body = response["Body"]
    # Small objects stay in memory; large ones spill to a temporary file instead of using excessive RAM.
    spool = tempfile.SpooledTemporaryFile(
        max_size=SPOOL_MEMORY_LIMIT,
        mode="w+b",
    )
    digest = hashlib.sha256()
    object_size = 0

    try:
        # Hash and count the exact original bytes while copying them into the temporary stream.
        while True:
            chunk = body.read(CHUNK_SIZE)
            if not chunk:
                break
            object_size += len(chunk)
            digest.update(chunk)
            spool.write(chunk)
    except Exception:
        # Do not leave a temporary file open if the S3 download fails partway through.
        spool.close()
        raise
    finally:
        body.close()

    spool.seek(0)  # Rewind so the validation code can read the complete file from its first byte.
    return spool, object_size, digest.hexdigest()


def move_object(
    s3_client,
    bucket_name: str,
    source_key: str,
    destination_key: str,
    digest: str,
    validated_prefix: str,
) -> str:
    """Copy an object to its outcome prefix, then delete the landing copy only after a successful copy."""
    # Save source metadata and headers before copying so useful object information can be preserved.
    source_head = s3_client.head_object(Bucket=bucket_name, Key=source_key)
    destination_head = head_object_if_exists(s3_client, bucket_name, destination_key)

    if destination_head is not None:  # A previous attempt may have copied the object before stopping.
        existing_digest = destination_head.get("Metadata", {}).get("sha256")
        if not existing_digest:
            existing_digest = hash_object(s3_client, bucket_name, destination_key)

        if existing_digest == digest:  # Identical destination means the earlier copy succeeded; finish the move.
            s3_client.delete_object(Bucket=bucket_name, Key=source_key)
            return destination_key

        if destination_key.startswith(validated_prefix):  # Never overwrite a different file already accepted as valid.
            raise RuntimeError(
                "Validated destination already exists with different content: "
                f"{destination_key}"
            )

        # Keep both rejected files if the same name is rejected more than once.
        destination_key = f"{destination_key}.{digest}"  # Preserve both rejected files when their names collide.
        if head_object_if_exists(s3_client, bucket_name, destination_key) is not None:
            raise RuntimeError(f"Rejected destination already exists: {destination_key}")

    metadata = dict(source_head.get("Metadata", {}))  # Retain existing custom metadata on the copied object.
    metadata["sha256"] = digest
    copy_options = {
        "Bucket": bucket_name,
        "Key": destination_key,
        "CopySource": {"Bucket": bucket_name, "Key": source_key},
        "MetadataDirective": "REPLACE",
        "Metadata": metadata,
    }

    # Keep the source's common HTTP headers on the copied object.
    headers_to_keep = (  # Preserve common HTTP metadata that S3 would otherwise drop when metadata is replaced.
        "ContentType",
        "ContentEncoding",
        "CacheControl",
        "ContentDisposition",
        "ContentLanguage",
        "Expires",
    )
    for header_name in headers_to_keep:
        if source_head.get(header_name) is not None:
            copy_options[header_name] = source_head[header_name]

    s3_client.copy_object(**copy_options)  # Create the destination first; never delete the source before this succeeds.
    s3_client.delete_object(Bucket=bucket_name, Key=source_key)  # Complete the move only after the copy is confirmed.
    return destination_key
