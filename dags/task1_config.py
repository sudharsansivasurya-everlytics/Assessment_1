"""Central defaults and runtime settings for the Task 1 Actives workflow."""

from airflow.sdk import Variable  # Airflow Variables hold settings that may differ between environments.


MINIO_CONNECTION_ID = "minio_default"  # Keep service credentials in this Airflow Connection, never in source code.
TASK1_CONFIG_VARIABLE = "actives_file_validation_config"  # One JSON Variable stores the bucket and object prefixes.
ASSESSMENT_FOLDER = "SSS Assessment 1"  # Group this assessment's output under one recognizable folder.
ASSESSMENT_ROOT_PREFIX = f"mediation/{ASSESSMENT_FOLDER}/"  # Shared folder for both outcome types.
VALIDATED_ROOT_PREFIX = f"{ASSESSMENT_ROOT_PREFIX}validated/"  # Parent folder for accepted files.
REJECTED_ROOT_PREFIX = f"{ASSESSMENT_ROOT_PREFIX}rejected/"  # Parent folder for rejected files.
LEGACY_VALIDATED_ROOT_PREFIX = "mediation/validated/"  # Keep old results in duplicate and sequence history.
LEGACY_REJECTED_ROOT_PREFIX = "mediation/rejected/"  # Keep old results in duplicate and sequence history.

# These defaults match the assessment and let the DAG explain itself even before a Variable is configured.
DEFAULT_TASK1_CONFIG = {
    "bucket_name": "crushftp",  # The S3/MinIO bucket named in the assessment.
    "landing_prefix": "mediation/landing/",  # New input files are read only from this prefix.
    "validated_prefix": VALIDATED_ROOT_PREFIX,  # Accepted files go inside the assessment's validated folder.
    "rejected_prefix": REJECTED_ROOT_PREFIX,  # Rejected files and reason folders go inside the assessment's rejected folder.
}

REQUIRED_TASK1_CONFIG_KEYS = tuple(DEFAULT_TASK1_CONFIG)  # Keep validation in sync with the default settings above.


def get_task1_config() -> dict[str, str]:
    """Load the Airflow Variable at task runtime and validate its required values."""
    # Fetching here avoids a metadata database request every time Airflow parses the DAG file.
    variable_config = Variable.get(
        TASK1_CONFIG_VARIABLE,
        default=DEFAULT_TASK1_CONFIG,
        deserialize_json=True,
    )

    # A JSON Variable should contain an object/dictionary, not a string or list.
    if not isinstance(variable_config, dict):
        raise ValueError(
            f"Airflow Variable {TASK1_CONFIG_VARIABLE!r} must contain a JSON object."
        )

    # Merge supplied values over the defaults so omitted keys still have safe assessment values.
    config = {**DEFAULT_TASK1_CONFIG, **variable_config}

    # Reject empty or non-text settings before they can create confusing S3 requests.
    for key in REQUIRED_TASK1_CONFIG_KEYS:
        value = config.get(key)
        if not isinstance(value, str) or not value.strip():
            raise ValueError(
                f"Airflow Variable {TASK1_CONFIG_VARIABLE!r} needs a non-empty string for {key!r}."
            )
        config[key] = value.strip()

    # Prefixes must end with '/' so matching is limited to the intended folder-like path.
    for key in ("landing_prefix", "validated_prefix", "rejected_prefix"):
        if not config[key].endswith("/"):
            raise ValueError(
                f"Airflow Variable {TASK1_CONFIG_VARIABLE!r}: {key!r} must end with '/'."
            )

    return config
