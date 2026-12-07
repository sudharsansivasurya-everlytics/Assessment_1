"""Create a Doris MySQL-protocol connection from an Airflow connection."""

from airflow.sdk import Connection
from importlib import import_module


DORIS_CONNECTION_ID = "doris_default"
DEFAULT_DORIS_QUERY_PORT = 9030


def create_doris_client(connection_id: str = DORIS_CONNECTION_ID):
    """Return a PyMySQL connection using credentials stored in Airflow."""
    connection = Connection.get(connection_id)
    if not connection.host:
        raise ValueError(f"Airflow connection {connection_id!r} needs a Doris FE host.")
    if not connection.login:
        raise ValueError(f"Airflow connection {connection_id!r} needs a Doris username.")
    if not connection.schema:
        raise ValueError(
            f"Airflow connection {connection_id!r} needs the target Doris database in its Schema field."
        )

    try:
        pymysql = import_module("pymysql")
    except ImportError as error:
        raise RuntimeError(
            "PyMySQL is required for the Doris loader. Rebuild the Astro image after installing requirements.txt."
        ) from error

    client = pymysql.connect(
        host=connection.host,
        port=int(connection.port or DEFAULT_DORIS_QUERY_PORT),
        user=connection.login,
        password=connection.password or "",
        charset="utf8mb4",
        connect_timeout=10,
        read_timeout=60,
        write_timeout=60,
        autocommit=True,
    )
    # Quote the configured schema as a Doris identifier for CREATE DATABASE and USE.
    quoted_schema = "`" + connection.schema.replace("`", "``") + "`"
    try:
        with client.cursor() as cursor:
            cursor.execute(f"CREATE DATABASE IF NOT EXISTS {quoted_schema}")
            cursor.execute(f"USE {quoted_schema}")
    except Exception:
        client.close()
        raise
    return client


def is_doris_replica_unavailable(error: Exception) -> bool:
    """Identify write failures where the required Doris tablet replica has no live backend."""
    message = str(error).casefold()
    return "alive replica num 0" in message and "load required replica num" in message




