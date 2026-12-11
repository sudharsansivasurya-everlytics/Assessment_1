"""Add the legacy module-level Doris test hook expected by OM 2.0.0."""

from __future__ import annotations

import ast
import importlib
from pathlib import Path
import textwrap


MODULE_NAME = "metadata.ingestion.source.database.doris.connection"
DIALECT_IMPORT = textwrap.dedent(
    '''\


    # UI connection tests may import this module without loading Doris metadata.py.
    import pydoris.sqlalchemy.dialect as _pydoris_sqlalchemy_dialect  # noqa: F401
    '''
)
COMPAT_FUNCTION = textwrap.dedent(
    '''\


    # OpenMetadata 2.0.0 automation workflows import this legacy module-level hook.
    def test_connection(
        metadata: OpenMetadata,
        client: Engine,
        service_connection: DorisConnectionConfig,
        automation_workflow: Optional[AutomationWorkflow] = None,  # noqa: UP045
        timeout_seconds: Optional[int] = THREE_MIN,  # noqa: UP045
    ) -> TestConnectionResult:
        """Bridge the 2.0.0 module-level hook to the Doris connection test."""
        return test_connection_db_schema_sources(
            metadata=metadata,
            engine=client,
            service_connection=service_connection,
            automation_workflow=automation_workflow,
            timeout_seconds=timeout_seconds,
        )
    '''
)


def main() -> None:
    module = importlib.import_module(MODULE_NAME)
    source_path = Path(module.__file__)
    source = source_path.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(source_path))

    top_level_functions = {
        node.name for node in tree.body if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
    }
    has_module_function = "test_connection" in top_level_functions

    has_class_method = any(
        isinstance(node, ast.ClassDef)
        and node.name == "DorisConnection"
        and any(
            isinstance(member, (ast.FunctionDef, ast.AsyncFunctionDef))
            and member.name == "test_connection"
            for member in node.body
        )
        for node in tree.body
    )
    if not has_module_function and not has_class_method:
        raise RuntimeError(
            f"Refusing to patch unexpected Doris connector source: {source_path}"
        )

    patched_source = source.rstrip()
    changed = False
    if "import pydoris.sqlalchemy.dialect" not in source:
        patched_source += DIALECT_IMPORT
        changed = True
    if not has_module_function:
        patched_source += COMPAT_FUNCTION
        changed = True
    if not changed:
        print(f"Doris connection module is already compatible: {source_path}")
        return

    patched_source += "\n"
    ast.parse(patched_source, filename=str(source_path))
    source_path.write_text(patched_source, encoding="utf-8")
    print(f"Added legacy Doris test_connection hook to {source_path}")


if __name__ == "__main__":
    main()
