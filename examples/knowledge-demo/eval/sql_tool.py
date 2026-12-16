"""A read-only DuckDB engine over Unity Catalog tables."""

import datetime
import decimal
import logging
import os
import shutil
import tempfile
import weakref
from concurrent.futures import ThreadPoolExecutor
from concurrent.futures import TimeoutError as FutureTimeoutError
from pathlib import Path

import duckdb
from unitycatalog.knowledge.client import KnowledgeClient
from unitycatalog.knowledge.errors import KnowledgeApiError

logger = logging.getLogger(__name__)

_QUERY_TIMEOUT_SECONDS = 30


def _quote_id(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'


def _quote_string(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def table_full_name(table: dict) -> str:
    """Compose a TableInfo's three-part name; TableInfo has no full_name field."""
    return f"{table['catalog_name']}.{table['schema_name']}.{table['name']}"


def _may_read_data(client: KnowledgeClient, full_name: str, table_id: str | None) -> bool:
    """Whether the client's token may read the table's data, by UC's READ credential check.

    Only a 200 answer passes. A denial and any other error both skip the table,
    so one unreadable table does not stop the engine from loading the rest.
    """
    if not table_id:
        logger.warning("Skipping %s: no table id to check its data access", full_name)
        return False
    try:
        client.generate_temporary_table_credentials(table_id, "READ")
    except KnowledgeApiError as exc:
        if exc.status == 403:
            logger.warning("Skipping %s: the token may not read its data", full_name)
        else:
            logger.warning(
                "Skipping %s: its data access check failed with status %s", full_name, exc.status
            )
        return False
    return True


def _remove_temp_dir(temp_dir: str) -> None:
    shutil.rmtree(temp_dir, ignore_errors=True)


class SqlEngine:
    """Loads the tables the token may read into a read-only DuckDB catalog; answers SELECTs.

    A table loads only when UC's READ credential check (``temporary-table-credentials``,
    the same gate that governs data access) returns 200 for the token. Any other answer
    skips the table with a warning, so a token that can list a table but not read it
    gets no rows from it. The loaded tables are copied from their Parquet files into a
    temporary DuckDB database file. The engine then attaches that file ``READ_ONLY`` — a
    write through any statement, including a data-modifying CTE, is refused by DuckDB
    itself — and locks the configuration: the engine accepts only a single SELECT
    statement, file reads are disabled, and spilling is disabled, so queries can reach
    only the data loaded at startup. Each query runs on its own cursor so parallel tool
    calls don't block each other. Errors come back as ``{"error": message}`` so a model
    can correct its SQL.
    """

    def __init__(self, client: KnowledgeClient, catalog: str) -> None:
        tables: dict[str, list[tuple[str, str]]] = {}
        try:
            schemas = list(client.list_schemas(catalog))
        except KnowledgeApiError as exc:
            logger.warning("Cannot list schemas in catalog %s: %s", catalog, exc)
            schemas = []
        for schema in schemas:
            try:
                found = list(client.list_tables(catalog, schema["name"]))
            except KnowledgeApiError as exc:
                logger.warning("Cannot list tables in %s.%s: %s", catalog, schema["name"], exc)
                continue
            for table in found:
                if not table.get("storage_location"):
                    continue
                full_name = table_full_name(table)
                if not _may_read_data(client, full_name, table.get("table_id")):
                    continue
                tables.setdefault(schema["name"], []).append((full_name, table["storage_location"]))
        self._build(catalog, tables)

    @classmethod
    def from_paths(cls, tables: dict[str, Path]) -> "SqlEngine":
        """Build an engine from ``{full_name: parquet directory}``, without a server."""
        if not tables:
            raise ValueError("from_paths requires at least one table")
        grouped: dict[str, list[tuple[str, str]]] = {}
        catalog = next(iter(tables)).split(".", maxsplit=1)[0]
        for full_name, path in tables.items():
            _, schema, _ = full_name.split(".", maxsplit=2)
            grouped.setdefault(schema, []).append((full_name, path.as_posix()))
        engine = cls.__new__(cls)
        engine._build(catalog, grouped)
        return engine

    def _build(self, catalog: str, tables: dict[str, list[tuple[str, str]]]) -> None:
        temp_dir = tempfile.mkdtemp(prefix="uc-knowledge-duckdb-")
        self._finalizer = weakref.finalize(self, _remove_temp_dir, temp_dir)
        db_path = os.path.join(temp_dir, "catalog.duckdb")
        self._load_into_file(catalog, tables, db_path)
        self._conn = duckdb.connect(database=":memory:")
        self._conn.execute(f"ATTACH {_quote_string(db_path)} AS {_quote_id(catalog)} (READ_ONLY)")
        # Spilling stays off: DuckDB exempts its temp directory from the
        # external-access restriction, so a temp directory would let queries
        # read files planted there.
        self._conn.execute("SET temp_directory = ''")
        self._conn.execute("SET memory_limit = '1GB'")
        self._conn.execute("SET enable_progress_bar = false")
        self._conn.execute("SET enable_external_access = false")
        self._conn.execute("SET lock_configuration = true")

    def _load_into_file(
        self, catalog: str, tables: dict[str, list[tuple[str, str]]], db_path: str
    ) -> None:
        """Copy the tables into a temporary database file, then flush and close it."""
        scratch = duckdb.connect(database=":memory:")
        try:
            scratch.execute("SET enable_progress_bar = false")
            scratch.execute(f"ATTACH {_quote_string(db_path)} AS {_quote_id(catalog)}")
            for schema, entries in tables.items():
                self._create_schema(scratch, catalog, schema, entries)
        finally:
            scratch.close()

    def _create_schema(
        self,
        conn: duckdb.DuckDBPyConnection,
        catalog: str,
        schema: str,
        entries: list[tuple[str, str]],
    ) -> None:
        try:
            conn.execute(f"CREATE SCHEMA {_quote_id(catalog)}.{_quote_id(schema)}")
        except duckdb.Error as exc:
            logger.warning("Skipping schema %s.%s: %s", catalog, schema, exc)
            return
        for full_name, location in entries:
            path = location.removeprefix("file://").rstrip("/")
            table = full_name.split(".")[-1]
            try:
                conn.execute(
                    f"CREATE TABLE {_quote_id(catalog)}.{_quote_id(schema)}.{_quote_id(table)} AS "
                    f"SELECT * FROM read_parquet({_quote_string(path + '/*.parquet')})"
                )
            except duckdb.Error as exc:
                logger.warning("Skipping unreadable table %s: %s", full_name, exc)

    def close(self) -> None:
        """Release the connection and delete the temporary database file."""
        self._conn.close()
        self._finalizer()

    def query(self, sql: str, max_rows: int = 200) -> dict:
        """Run one SELECT and return ``{columns, rows, row_count, truncated}``."""
        try:
            statements = duckdb.extract_statements(sql)
        except duckdb.Error as exc:
            return {"error": str(exc)}
        if len(statements) != 1 or statements[0].type != duckdb.StatementType.SELECT:
            return {"error": "Only a single SELECT statement is allowed"}
        cursor = self._conn.cursor()
        pool = ThreadPoolExecutor(max_workers=1)
        try:
            return pool.submit(self._execute, cursor, statements[0].query, max_rows).result(
                timeout=_QUERY_TIMEOUT_SECONDS
            )
        except FutureTimeoutError:
            # Interrupt the cursor; a failed interrupt must not block this call,
            # so the worker thread may outlive it.
            cursor.interrupt()
            return {"error": f"Query timed out after {_QUERY_TIMEOUT_SECONDS} seconds"}
        except duckdb.Error as exc:
            return {"error": str(exc)}
        finally:
            pool.shutdown(wait=False)

    def _execute(self, cursor: duckdb.DuckDBPyConnection, sql: str, max_rows: int) -> dict:
        result = cursor.execute(sql)
        columns = [column[0] for column in result.description]
        rows = result.fetchmany(max_rows + 1)
        truncated = len(rows) > max_rows
        return {
            "columns": columns,
            "rows": [[_jsonable(value) for value in row] for row in rows[:max_rows]],
            "row_count": min(len(rows), max_rows),
            "truncated": truncated,
        }


def _jsonable(value):
    """Turn DuckDB values that JSON cannot represent into strings."""
    if isinstance(value, (datetime.datetime, datetime.date)):
        return value.isoformat()
    if isinstance(value, decimal.Decimal):
        return str(value)
    if isinstance(value, bytes):
        return value.decode("utf-8", "replace")
    return value
