"""Tests for the read-only SqlEngine over DuckDB."""

import json
from concurrent.futures import ThreadPoolExecutor

import duckdb
import httpx
import pytest
from sql_tool import SqlEngine
from unitycatalog.knowledge.client import KnowledgeClient
from unitycatalog.knowledge.errors import KnowledgeApiError

pytestmark = pytest.mark.knowledge_loop


def write_parquet(path, rows=3):
    path.mkdir(parents=True, exist_ok=True)
    duckdb.sql(f"SELECT i AS n FROM range({rows}) t(i)").write_parquet(str(path / "part-0.parquet"))
    return path


@pytest.fixture
def engine(tmp_path):
    orders = write_parquet(tmp_path / "orders", rows=250)
    return SqlEngine.from_paths({"acme.sales.orders": orders})


class FakeCatalogClient:
    """Just enough of KnowledgeClient for SqlEngine loading.

    ``list_tables`` returns real TableInfo shapes: no ``full_name`` field. Each
    table's ``table_id`` is its name, and ``statuses`` maps a table name to the
    status its READ credential check answers (200 when absent).
    """

    def __init__(self, locations, schemas=({"name": "sales"},), statuses=None):
        self.locations = locations
        self.schemas = schemas
        self.statuses = statuses or {}
        self.checks = []

    def list_schemas(self, catalog):
        return list(self.schemas)

    def list_tables(self, catalog, schema):
        return [
            {
                "catalog_name": catalog,
                "schema_name": schema,
                "name": table,
                "table_id": table,
                "storage_location": location,
            }
            for table, location in self.locations.items()
        ]

    def generate_temporary_table_credentials(self, table_id, operation):
        self.checks.append((table_id, operation))
        status = self.statuses.get(table_id, 200)
        if status != 200:
            raise KnowledgeApiError(status, "PERMISSION_DENIED", "no data access")


@pytest.mark.parametrize(
    "sql",
    [
        "CREATE TABLE copied AS SELECT 1",
        "COPY acme.sales.orders TO '/tmp/out.parquet' (FORMAT PARQUET)",
        "INSERT INTO acme.sales.orders VALUES (1)",
        "ATTACH ':memory:' AS evil",
        "PRAGMA database_list",
        "WITH d AS (DELETE FROM acme.sales.orders RETURNING *) SELECT * FROM d",
        "WITH u AS (UPDATE acme.sales.orders SET n = 999 RETURNING *) SELECT * FROM u",
        "WITH i AS (INSERT INTO acme.sales.orders VALUES (999) RETURNING *) SELECT * FROM i",
    ],
)
def test_run_sql_rejects_writes(engine, sql):
    assert "error" in engine.query(sql)


@pytest.mark.parametrize(
    "sql",
    [
        "WITH d AS (DELETE FROM acme.sales.orders RETURNING *) SELECT * FROM d",
        "WITH u AS (UPDATE acme.sales.orders SET n = 999 RETURNING *) SELECT * FROM u",
        "WITH i AS (INSERT INTO acme.sales.orders VALUES (999) RETURNING *) SELECT * FROM i",
    ],
)
def test_run_sql_data_modifying_ctes_change_nothing(engine, sql):
    before = engine.query("SELECT count(*) AS c FROM acme.sales.orders")
    assert "error" in engine.query(sql)
    assert engine.query("SELECT count(*) AS c FROM acme.sales.orders") == before


def test_client_loaded_tables_reject_data_modifying_ctes(tmp_path):
    location = write_parquet(tmp_path / "orders")
    client = FakeCatalogClient({"orders": f"file://{location}/"})
    engine = SqlEngine(client, "acme")
    before = engine.query("SELECT count(*) AS c FROM acme.sales.orders")
    assert "error" in engine.query(
        "WITH d AS (DELETE FROM acme.sales.orders RETURNING *) SELECT * FROM d"
    )
    assert engine.query("SELECT count(*) AS c FROM acme.sales.orders") == before


def test_run_sql_rejects_two_statements(engine):
    assert "error" in engine.query("SELECT 1; DROP TABLE x")


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT * FROM read_csv('/etc/passwd')",
        "SELECT * FROM glob('/*')",
    ],
)
def test_run_sql_cannot_read_files(engine, sql):
    assert "disabled by configuration" in engine.query(sql)["error"]


def test_run_sql_cannot_read_a_planted_parquet_file(engine, tmp_path):
    planted = tmp_path / "leak.parquet"
    duckdb.sql("SELECT 1 AS secret").write_parquet(str(planted))
    result = engine.query(f"SELECT * FROM read_parquet('{planted}')")
    assert "disabled by configuration" in result["error"]


def test_engine_leaves_no_temp_directory_to_read_from(tmp_path):
    planted = tmp_path / ".tmp" / "leak.csv"
    planted.parent.mkdir()
    planted.write_text("secret\nhunter2\n")
    engine = SqlEngine.from_paths({"acme.sales.orders": write_parquet(tmp_path / "orders", rows=3)})
    result = engine.query(f"SELECT * FROM read_csv('{planted}')")
    assert "disabled by configuration" in result["error"]
    assert engine.query("SELECT current_setting('temp_directory')")["rows"] == [[""]]


def test_run_sql_cannot_unlock(engine):
    assert "error" in engine.query("SET enable_external_access = true")


def test_run_sql_truncates_at_200(engine):
    result = engine.query("SELECT n FROM acme.sales.orders")
    assert result["row_count"] == 200
    assert result["truncated"] is True
    assert len(result["rows"]) == 200
    assert result["columns"] == ["n"]


def test_run_sql_returns_rows_without_truncation(engine):
    result = engine.query("SELECT n FROM acme.sales.orders WHERE n < 2")
    assert result["rows"] == [[0], [1]]
    assert result["row_count"] == 2
    assert result["truncated"] is False


def test_run_sql_reports_duckdb_errors(engine):
    assert "error" in engine.query("SELECT nope FROM acme.sales.orders")


def test_run_sql_reports_parse_errors(engine):
    result = engine.query("SELECT * FROM acme.sales.orders AS OF TIMESTAMP '2020-01-01'")
    assert "error" in result


def test_run_sql_handles_parallel_queries(engine):
    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(
            pool.map(
                lambda _: engine.query("SELECT count(*) AS c FROM acme.sales.orders"), range(8)
            )
        )
    assert all(result["rows"] == [[250]] for result in results)


def test_engine_loads_tables_from_a_client(tmp_path):
    """A TableInfo without full_name (the real server shape) still loads."""
    location = write_parquet(tmp_path / "orders")
    client = FakeCatalogClient({"orders": f"file://{location}/"})
    engine = SqlEngine(client, "acme")
    assert engine.query("SELECT count(*) AS c FROM acme.sales.orders")["rows"] == [[3]]


def test_engine_checks_read_credentials_before_loading(tmp_path):
    location = write_parquet(tmp_path / "orders")
    client = FakeCatalogClient({"orders": f"file://{location}/"})
    SqlEngine(client, "acme")
    assert client.checks == [("orders", "READ")]


def test_engine_skips_a_table_the_token_may_not_read(tmp_path, caplog):
    orders = write_parquet(tmp_path / "orders")
    refunds = write_parquet(tmp_path / "refunds")
    client = FakeCatalogClient(
        {"orders": f"file://{orders}/", "refunds": f"file://{refunds}/"},
        statuses={"refunds": 403},
    )
    with caplog.at_level("WARNING", logger="sql_tool"):
        engine = SqlEngine(client, "acme")
    assert "error" in engine.query("SELECT * FROM acme.sales.refunds")
    assert engine.query("SELECT count(*) AS c FROM acme.sales.orders")["rows"] == [[3]]
    assert "acme.sales.refunds" in caplog.text


@pytest.mark.parametrize("status", [404, 500, 503])
def test_engine_skips_a_table_whose_check_fails_with_another_status(tmp_path, status):
    refunds = write_parquet(tmp_path / "refunds")
    client = FakeCatalogClient({"refunds": f"file://{refunds}/"}, statuses={"refunds": status})
    engine = SqlEngine(client, "acme")
    assert "error" in engine.query("SELECT * FROM acme.sales.refunds")


def credential_check_client(locations, answers):
    """A real KnowledgeClient over MockTransport: the catalog's tables, and each table's
    READ credential answer (a 200 with a URL when not given in ``answers``)."""

    def handler(request):
        path = request.url.path
        if path.endswith("/schemas"):
            return httpx.Response(200, json={"schemas": [{"name": "sales"}]})
        if path.endswith("/tables"):
            return httpx.Response(
                200,
                json={
                    "tables": [
                        {
                            "catalog_name": "acme",
                            "schema_name": "sales",
                            "name": name,
                            "table_id": name,
                            "storage_location": location,
                        }
                        for name, location in locations.items()
                    ]
                },
            )
        if path.endswith("/temporary-table-credentials"):
            table_id = json.loads(request.read())["table_id"]
            return answers.get(table_id, httpx.Response(200, json={"url": "file:///unused"}))
        raise AssertionError(f"unexpected request {path}")

    return KnowledgeClient(
        "http://uc.test", transport=httpx.MockTransport(handler), sleep=lambda s: None
    )


@pytest.mark.parametrize(
    "answer",
    [
        lambda: httpx.Response(201, json={"url": "file:///x"}),
        lambda: httpx.Response(302, json={"url": "file:///x"}),
        lambda: httpx.Response(204),
        lambda: httpx.Response(
            302, headers={"content-type": "text/html"}, content=b"<html>moved</html>"
        ),
    ],
    ids=["201-json", "302-json", "204-empty", "302-html"],
)
def test_engine_loads_a_table_only_on_status_200(tmp_path, answer):
    orders = write_parquet(tmp_path / "orders")
    refunds = write_parquet(tmp_path / "refunds")
    client = credential_check_client(
        {"orders": f"file://{orders}/", "refunds": f"file://{refunds}/"},
        {"refunds": answer()},
    )
    engine = SqlEngine(client, "acme")
    assert "error" in engine.query("SELECT * FROM acme.sales.refunds")
    assert engine.query("SELECT count(*) AS c FROM acme.sales.orders")["rows"] == [[3]]


def test_engine_warns_on_a_real_403_and_loads_the_rest(tmp_path, caplog):
    orders = write_parquet(tmp_path / "orders")
    refunds = write_parquet(tmp_path / "refunds")
    denied = httpx.Response(
        403, json={"error_code": "PERMISSION_DENIED", "message": "no data access"}
    )
    client = credential_check_client(
        {"orders": f"file://{orders}/", "refunds": f"file://{refunds}/"}, {"refunds": denied}
    )
    with caplog.at_level("WARNING", logger="sql_tool"):
        engine = SqlEngine(client, "acme")
    assert "may not read its data" in caplog.text
    assert "acme.sales.refunds" in caplog.text
    assert engine.query("SELECT count(*) AS c FROM acme.sales.orders")["rows"] == [[3]]


def test_engine_skips_a_table_without_a_table_id(tmp_path):
    refunds = write_parquet(tmp_path / "refunds")

    class NoTableId(FakeCatalogClient):
        def list_tables(self, catalog, schema):
            return [{**table, "table_id": None} for table in super().list_tables(catalog, schema)]

    engine = SqlEngine(NoTableId({"refunds": f"file://{refunds}/"}), "acme")
    assert "error" in engine.query("SELECT * FROM acme.sales.refunds")


def test_engine_skips_tables_without_a_storage_location():
    client = FakeCatalogClient({"orders": None})
    engine = SqlEngine(client, "acme")
    assert "error" in engine.query("SELECT * FROM acme.sales.orders")


def test_engine_skips_unreadable_tables(tmp_path):
    client = FakeCatalogClient({"missing": f"file://{tmp_path}/missing", "readable": "bad"})
    engine = SqlEngine(client, "acme")
    assert "error" in engine.query("SELECT * FROM acme.sales.orders")


def test_from_paths_without_tables_raises():
    with pytest.raises(ValueError):
        SqlEngine.from_paths({})


def test_progress_bar_is_disabled(engine):
    result = engine.query("SELECT current_setting('enable_progress_bar')")
    assert result["rows"] == [[False]]
