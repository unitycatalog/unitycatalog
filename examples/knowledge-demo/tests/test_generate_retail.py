"""Checks for the knowledge demo's retail dataset generator and catalog loader."""

import datetime as dt

import duckdb
import generate_retail
import load_catalog
import pytest
from load_catalog import KnowledgeApiError

REFERENCE_DAY = dt.date(2026, 11, 30)
BOUNDARY_LAGS = (91, 90, 89)  # days before REFERENCE_DAY, one on each side of 90
QUESTION_MONTHS = {
    f"{year}-{month:02d}"
    for year in (2025, 2026)
    for month in range(1, 13)
    if (year, month) <= (2026, 11)
}
IS_TEST = "c.is_test OR ends_with(c.email, '@acme-test.internal')"


@pytest.fixture(scope="session")
def data(tmp_path_factory):
    return generate_retail.generate_retail(tmp_path_factory.mktemp("retail"), seed=42)


@pytest.fixture
def con():
    with duckdb.connect() as connection:
        yield connection


def _view(con, data, table):
    con.execute(
        f"CREATE VIEW {table} AS SELECT * FROM read_parquet('{data[table].as_posix()}/*.parquet')"
    )


def _scalar(con, sql):
    return con.execute(sql).fetchone()[0]


@pytest.mark.knowledge_loop
def test_row_counts(con, data):
    counts = {
        table: _scalar(
            con, f"SELECT count(*) FROM read_parquet('{data[table].as_posix()}/*.parquet')"
        )
        for table in ("customers", "orders", "refunds")
    }
    assert counts == {"customers": 500, "orders": 5000, "refunds": 600}


@pytest.mark.knowledge_loop
def test_test_accounts(con, data):
    _view(con, data, "customers")
    assert _scalar(con, "SELECT count(*) FROM customers c WHERE is_test") == 25
    assert _scalar(con, f"SELECT count(*) FROM customers c WHERE {IS_TEST}") == 35


@pytest.mark.knowledge_loop
def test_refund_invariants(con, data):
    _view(con, data, "orders")
    _view(con, data, "refunds")
    assert (
        _scalar(
            con,
            "SELECT count(*) FROM refunds r JOIN orders o ON r.order_id = o.order_id"
            " WHERE o.status <> 'COMPLETED'",
        )
        == 0
    )
    assert (
        _scalar(
            con,
            "SELECT count(*) FROM refunds r JOIN orders o ON r.order_id = o.order_id"
            " WHERE r.refund_ts <= o.order_ts",
        )
        == 0
    )
    assert (
        _scalar(
            con,
            "SELECT count(*) FROM (SELECT r.order_id FROM refunds r JOIN orders o"
            " ON r.order_id = o.order_id GROUP BY r.order_id, o.amount"
            " HAVING sum(r.amount) > o.amount)",
        )
        == 0
    )
    assert (
        _scalar(
            con,
            "SELECT max(per_order) FROM (SELECT count(*) AS per_order FROM refunds GROUP BY order_id)",
        )
        <= 3
    )


@pytest.mark.knowledge_loop
def test_deterministic(tmp_path_factory):
    first = generate_retail.generate_retail(tmp_path_factory.mktemp("deterministic-a"), seed=42)
    second = generate_retail.generate_retail(tmp_path_factory.mktemp("deterministic-b"), seed=42)
    for table in ("customers", "orders", "refunds"):
        checksum = "SELECT sum(hash(columns(*))) FROM read_parquet('{0}/*.parquet')"
        with duckdb.connect() as con:
            # sum(hash(columns(*))) yields one sum per column; compare them all.
            assert (
                con.execute(checksum.format(first[table])).fetchone()
                == con.execute(checksum.format(second[table])).fetchone()
            )


@pytest.mark.knowledge_loop
def test_test_accounts_touch_every_question_period(con, data):
    _view(con, data, "orders")
    _view(con, data, "customers")
    share = _scalar(
        con,
        f"SELECT count_if({IS_TEST}) / cast(count(*) AS DOUBLE)"
        " FROM orders o JOIN customers c ON c.customer_id = o.customer_id",
    )
    assert 0.065 <= share <= 0.075
    months = {
        row[0]
        for row in con.execute(
            f"SELECT strftime(o.order_ts, '%Y-%m') FROM orders o"
            f" JOIN customers c ON c.customer_id = o.customer_id WHERE {IS_TEST}"
        ).fetchall()
    }
    assert QUESTION_MONTHS <= months


@pytest.mark.knowledge_loop
def test_cancelled_and_pending_in_every_period(con, data):
    _view(con, data, "orders")
    for status in ("CANCELLED", "PENDING"):
        months = {
            row[0]
            for row in con.execute(
                "SELECT strftime(order_ts, '%Y-%m') FROM orders WHERE status = ?", [status]
            ).fetchall()
        }
        assert QUESTION_MONTHS <= months, status


@pytest.mark.knowledge_loop
def test_fiscal_q3_has_multi_refund_orders(con, data):
    _view(con, data, "orders")
    _view(con, data, "refunds")
    multi_refund_orders = _scalar(
        con,
        "SELECT count(*) FROM (SELECT o.order_id FROM orders o"
        " JOIN refunds r ON r.order_id = o.order_id"
        " WHERE o.order_ts >= TIMESTAMP '2026-08-01' AND o.order_ts < TIMESTAMP '2026-11-01'"
        " GROUP BY o.order_id HAVING count(*) >= 2)",
    )
    assert multi_refund_orders >= 20


@pytest.mark.knowledge_loop
def test_recency_boundary_customers(con, data):
    _view(con, data, "orders")
    _view(con, data, "customers")
    dates = ", ".join(
        f"DATE '{(REFERENCE_DAY - dt.timedelta(days=lag)).isoformat()}'" for lag in BOUNDARY_LAGS
    )
    on_boundary = _scalar(
        con,
        f"WITH non_test AS (SELECT customer_id FROM customers c WHERE NOT ({IS_TEST})),"
        " last_completed AS (SELECT customer_id, max(order_ts) AS last_ts FROM orders"
        " WHERE status = 'COMPLETED' AND customer_id IN (SELECT customer_id FROM non_test)"
        " GROUP BY customer_id)"
        f" SELECT count(*) FROM last_completed WHERE cast(last_ts AS DATE) IN ({dates})",
    )
    assert on_boundary >= 3


@pytest.mark.knowledge_loop
def test_channel_ranking_trap(con, data):
    _view(con, data, "orders")
    _view(con, data, "refunds")
    _view(con, data, "customers")
    naive_top, net_top = con.execute(
        "WITH in_window AS (SELECT * FROM orders"
        " WHERE order_ts >= TIMESTAMP '2026-02-01' AND order_ts < TIMESTAMP '2026-12-01'),"
        " naive AS (SELECT channel, sum(amount) AS revenue FROM in_window GROUP BY channel),"
        " refunded AS (SELECT order_id, sum(amount) AS refund_total FROM refunds GROUP BY order_id),"
        " net AS (SELECT o.channel, sum(o.amount - coalesce(r.refund_total, 0)) AS revenue"
        " FROM in_window o LEFT JOIN refunded r ON r.order_id = o.order_id"
        " WHERE o.status = 'COMPLETED' AND o.customer_id IN"
        f" (SELECT customer_id FROM customers c WHERE NOT ({IS_TEST}))"
        " GROUP BY o.channel)"
        " SELECT (SELECT channel FROM naive ORDER BY revenue DESC, channel LIMIT 1),"
        " (SELECT channel FROM net ORDER BY revenue DESC, channel LIMIT 1)"
    ).fetchone()
    assert naive_top != net_top


def _net_revenue_by_channel(con, start, end):
    """Net revenue in USD per channel: completed non-test orders placed in the
    window, minus all refunds on those orders (the wiki's definitions)."""
    return dict(
        con.execute(
            f"WITH in_window AS (SELECT * FROM orders"
            f" WHERE order_ts >= TIMESTAMP '{start}' AND order_ts < TIMESTAMP '{end}'),"
            " refunded AS (SELECT order_id, sum(amount) AS refund_total FROM refunds GROUP BY order_id)"
            " SELECT o.channel, sum(o.amount - coalesce(r.refund_total, 0)) / 100.0"
            " FROM in_window o LEFT JOIN refunded r ON r.order_id = o.order_id"
            " WHERE o.status = 'COMPLETED' AND o.customer_id IN"
            f" (SELECT customer_id FROM customers c WHERE NOT ({IS_TEST}))"
            " GROUP BY o.channel"
        ).fetchall()
    )


def _refund_rate(con, start, end):
    """Refund rate in percent: refunds on the window's completed non-test
    orders divided by their amount (the wiki's definition)."""
    return _scalar(
        con,
        f"WITH in_window AS (SELECT o.* FROM orders o JOIN customers c"
        f" ON c.customer_id = o.customer_id WHERE o.order_ts >= TIMESTAMP '{start}'"
        f" AND o.order_ts < TIMESTAMP '{end}' AND o.status = 'COMPLETED' AND NOT ({IS_TEST})),"
        " refunded AS (SELECT order_id, sum(amount) AS refund_total FROM refunds GROUP BY order_id)"
        " SELECT 100.0 * sum(coalesce(r.refund_total, 0)) / sum(o.amount)"
        " FROM in_window o LEFT JOIN refunded r ON r.order_id = o.order_id",
    )


@pytest.mark.knowledge_loop
def test_fiscal_period_changes_the_top_channel(con, data):
    _view(con, data, "orders")
    _view(con, data, "refunds")
    _view(con, data, "customers")
    fiscal = _net_revenue_by_channel(con, "2026-02-01", "2026-12-01")
    calendar = _net_revenue_by_channel(con, "2026-01-01", "2026-12-01")
    assert max(fiscal, key=fiscal.get) != max(calendar, key=calendar.get)


@pytest.mark.knowledge_loop
def test_fiscal_period_moves_q3_net_revenue(con, data):
    _view(con, data, "orders")
    _view(con, data, "refunds")
    _view(con, data, "customers")
    fiscal = sum(_net_revenue_by_channel(con, "2026-08-01", "2026-11-01").values())
    calendar = sum(_net_revenue_by_channel(con, "2026-07-01", "2026-10-01").values())
    assert abs(fiscal - calendar) >= 0.03 * min(fiscal, calendar)


@pytest.mark.knowledge_loop
def test_fiscal_period_moves_q4_refund_rate(con, data):
    _view(con, data, "orders")
    _view(con, data, "refunds")
    _view(con, data, "customers")
    fiscal = _refund_rate(con, "2026-08-01", "2026-11-01")
    calendar = _refund_rate(con, "2026-07-01", "2026-10-01")
    assert abs(fiscal - calendar) >= 0.3


@pytest.mark.knowledge_loop
def test_refunds_stay_within_the_reporting_date(con, data):
    _view(con, data, "refunds")
    assert _scalar(con, "SELECT max(refund_ts) FROM refunds") <= dt.datetime(
        2026, 11, 30, 23, 59, 59
    )


class FakeCatalogClient:
    """A minimal stand-in for KnowledgeClient's catalog calls."""

    def __init__(self):
        self.catalogs = set()
        self.schemas = set()
        self.tables = {}
        self.created_tables = []
        self.tags = {}
        self.domains = {}

    def set_tag(self, securable, full_name, tag_key, tag_value=None):
        self.tags[(securable, full_name, tag_key)] = tag_value
        return {"tag_key": tag_key}

    def create_domain(self, domain_id, *, tag_key, description=None, draft=False):
        if domain_id in self.domains:
            raise KnowledgeApiError(409, "ALREADY_EXISTS", "already exists")
        self.domains[domain_id] = tag_key
        return {"domain_id": domain_id}

    def get_domain(self, domain_id):
        return {"tag_key": self.domains[domain_id]}

    def create_catalog(self, name, *, comment=None):
        if name in self.catalogs:
            raise KnowledgeApiError(400, "CATALOG_ALREADY_EXISTS", "already exists")
        self.catalogs.add(name)
        return {"name": name}

    def create_schema(self, catalog, name, *, comment=None):
        if (catalog, name) in self.schemas:
            raise KnowledgeApiError(400, "SCHEMA_ALREADY_EXISTS", "already exists")
        self.schemas.add((catalog, name))
        return {"name": name}

    def get_table(self, full_name):
        if full_name not in self.tables:
            raise KnowledgeApiError(404, "NOT_FOUND", "not found")
        return self.tables[full_name]

    def create_table(self, body):
        full_name = f"{body['catalog_name']}.{body['schema_name']}.{body['name']}"
        self.tables[full_name] = body
        self.created_tables.append(body)
        return body

    def create_source(self, display_name, *, domain=None):
        raise AssertionError("load_catalog must not create knowledge sources")


@pytest.mark.knowledge_loop
def test_load_catalog_creates_external_parquet_tables_once(data):
    client = FakeCatalogClient()
    load_catalog.load_catalog(client, data)
    load_catalog.load_catalog(client, data)
    assert sorted(client.tables) == [
        "acme.sales.customers",
        "acme.sales.orders",
        "acme.sales.refunds",
    ]
    assert len(client.created_tables) == 3
    assert client.domains == {"finance": "finance", "marketing": "marketing"}
    assert client.tags == {
        ("schema", "acme.sales", "finance"): None,
        ("table", "acme.sales.customers", "marketing"): None,
    }
    orders = client.tables["acme.sales.orders"]
    assert orders["table_type"] == "EXTERNAL"
    assert orders["data_source_format"] == "PARQUET"
    assert orders["storage_location"] == data["orders"].as_uri()
    assert [column["name"] for column in orders["columns"]] == [
        "order_id",
        "customer_id",
        "order_ts",
        "status",
        "amount",
        "channel",
    ]
    comments = {column["name"]: column["comment"] for column in orders["columns"]}
    assert comments["amount"] == "Order amount"
    assert comments["status"] == "Order status"
    refund_comments = {
        column["name"]: column["comment"]
        for column in client.tables["acme.sales.refunds"]["columns"]
    }
    assert refund_comments["amount"] == "Refund amount"
    customer_comments = {
        column["name"]: column["comment"]
        for column in client.tables["acme.sales.customers"]["columns"]
    }
    assert customer_comments["is_test"] == "Internal test account flag"


@pytest.mark.knowledge_loop
def test_duplicate_source_names_are_not_chosen_arbitrarily():
    class DuplicateSources:
        def list_sources(self):
            return iter(
                [
                    {"name": "sources/a", "display_name": "Wiki"},
                    {"name": "sources/b", "display_name": "Wiki"},
                ]
            )

    with pytest.raises(RuntimeError, match="multiple sources"):
        load_catalog.ensure_source(DuplicateSources(), "Wiki")
