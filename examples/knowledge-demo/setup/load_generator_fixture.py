"""The fixture catalog ``acme_fixture`` for the snippet generator's demo and tests.

It holds a ledger schema with two commented tables, one uncommented table, two views (one declares no
dependencies) and a metric view with two measures, so the generator has comments, a view's dependencies and
metric definitions to read. It is separate from ``acme``, whose comments the eval's
baseline arm reads, and from the showcase catalog ``acme_enterprise``, whose snippet and
graph counts the showcase tests pin. Loading is safe to run again.
"""

from __future__ import annotations

import json
from pathlib import Path

import load_catalog
from unitycatalog.knowledge.client import KnowledgeClient
from unitycatalog.knowledge.errors import KnowledgeApiError

CATALOG = "acme_fixture"
SCHEMA = "ledger"
CATALOG_COMMENT = "Fixture catalog for the snippet generator"
SCHEMA_COMMENT = "Invoices and payments for the snippet generator"

# Per column: name, type name, type text, JSON type, comment (None: no comment).
Column = tuple[str, str, str, str, str | None]

TABLES: dict[str, tuple[str | None, list[Column]]] = {
    "invoices": (
        "One row per invoice issued to a customer",
        [
            ("invoice_id", "LONG", "bigint", "long", "Invoice identifier"),
            ("customer_id", "LONG", "bigint", "long", "Customer billed by the invoice"),
            ("amount_cents", "LONG", "bigint", "long", "Invoice amount in cents"),
            ("status", "STRING", "string", "string", "OPEN, PAID or VOID"),
            ("internal_ref", "STRING", "string", "string", None),
        ],
    ),
    "payments": (
        "One row per captured payment",
        [
            ("payment_id", "LONG", "bigint", "long", "Payment identifier"),
            ("invoice_id", "LONG", "bigint", "long", "Invoice the payment settles"),
            ("captured_on", "DATE", "date", "date", "Day the payment was captured"),
            ("gateway_ref", "STRING", "string", "string", None),
        ],
    ),
    "audit_log": (
        None,
        [
            ("event_id", "LONG", "bigint", "long", None),
            ("detail", "STRING", "string", "string", None),
        ],
    ),
}

VIEW = "open_invoices"
VIEW_COMMENT = "Invoices that are still open"
VIEW_DEFINITION = (
    f"SELECT invoice_id, customer_id, amount_cents FROM {CATALOG}.{SCHEMA}.invoices "
    "WHERE status = 'OPEN'"
)
VIEW_COLUMNS: list[Column] = [
    ("invoice_id", "LONG", "bigint", "long", "Invoice identifier"),
    ("customer_id", "LONG", "bigint", "long", "Customer billed by the invoice"),
    ("amount_cents", "LONG", "bigint", "long", "Invoice amount in cents"),
]

# A view that declares no dependencies: the generator finds its tables in the SQL.
SQL_VIEW = "settled_payments"
SQL_VIEW_COMMENT = "Payments with the invoice each one settles"
SQL_VIEW_DEFINITION = (
    f"SELECT p.payment_id, p.invoice_id FROM {CATALOG}.{SCHEMA}.payments p "
    f"JOIN {SCHEMA}.invoices i ON i.invoice_id = p.invoice_id WHERE i.status = 'PAID'"
)
SQL_VIEW_COLUMNS: list[Column] = [
    ("payment_id", "LONG", "bigint", "long", "Payment identifier"),
    ("invoice_id", "LONG", "bigint", "long", "Invoice the payment settles"),
]

METRIC_VIEW = "invoice_metrics"
METRIC_COMMENT = "Invoice measures by status"
# measure name -> (expression, comment)
MEASURES = {
    "invoiced_cents": ("sum(amount_cents)", "Total invoiced amount in cents"),
    "invoice_count": ("count(*)", "Number of invoices"),
}
METRIC_DEFINITION = f"""version: "0.1"
source: {CATALOG}.{SCHEMA}.invoices
dimensions:
  - name: status
    expr: status
measures:
""" + "".join(
    f"  - name: {name}\n    expr: {expr}\n    comment: {comment}\n"
    for name, (expr, comment) in MEASURES.items()
)


def load_generator_fixture(client: KnowledgeClient, root: Path) -> None:
    """Create the catalog, schema, tables, view and metric view; storage lives under root."""
    _ensure(lambda: client.create_catalog(CATALOG, comment=CATALOG_COMMENT))
    _ensure(lambda: client.create_schema(CATALOG, SCHEMA, comment=SCHEMA_COMMENT))
    for name, (comment, columns) in TABLES.items():
        location = root / name
        location.mkdir(parents=True, exist_ok=True)
        body = {"table_type": "EXTERNAL", "data_source_format": "PARQUET"}
        body["storage_location"] = location.resolve().as_uri()
        _create(client, name, comment, columns, body)
    view_deps = {"dependencies": [{"table": {"table_full_name": _full("invoices")}}]}
    _create(
        client,
        VIEW,
        VIEW_COMMENT,
        VIEW_COLUMNS,
        {"table_type": "VIEW", "view_definition": VIEW_DEFINITION, "view_dependencies": view_deps},
    )
    _create(
        client,
        SQL_VIEW,
        SQL_VIEW_COMMENT,
        SQL_VIEW_COLUMNS,
        {"table_type": "VIEW", "view_definition": SQL_VIEW_DEFINITION},
    )
    metric_columns: list[Column] = [("status", "STRING", "string", "string", None)] + [
        (name, "LONG", "bigint", "long", comment) for name, (_, comment) in MEASURES.items()
    ]
    metadata = {"status": {"metric_view.type": "dimension", "metric_view.expr": "status"}}
    metadata |= {
        name: {"metric_view.type": "measure", "metric_view.expr": expr}
        for name, (expr, _) in MEASURES.items()
    }
    _create(
        client,
        METRIC_VIEW,
        METRIC_COMMENT,
        metric_columns,
        {
            "table_type": "METRIC_VIEW",
            "view_definition": METRIC_DEFINITION,
            "view_dependencies": view_deps,
        },
        metadata,
    )


def commented_columns() -> int:
    """The columns that carry a comment, over every table, the view and the metric view."""
    columns = [c for _, cols in TABLES.values() for c in cols] + VIEW_COLUMNS + SQL_VIEW_COLUMNS
    return sum(1 for c in columns if c[4]) + len(MEASURES)  # each measure column has a comment


def _full(name: str) -> str:
    return f"{CATALOG}.{SCHEMA}.{name}"


def _create(
    client: KnowledgeClient,
    name: str,
    comment: str | None,
    columns: list[Column],
    extra: dict,
    metadata: dict[str, dict] | None = None,
) -> None:
    try:
        client.get_table(_full(name))
        return
    except KnowledgeApiError as error:
        if error.status != 404:
            raise
    body = {
        "name": name,
        "catalog_name": CATALOG,
        "schema_name": SCHEMA,
        "columns": [
            _column(position, column, (metadata or {}).get(column[0], {}))
            for position, column in enumerate(columns)
        ],
        **extra,
    }
    if comment:
        body["comment"] = comment
    client.create_table(body)


def _column(position: int, column: Column, metadata: dict) -> dict:
    name, type_name, type_text, json_type, comment = column
    info = {
        "name": name,
        "type_name": type_name,
        "type_text": type_text,
        "type_json": json.dumps(
            {"name": name, "type": json_type, "nullable": True, "metadata": metadata}
        ),
        "position": position,
        "nullable": True,
    }
    if comment:
        info["comment"] = comment
    return info


def _ensure(call) -> None:
    try:
        call()
    except KnowledgeApiError as error:
        if not load_catalog._is_already_exists(error):
            raise
