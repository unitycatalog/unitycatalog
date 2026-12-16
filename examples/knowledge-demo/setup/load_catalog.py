"""Set up the knowledge demo's catalog: catalog ``acme``, schema ``sales`` and
the three external Parquet tables, plus the helper that finds or creates the
demo's knowledge source."""

from __future__ import annotations

import json
from pathlib import Path

from unitycatalog.knowledge.client import KnowledgeClient
from unitycatalog.knowledge.errors import KnowledgeApiError

CATALOG = "acme"
SCHEMA = "sales"
CATALOG_COMMENT = "Retail data for the knowledge demo"
SCHEMA_COMMENT = "Retail facts for the knowledge demo"

# Per table: comment, then (name, type_name, type_text, json type, comment) per
# column. The column JSON mirrors GET /tables/unity.default.numbers.
TABLES: dict[str, tuple[str, list[tuple[str, str, str, str, str]]]] = {
    "customers": (
        "Demo retail customers",
        [
            ("customer_id", "LONG", "bigint", "long", "Customer identifier"),
            ("name", "STRING", "string", "string", "Customer name"),
            ("email", "STRING", "string", "string", "Customer email"),
            ("country", "STRING", "string", "string", "Customer country"),
            ("segment", "STRING", "string", "string", "Customer segment"),
            ("is_test", "BOOLEAN", "boolean", "boolean", "Internal test account flag"),
            ("created_at", "TIMESTAMP", "timestamp", "timestamp", "Customer creation time"),
        ],
    ),
    "orders": (
        "Demo retail orders",
        [
            ("order_id", "LONG", "bigint", "long", "Order identifier"),
            ("customer_id", "LONG", "bigint", "long", "Ordering customer"),
            ("order_ts", "TIMESTAMP", "timestamp", "timestamp", "Order placement time"),
            ("status", "STRING", "string", "string", "Order status"),
            ("amount", "LONG", "bigint", "long", "Order amount"),
            ("channel", "STRING", "string", "string", "Sales channel"),
        ],
    ),
    "refunds": (
        "Demo retail refunds",
        [
            ("refund_id", "LONG", "bigint", "long", "Refund identifier"),
            ("order_id", "LONG", "bigint", "long", "Refunded order"),
            ("refund_ts", "TIMESTAMP", "timestamp", "timestamp", "Refund time"),
            ("amount", "LONG", "bigint", "long", "Refund amount"),
            ("reason", "STRING", "string", "string", "Refund reason"),
        ],
    ),
}


def load_catalog(client: KnowledgeClient, data: dict[str, Path]) -> None:
    """Create the catalog, tables and domains; safe to run again."""
    _create_catalog(client)
    _create_schema(client)
    for name in TABLES:
        _create_table(client, name, data[name])
    for key in ("finance", "marketing"):
        try:
            client.create_domain(key, tag_key=key)
        except KnowledgeApiError as error:
            if not _is_already_exists(error):
                raise
            actual = client.get_domain(key).get("tag_key")
            if actual != key:
                raise RuntimeError(f"domain {key} exists on tag {actual!r}, not {key!r}") from error
    client.set_tag("schema", f"{CATALOG}.{SCHEMA}", "finance")
    client.set_tag("table", f"{CATALOG}.{SCHEMA}.customers", "marketing")


def ensure_source(client: KnowledgeClient, display_name: str) -> str:
    """Find or create an admin-managed source by its display name."""
    matches = [
        source["name"]
        for source in client.list_sources()
        if source.get("display_name") == display_name
    ]
    if len(matches) > 1:
        raise RuntimeError(f"multiple sources named {display_name!r}")
    return matches[0] if matches else client.create_source(display_name)["name"]


def _create_catalog(client: KnowledgeClient) -> None:
    try:
        client.create_catalog(CATALOG, comment=CATALOG_COMMENT)
    except KnowledgeApiError as error:
        if not _is_already_exists(error):
            raise


def _create_schema(client: KnowledgeClient) -> None:
    try:
        client.create_schema(CATALOG, SCHEMA, comment=SCHEMA_COMMENT)
    except KnowledgeApiError as error:
        if not _is_already_exists(error):
            raise


def _create_table(client: KnowledgeClient, name: str, location: Path) -> None:
    try:
        client.get_table(f"{CATALOG}.{SCHEMA}.{name}")
    except KnowledgeApiError as error:
        if error.status != 404:
            raise
        client.create_table(_table_body(name, location))


def _is_already_exists(error: KnowledgeApiError) -> bool:
    return error.status == 409 or "ALREADY_EXISTS" in str(error.error_code)


def _table_body(name: str, location: Path) -> dict:
    comment, columns = TABLES[name]
    return {
        "name": name,
        "catalog_name": CATALOG,
        "schema_name": SCHEMA,
        "table_type": "EXTERNAL",
        "data_source_format": "PARQUET",
        "storage_location": location.as_uri(),
        "comment": comment,
        "columns": [
            {
                "name": column_name,
                "type_name": type_name,
                "type_text": type_text,
                "type_json": json.dumps(
                    {"name": column_name, "type": json_type, "nullable": True, "metadata": {}}
                ),
                "position": position,
                "nullable": True,
                "comment": column_comment,
            }
            for position, (
                column_name,
                type_name,
                type_text,
                json_type,
                column_comment,
            ) in enumerate(columns)
        ],
    }
