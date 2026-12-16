"""Load the typed-page UI demo: one invented domain of classes, properties and relationships.

Run ``run_demo.sh showcase`` first. The loader reads the showcase tables and their columns,
then creates or reconciles pages in its own domain, ``ontology-demo``. Classes are grounded
to ``acme_enterprise`` tables, properties to their class's tables, and relationships link
classes to each other. Outside the domain, the loader only reads the showcase tables.
Showcase pages and the acme catalog are untouched.

The checks and writes run in this order: discover the tables and columns, refuse a page of
another type under a planned name, then write. A refusal therefore writes nothing. Running
the loader again finds its pages by display name and changes only fields that differ.

Typed fields use the REST shapes published with the typed-page API (api/all.yaml at
0f1cac72) and travel through KnowledgeClient's typed page methods.
"""

from __future__ import annotations

import uuid

import generate_showcase as showcase
import load_catalog
from unitycatalog.knowledge.client import KnowledgeClient
from unitycatalog.knowledge.errors import KnowledgeApiError

DOMAIN_ID = "ontology-demo"
DOMAIN = f"domains/{DOMAIN_ID}"
OWL = "http://www.w3.org/2002/07/owl#"
# The demo's own terms get an invented example namespace; the vocabulary's `uc:` terms are not
# minted here.
EXAMPLE = "https://unitycatalog.io/ns/examples/ontology-demo#"
AXIOMS = (
    f"@prefix owl: <{OWL}> .\n@prefix ex: <{EXAMPLE}> .\nex:placed_by owl:inverseOf ex:places .\n"
)

DEFAULT_PAGE = {
    "display_name": "Ontology demo guide",
    "body": "Classes, properties and relationships for the typed-page screens.",
}

# Each class names the showcase tables it is grounded to (DATA_MAPPING) and its parent class.
CLASSES = [
    {
        "key": "party",
        "display_name": "Party",
        "description": "A person or organisation that takes part in a sale.",
        "tables": [],
        "parent": None,
    },
    {
        "key": "customer",
        "display_name": "Customer",
        "description": "A buyer with an account.",
        "tables": ["sales.customers"],
        "parent": "party",
    },
    {
        "key": "order",
        "display_name": "Order",
        "description": "A purchase placed through a sales channel.",
        "tables": ["sales.orders"],
        "parent": None,
    },
]

# An asset of None leaves the property unmapped; a mapped property with no column is mapped to
# the whole asset.
PROPERTIES = [
    {
        "display_name": "Customer name",
        "class": "customer",
        "datatype": "STRING",
        "asset_type": "ASSET_TYPE_UC_TABLE",
        "asset": "sales.customers",
        "column": "customer_name",
        "description": "The full name the customer registered with.",
    },
    {
        "display_name": "Customer email",
        "class": "customer",
        "datatype": "STRING",
        "asset_type": "ASSET_TYPE_UC_TABLE",
        "asset": "sales.customers",
        "column": "email",
        "description": "The email address the customer can be reached at.",
    },
    {
        "display_name": "Loyalty tier",
        "class": "customer",
        "datatype": "STRING",
        "description": "The customer's standing in the loyalty programme.",
    },
    {
        "display_name": "Order total",
        "class": "order",
        "datatype": "DECIMAL",
        "asset_type": "ASSET_TYPE_UC_TABLE",
        "asset": "sales.orders",
        "description": "The amount charged for the order.",
    },
    {
        "display_name": "Order date",
        "class": "order",
        "datatype": "DATETIME",
        "asset_type": "ASSET_TYPE_UC_TABLE",
        "asset": "sales.orders",
        "column": "order_ts",
        "description": "When the order was placed.",
    },
    {
        "display_name": "Order margin",
        "class": "order",
        "datatype": "INT",
        "asset_type": "ASSET_TYPE_UC_TABLE",
        "asset": "sales.orders",
        "description": "The order's estimated margin, in whole units.",
    },
]

# ``parent`` names another relationship this one is a CHILD_RELATIONSHIP_OF.
RELATIONSHIPS = [
    {
        "display_name": "Placed by",
        "origin": "order",
        "destination": "customer",
        "cardinality": "MANY_TO_ONE",
        "axioms": AXIOMS,
        "parent": "Related party",
        "description": "The customer that placed the order.",
    },
    {
        "display_name": "Places",
        "origin": "customer",
        "destination": "order",
        "cardinality": "ONE_TO_MANY",
        "description": "The orders one customer has placed.",
    },
    {
        "display_name": "Related party",
        "origin": "order",
        "destination": "party",
        "cardinality": "MANY_TO_ONE",
        "description": "A party the order concerns, beyond the placing customer.",
    },
]


def load_typed_pages_ui(client: KnowledgeClient) -> dict[str, str]:
    """Create or reconcile the demo domain and its pages and links; return the page names by display name.

    Raises RuntimeError before any write when the showcase is not loaded, a column is missing,
    or a planned page name already holds a page of another type.
    """
    columns = _discover_columns(client)
    existing = {page["display_name"]: page for page in client.list_pages(f'domain = "{DOMAIN}"')}
    _refuse_other_types(existing)
    _ensure_domain(client)

    ids: dict[str, str] = {}
    for item in CLASSES:
        content = {"page_type": "CLASS", "description": item["description"]}
        ids[item["key"]] = _upsert_page(client, existing, item["display_name"], content)
    for item in CLASSES:
        page_id = ids[item["key"]]
        assets = {("ASSET_TYPE_UC_TABLE", _full_name(table)) for table in item["tables"]}
        _reconcile_links(client, page_id, "DATA_MAPPING", assets)
        parents = {("ASSET_TYPE_ACCOUNT_PAGE", ids[item["parent"]])} if item["parent"] else set()
        _reconcile_links(client, page_id, "CHILD_OF", parents)

    for item in PROPERTIES:
        content = {
            "page_type": "PROPERTY",
            "description": item["description"],
            "datatype": item["datatype"],
            "applies_to": f"pages/{ids[item['class']]}",
        }
        if item.get("asset") is not None:
            content["data_mapping"] = {
                "asset_type": item["asset_type"],
                "asset_id": _full_name(item["asset"]),
            }
        if item.get("column") is not None:
            content["column"] = item["column"]
        ids[item["display_name"]] = _upsert_page(client, existing, item["display_name"], content)

    for item in RELATIONSHIPS:
        content = {
            "page_type": "RELATIONSHIP",
            "description": item["description"],
            "origin": f"pages/{ids[item['origin']]}",
            "destination": f"pages/{ids[item['destination']]}",
            "cardinality": item["cardinality"],
        }
        if item.get("axioms") is not None:
            content["axioms"] = item["axioms"]
        ids[item["display_name"]] = _upsert_page(client, existing, item["display_name"], content)
    for item in RELATIONSHIPS:
        if item.get("parent") is not None:
            _reconcile_links(
                client,
                ids[item["display_name"]],
                "CHILD_RELATIONSHIP_OF",
                {("ASSET_TYPE_ACCOUNT_PAGE", ids[item["parent"]])},
            )

    ids[DEFAULT_PAGE["display_name"]] = _upsert_page(
        client,
        existing,
        DEFAULT_PAGE["display_name"],
        {"page_type": "DEFAULT", "body": DEFAULT_PAGE["body"]},
    )
    return {"domain": DOMAIN, **{name: f"pages/{page_id}" for name, page_id in ids.items()}}


def _full_name(table: str) -> str:
    return f"{showcase.CATALOG}.{table}"


def _discover_columns(client: KnowledgeClient) -> dict[str, set[str]]:
    """Read each table the demo maps, and check each mapped column exists; raise before any write."""
    tables = {table for item in CLASSES for table in item["tables"]}
    found: dict[str, set[str]] = {}
    for table in sorted(tables):
        full_name = _full_name(table)
        try:
            response = client.get_table(full_name)
        except KnowledgeApiError as error:
            if error.status != 404:
                raise
            raise RuntimeError(f"{full_name} is missing: run run_demo.sh showcase first") from error
        found[full_name] = {column["name"] for column in response["columns"]}
    for item in PROPERTIES:
        if item.get("column") is None:
            continue
        owner_tables = next(cls["tables"] for cls in CLASSES if cls["key"] == item["class"])
        if item["asset_type"] != "ASSET_TYPE_UC_TABLE" or item["asset"] not in owner_tables:
            raise RuntimeError(f"{item['asset']} is not a table of its class")
        if item["column"] not in found[_full_name(item["asset"])]:
            raise RuntimeError(f"{_full_name(item['asset'])} has no column {item['column']}")
    return found


def _refuse_other_types(existing: dict[str, dict]) -> None:
    """Raise when a planned page name already holds a page of another type."""
    planned = {item["display_name"]: "CLASS" for item in CLASSES}
    planned.update({item["display_name"]: "PROPERTY" for item in PROPERTIES})
    planned.update({item["display_name"]: "RELATIONSHIP" for item in RELATIONSHIPS})
    planned[DEFAULT_PAGE["display_name"]] = "DEFAULT"
    for name, wanted in planned.items():
        page = existing.get(name)
        if page is not None and page.get("page_type", "DEFAULT") != wanted:
            raise RuntimeError(
                f"{DOMAIN} already has {name!r} as {page.get('page_type', 'DEFAULT')}, not {wanted}"
            )


def _ensure_domain(client: KnowledgeClient) -> None:
    """Create the demo domain on its own tag key."""
    try:
        client.create_domain(DOMAIN_ID, tag_key=DOMAIN_ID)
    except KnowledgeApiError as error:
        if not load_catalog._is_already_exists(error):
            raise
        existing = client.get_domain(DOMAIN_ID)
        if existing.get("tag_key") != DOMAIN_ID:
            raise RuntimeError(
                f"domain {DOMAIN_ID} exists on tag {existing.get('tag_key')!r}, not {DOMAIN_ID!r}"
            ) from error


def _upsert_page(
    client: KnowledgeClient, existing: dict[str, dict], display_name: str, content: dict
) -> str:
    """Create the page in the demo domain, or update the fields that differ; return its page ID."""
    fields = {"display_name": display_name, "state": "PUBLISHED", **content}
    found = existing.get(display_name)
    if found is None:
        # One request_id per create, reused across the retry attempts of that one call.
        created = client.create_page(
            DOMAIN, display_name, state="PUBLISHED", request_id=str(uuid.uuid4()), **content
        )
        existing[display_name] = created
        return _last_segment(created["name"])
    changed = {
        key: value
        for key, value in fields.items()
        if key != "page_type" and found.get(key) != value
    }
    if changed:
        client.update_page(found["name"], changed)
    return _last_segment(found["name"])


def _reconcile_links(
    client: KnowledgeClient, page_id: str, category: str, desired: set[tuple[str, str]]
) -> None:
    """Make a page's links in one category match ``desired`` of (asset type, asset ID).

    A page-to-page link names the target by its bare page ID, and reads may return the
    ``pages/{id}`` form, so both sides are compared on the bare ID.
    """
    current = {}
    for link in client.list_page_asset_links(page_id, category):
        current[(link["asset_type"], link["asset_id"].removeprefix("pages/"))] = link
    for asset_type, asset_id in sorted(desired - set(current)):
        client.create_page_asset_link(page_id, category, asset_type, asset_id)
    for key, link in current.items():
        if key not in desired:
            # KnowledgeClient has no delete for asset links, so the DELETE route is called directly.
            client.request(
                "DELETE",
                f"/knowledge/pages/{page_id}/asset-link-categories/{category}/asset-links/"
                f"{_last_segment(link['name'])}",
            )


def _last_segment(name: str) -> str:
    return name.split("/")[-1]
