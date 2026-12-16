"""Checks for the sample ontology: it parses, its groundings name real
acme_enterprise tables and columns, and it maps to the expected typed pages
through the real client over a mock transport."""

from __future__ import annotations

from pathlib import Path

import generate_showcase as showcase
import httpx
import pytest
from unitycatalog.knowledge.client import KnowledgeClient
from unitycatalog.knowledge.connectors.rdf import import_rdf, load_graph

DEMO_DIR = Path(__file__).resolve().parents[1]
ONTOLOGY = DEMO_DIR / "ontology" / "acme-enterprise.ttl"
BASE_PATH = "/api/2.1/unity-catalog"
UC = "https://unitycatalog.io/ns/knowledge#"

pytestmark = pytest.mark.ontology

COLUMNS_OF = {
    f"{showcase.CATALOG}.{name}": {column[0] for column in columns}
    for name, _, _, columns in showcase.TABLE_SPECS
}


def _tables_of(graph) -> dict[object, str]:
    """Each node's grounded table: its uc:fullName or its three-part label."""
    tables: dict[object, str] = {}
    for subject, obj in graph.subject_objects(None):
        name = str(obj)
        if name in COLUMNS_OF:
            tables[subject] = name
    return tables


def handler(request: httpx.Request) -> httpx.Response:
    path = request.url.path
    if path == f"{BASE_PATH}/domains/customers":
        return httpx.Response(200, json={"name": "customers", "tag_key": "customers"})
    if path == f"{BASE_PATH}/domains":
        return httpx.Response(200, json={"domains": [{"name": "domains/customers"}]})
    if path == f"{BASE_PATH}/knowledge/pages":
        return httpx.Response(200, json={"pages": []})
    if path.startswith(f"{BASE_PATH}/tables/"):
        full_name = path.removeprefix(f"{BASE_PATH}/tables/")
        if full_name in COLUMNS_OF:
            return httpx.Response(
                200,
                json={
                    "table_id": full_name.replace(".", "-"),
                    "full_name": full_name,
                    "columns": [{"name": name} for name in sorted(COLUMNS_OF[full_name])],
                },
            )
        return httpx.Response(404, json={"error_code": "NOT_FOUND", "message": full_name})
    if path == f"{BASE_PATH}/catalogs":
        return httpx.Response(200, json={"catalogs": [{"name": showcase.CATALOG}]})
    if path == f"{BASE_PATH}/schemas":
        return httpx.Response(200, json={"schemas": [{"name": request.url.params["schema_name"]}]})
    if path == f"{BASE_PATH}/tables":
        schema = request.url.params["schema_name"]
        tables = [
            {
                "table_id": f"{showcase.CATALOG}.{name}".replace(".", "-"),
                "full_name": f"{showcase.CATALOG}.{name}",
                "columns": [
                    {"name": column} for column in sorted(COLUMNS_OF[f"{showcase.CATALOG}.{name}"])
                ],
            }
            for name in showcase.TABLE_SPECS
            if name.startswith(f"{schema}.")
        ]
        return httpx.Response(200, json={"tables": tables})
    return httpx.Response(404, json={"error_code": "NOT_FOUND", "message": path})


@pytest.fixture
def client() -> KnowledgeClient:
    return KnowledgeClient(transport=httpx.MockTransport(handler))


def test_ontology_parses():
    graph = load_graph(ONTOLOGY)
    assert len(graph) > 50


def test_groundings_name_real_tables():
    """Every table the ontology names is an acme_enterprise showcase table."""
    graph = load_graph(ONTOLOGY)
    tables = _tables_of(graph)
    assert len(tables) >= 4
    assert set(tables.values()) <= set(COLUMNS_OF)


def test_every_mapped_column_exists():
    # Imported here, not at module level, so a venv without the rdf extra can't
    # break collection of the other demo tests.
    import rdflib

    graph = load_graph(ONTOLOGY)
    tables = _tables_of(graph)
    checked = 0
    column_pred = rdflib.URIRef(f"{UC}mapsToColumn")
    for prop in set(graph.subjects(column_pred, None)):
        table_nodes = [
            obj
            for predicate in ("mapsTo", "tableSemanticAssignment")
            for obj in graph.objects(prop, rdflib.URIRef(f"{UC}{predicate}"))
        ]
        assert table_nodes, f"{prop} maps a column with no table grounding"
        for column in graph.objects(prop, column_pred):
            for node in table_nodes:
                assert str(column) in COLUMNS_OF[tables[node]]
        checked += 1
    assert checked >= 4


def test_dry_run_maps_the_expected_typed_pages(client):
    report = import_rdf(ONTOLOGY, client=client, dry_run=True, domain="customers")
    # The one deliberate drop: the owl:Restriction on ex:Customer.
    assert [(problem.kind, "owl:Restriction" in problem.detail) for problem in report.problems] == [
        ("unsupported", True)
    ]
    types: dict[str, int] = {}
    for page in report.pages:
        page_type = page.content.get("page_type", "DEFAULT")
        types[page_type] = types.get(page_type, 0) + 1
    assert types == {"CLASS": 5, "PROPERTY": 5, "RELATIONSHIP": 5, "DEFAULT": 1}
    for page in report.pages:
        content = page.content
        if content.get("page_type") == "PROPERTY":
            assert content["column"] in COLUMNS_OF[content["data_mapping"]["asset_id"]]
        if content.get("page_type") == "RELATIONSHIP":
            assert content["origin"] and content["destination"]
    assert sorted(report.created) == sorted(
        f"page {page.content['display_name']}" for page in report.pages
    )
    assert report.dropped == []


def test_data_mappings_resolve_to_the_showcase_tables(client):
    report = import_rdf(ONTOLOGY, client=client, dry_run=True, domain="customers")
    mapped = {
        link["asset_id"]
        for page in report.pages
        for link in page.content.get("asset_links", [])
        if link["category"] == "DATA_MAPPING"
    }
    assert mapped == {
        f"{showcase.CATALOG}.sales.customers",
        f"{showcase.CATALOG}.sales.orders",
        f"{showcase.CATALOG}.supply_chain.products",
        f"{showcase.CATALOG}.supply_chain.suppliers",
    }
