"""The RDF import connector on a live server: the sample ontology into the showcase.

The sample ontology at ontology/acme-enterprise.ttl grounds to acme_enterprise tables
and imports into the showcase's customers domain through the Pages API, as
``run_demo.sh ontology`` does. These tests never touch ``acme``: the server also holds
the Acme demo, and the last test checks its catalog, snippets and tags are as they were.
They run under the ``ontology`` marker, which ``run_demo.sh test all`` includes.
"""

from __future__ import annotations

import socket

import generate_retail
import generate_showcase
import httpx
import load_catalog
import load_showcase
import pytest
import test_showcase
import uc_server as uc_server_module
from conftest import DEMO_DIR
from test_mcp_scope import _mcp_calls
from unitycatalog.knowledge.client import KnowledgeClient
from unitycatalog.knowledge.connectors.rdf import import_rdf

pytestmark = pytest.mark.ontology

ONTOLOGY = DEMO_DIR / "ontology" / "acme-enterprise.ttl"
PAGES = 16  # 5 classes, 5 properties, 5 relationships, 1 concept


def _free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


@pytest.fixture(scope="module")
def stack(tmp_path_factory):
    """A server with the Acme demo and the showcase, then the ontology imported
    and published, imported again, and dry-run a third time."""
    home = tmp_path_factory.mktemp("uc-server-ontology")
    port = _free_port()
    process = uc_server_module.start_server(home, port)
    try:
        uri = f"http://localhost:{port}"
        client = KnowledgeClient(uri)
        load_catalog.load_catalog(
            client, generate_retail.generate_retail(tmp_path_factory.mktemp("retail"))
        )
        acme_source = test_showcase._sync_acme(client, uri)
        acme_before = test_showcase._acme_snapshot(client, acme_source)
        generated = generate_showcase.generate_showcase(tmp_path_factory.mktemp("showcase"))
        load_showcase.load_showcase(client, generated["data"])
        first = import_rdf(ONTOLOGY, uri, domain="customers", publish=True, client=client)
        second = import_rdf(ONTOLOGY, uri, domain="customers", publish=True, client=client)
        dry = import_rdf(ONTOLOGY, uri, domain="customers", dry_run=True, client=client)
        # Re-import the domain's Turtle export by page type and name.
        exported = tmp_path_factory.mktemp("export") / "customers.ttl"
        response = httpx.get(
            f"{uri}/api/2.1/unity-catalog/knowledge/export",
            params={"format": "TURTLE", "filter": 'domain = "domains/customers"'},
            timeout=60,
        )
        response.raise_for_status()
        exported.write_text(response.text, encoding="utf-8")
        reexport_dry = import_rdf(exported, uri, dry_run=True, client=client)
        reexport = import_rdf(exported, uri, publish=True, client=client)
        yield {
            "uri": uri,
            "client": client,
            "first": first,
            "second": second,
            "dry": dry,
            "reexport_dry": reexport_dry,
            "reexport": reexport,
            "acme_before": acme_before,
            "acme_after": test_showcase._acme_snapshot(client, acme_source),
        }
    finally:
        uc_server_module._stop_process(process)


def _pages(client, domain: str, names: set[str]) -> dict[str, dict]:
    """The domain's pages by display name, each read in full."""
    return {
        page["display_name"]: client.get_page(page["name"])
        for page in client.list_pages()
        if page.get("domain") == domain and page.get("display_name") in names
    }


def test_the_first_import_creates_and_publishes_every_page(stack):
    first = stack["first"]
    assert first.failures == []
    assert first.counts == {"CREATED": PAGES, "UPDATED": 0, "UNCHANGED": 0, "DROPPED": 0}
    assert first.published == PAGES
    assert [problem.kind for problem in first.problems] == ["unsupported"]  # owl:Restriction
    pages = _pages(
        stack["client"],
        "domains/customers",
        {p.content["display_name"] for p in stack["first"].pages},
    )
    assert len(pages) == PAGES
    assert {page["state"] for page in pages.values()} == {"PUBLISHED"}


def test_the_second_import_is_all_unchanged_and_the_dry_run_keeps_everything(stack):
    second, dry = stack["second"], stack["dry"]
    assert second.failures == []
    assert second.counts == {"CREATED": 0, "UPDATED": 0, "UNCHANGED": PAGES, "DROPPED": 0}
    assert second.published == 0
    assert (dry.created, dry.updated, dry.dropped) == ([], [], [])
    assert len(dry.unchanged) == PAGES


def test_the_domain_export_reimported_by_name_is_all_unchanged(stack):
    """A domain export reimports by page type and display name with no changes."""
    dry, again = stack["reexport_dry"], stack["reexport"]
    assert again.problems == [], again.problems
    assert len(again.pages) >= PAGES
    imported_names = {f"page {p.content['display_name']}" for p in stack["first"].pages}
    assert len(imported_names) == PAGES
    assert imported_names <= set(again.unchanged)
    assert again.counts == {"CREATED": 0, "UPDATED": 0, "UNCHANGED": len(again.pages), "DROPPED": 0}
    assert (dry.created, dry.updated, dry.dropped) == ([], [], [])
    assert len(dry.unchanged) == len(again.pages)
    assert again.failures == []
    assert again.published == 0


def test_typed_pages_come_back_with_their_types_and_fields(stack):
    client = stack["client"]
    pages = _pages(
        client, "domains/customers", {p.content["display_name"] for p in stack["first"].pages}
    )
    types = {name: page["page_type"] for name, page in pages.items()}
    assert sorted(types.values()).count("CLASS") == 5
    assert sorted(types.values()).count("PROPERTY") == 5
    assert sorted(types.values()).count("RELATIONSHIP") == 5
    assert types["Churn"] == "DEFAULT"

    # References read as pages/{id}; page links carry the bare id.
    by_id = {
        key: name
        for name, page in pages.items()
        for key in (page["name"], page["name"].removeprefix("pages/"))
    }
    tier = pages["Account tier"]
    assert tier["datatype"] == "STRING"
    assert by_id[tier["applies_to"]] == "Customer"
    assert tier["data_mapping"]["asset_id"] == "acme_enterprise.sales.customers"
    assert tier["column"] == "segment"

    placed_by = pages["placed by"]
    assert by_id[placed_by["origin"]] == "Order"
    assert by_id[placed_by["destination"]] == "Customer"
    assert placed_by["cardinality"] == "MANY_TO_ONE"

    customer = pages["Customer"]
    mappings = {
        link["asset_id"] for link in client.list_page_asset_links(customer["name"], "DATA_MAPPING")
    }
    assert mappings == {"acme_enterprise.sales.customers"}
    retail = pages["Retail customer"]
    parents = {
        link["asset_id"] for link in client.list_page_asset_links(retail["name"], "CHILD_OF")
    }
    assert {by_id.get(parent, parent) for parent in parents} == {"Customer"}


def test_the_mcp_shows_each_page_type_and_its_typed_fields(stack):
    """A page read includes typed fields and search returns its summary."""
    pages = _pages(
        stack["client"],
        "domains/customers",
        {p.content["display_name"] for p in stack["first"].pages},
    )
    results = _mcp_calls(
        stack["uri"],
        None,
        [
            (
                "class",
                "ontology_get_asset_info",
                {"asset_type": "knowledge_page", "asset_id": pages["Customer"]["name"]},
            ),
            ("search", "ontology_search", {"search_query": "Customer", "max_results": 10}),
        ],
    )
    assert results["class"]["page_type"] == "CLASS"
    assert results["class"]["display_name"] == "Customer"
    assert results["class"]["description"]
    assert any(
        hit["id"] == pages["Customer"]["name"] and hit["page_type"] == "CLASS"
        for hit in results["search"]["results"]
    )


def test_mcp_get_and_search_agree_for_every_page_type(stack):
    """Each imported page is readable and discoverable by its own name."""
    pages = _pages(
        stack["client"],
        "domains/customers",
        {p.content["display_name"] for p in stack["first"].pages},
    )
    for name, page in pages.items():
        results = _mcp_calls(
            stack["uri"],
            None,
            [
                (
                    "get",
                    "ontology_get_asset_info",
                    {"asset_type": "knowledge_page", "asset_id": page["name"]},
                ),
                ("search", "ontology_search", {"search_query": name, "max_results": 10}),
            ],
        )
        assert results["get"]["page_type"] == page["page_type"]
        assert any(hit["id"] == page["name"] for hit in results["search"]["results"]), name


def test_the_acme_demo_is_untouched(stack):
    assert stack["acme_after"] == stack["acme_before"]
