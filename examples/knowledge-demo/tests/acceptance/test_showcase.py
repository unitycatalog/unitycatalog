"""The showcase on a live server of its own: its catalog, domains, wiki source,
curated pages and graph counts, loaded three times, with the Acme catalog, its
domains, its wiki source and snippets left as they were. The server holds the
Acme demo and its synced wiki too, so the untouched check compares real data.
"""

from __future__ import annotations

import socket
from pathlib import Path

import generate_retail
import generate_showcase
import load_catalog
import load_showcase
import pytest
import uc_server as uc_server_module
from conftest import BASE_URL as ACME_BASE_URL
from conftest import WIKI_DIR as ACME_WIKI
from unitycatalog.knowledge.client import KnowledgeClient
from unitycatalog.knowledge.connectors.framework import sync
from unitycatalog.knowledge.connectors.markdown_folder import MarkdownFolderConnector

pytestmark = pytest.mark.domains_pages_ui

ACME_DOMAINS = ("finance", "marketing")
ACME_SOURCE = "Acme wiki"
SCHEMAS = ("sales", "finance", "marketing", "operations", "people", "supply_chain")
WIKI_DOCS = 150
SNIPPETS = 150
PAGES = 28
PUBLISHED = 14
CURATED = 28


def _catalog_tables(client, catalog: str) -> set[str]:
    return {
        f"{schema}.{table['name']}"
        for schema in SCHEMAS
        for table in client.list_tables(catalog, schema)
    }


def _sync_acme(client, uri: str) -> str:
    """Sync the Acme wiki, as run_demo.sh sync does, and return its source name."""
    source = load_catalog.ensure_source(client, ACME_SOURCE)
    assert not sync(
        client, source, MarkdownFolderConnector(ACME_WIKI, base_url=ACME_BASE_URL)
    ).failures
    return source


def _acme_snapshot(client, acme_source: str) -> dict:
    """The Acme catalog's tables, its domains and their tags, and its wiki source and snippets."""
    tables = {
        f"{schema['name']}.{table['name']}"
        for schema in client.list_schemas("acme")
        for table in client.list_tables("acme", schema["name"])
    }
    tags = {
        key: sorted((a["securable_type"], a["full_name"]) for a in client.list_tag_assignments(key))
        for key in ACME_DOMAINS
    }
    domains = {key: client.get_domain(key) for key in ACME_DOMAINS}
    source = client.get_source(acme_source)
    snippets = sorted(s["name"] for s in client.list_snippets(f'source = "{acme_source}"'))
    return {
        "tables": tables,
        "tags": tags,
        "domains": domains,
        "source": (source.get("display_name"), source.get("description")),
        "snippets": snippets,
    }


def _page_state(client) -> dict:
    """Every showcase page with its state and its links, for comparing two loads."""
    state = {}
    for domain in generate_showcase.DOMAINS:
        for page in load_showcase._domain_pages(client, domain):
            pid = page["name"].split("/")[-1]
            links = sorted(
                (link["asset_type"], link["asset_id"])
                for category in ("SOURCE", "RELATED_ASSETS")
                for link in client.list_page_asset_links(pid, category)
            )
            state[pid] = (page["display_name"], page["state"], page["domain"], links)
    return state


def _add_stray_link(client, manifest: list[dict]) -> str:
    """Give the first curated page a RELATED link its spec does not want; return the table."""
    item = manifest[0]
    stray = "acme_enterprise.sales.promotions"
    assert stray not in item["tables"]
    page = load_showcase._pages_by_name(client, item["domain"])[item["display_name"]]
    client.create_page_asset_link(
        load_showcase._id(page), "RELATED_ASSETS", "ASSET_TYPE_UC_TABLE", stray
    )
    return stray


def _free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


@pytest.fixture(scope="module")
def showcase(tmp_path_factory):
    """Load the Acme demo and the showcase on a fresh server, the showcase three times."""
    home = tmp_path_factory.mktemp("uc-server-showcase")
    port = _free_port()
    process = uc_server_module.start_server(home, port)
    try:
        yield _load(f"http://localhost:{port}", tmp_path_factory)
    finally:
        uc_server_module._stop_process(process)


def _load(uri: str, tmp_path_factory) -> dict:
    client = KnowledgeClient(uri)
    load_catalog.load_catalog(
        client, generate_retail.generate_retail(tmp_path_factory.mktemp("retail"))
    )
    acme_source = _sync_acme(client, uri)
    acme_before = _acme_snapshot(client, acme_source)
    generated = generate_showcase.generate_showcase(tmp_path_factory.mktemp("showcase"))
    manifest = load_showcase.load_manifest(generated["pages"])
    load_showcase.load_showcase(client, generated["data"])
    source = load_showcase.ensure_showcase_source(client)
    first = load_showcase.sync_showcase(client, source, generated["wiki"], uri)
    glossary_path = Path(__file__).resolve().parents[2] / "data" / "showcase_glossary.csv"
    glossary_first = load_showcase.sync_glossary(client, glossary_path)
    first_curated = load_showcase.load_curated_pages(client, manifest)
    first_published = load_showcase.publish_half(client, generated["wiki"], manifest)
    before_second = _page_state(client)
    stray = _add_stray_link(client, manifest)
    load_showcase.load_showcase(client, generated["data"])
    again = load_showcase.ensure_showcase_source(client)
    second = load_showcase.sync_showcase(client, again, generated["wiki"], uri)
    glossary_second = load_showcase.sync_glossary(client, glossary_path)
    second_curated = load_showcase.load_curated_pages(client, manifest)
    second_published = load_showcase.publish_half(client, generated["wiki"], manifest)
    third_curated = load_showcase.load_curated_pages(client, manifest)
    third_published = load_showcase.publish_half(client, generated["wiki"], manifest)
    return {
        "client": client,
        "source": source,
        "same_source": again == source,
        "manifest": manifest,
        "stray": stray,
        "first": first,
        "second": second,
        "glossary": (glossary_first, glossary_second),
        "curated": (first_curated, second_curated, third_curated),
        "published": (first_published, second_published, third_published),
        "before_second": before_second,
        "after_second": _page_state(client),
        "data": generated["data"],
        "acme_before": acme_before,
        "acme_after": _acme_snapshot(client, acme_source),
    }


def test_the_catalog_holds_thirty_tables_in_six_schemas(showcase):
    tables = _catalog_tables(showcase["client"], generate_showcase.CATALOG)
    assert len(tables) == 30
    assert tables == set(showcase["data"])


def test_the_five_domains_exist_on_their_own_tags(showcase):
    client = showcase["client"]
    for domain in generate_showcase.DOMAINS:
        assert client.get_domain(domain)["tag_key"] == domain


def test_the_first_load_creates_every_document_and_publishes_half(showcase):
    assert {k: v for k, v in showcase["first"].counts.items() if v} == {"CREATED": WIKI_DOCS}
    assert not showcase["first"].failures
    assert showcase["curated"][0] == {
        "created": CURATED,
        "updated": 0,
        "links_added": _expected_links(showcase),
        "links_removed": 0,
    }
    assert showcase["published"][0] == PUBLISHED


def test_glossary_uses_its_own_source_and_syncs_twice(showcase):
    first, second = showcase["glossary"]
    assert first.source == second.source != showcase["source"]
    assert {k: v for k, v in first.counts.items() if v} == {"CREATED": 2}
    assert {k: v for k, v in second.counts.items() if v} == {"UNCHANGED": 2}
    assert not first.failures and not second.failures


def _expected_links(showcase) -> int:
    """Table links plus page links that the manifest asks for."""
    manifest = showcase["manifest"]
    return sum(len(item["tables"]) for item in manifest) + sum(
        1 for item in manifest if item["related"]
    )


def test_the_pages_sit_in_their_domains_with_their_links(showcase):
    client = showcase["client"]
    per_domain = {
        domain: len(load_showcase._domain_pages(client, domain))
        for domain in generate_showcase.DOMAINS
    }
    assert per_domain == {
        "revenue": 4,
        "customers": 4,
        "operations": 12,
        "people": 4,
        "supply-chain": 4,
    }
    assert sum(per_domain.values()) == PAGES
    links = [link for _, _, _, links in showcase["before_second"].values() for link in links]
    assert sum(1 for asset_type, _ in links if asset_type == "ASSET_TYPE_UC_TABLE") == sum(
        len(item["tables"]) for item in showcase["manifest"]
    )


def test_each_domain_graph_is_in_range_by_rest_counts(showcase):
    client = showcase["client"]
    assert len(list(client.list_snippets(f'source = "{showcase["source"]}"'))) == SNIPPETS
    for domain in generate_showcase.DOMAINS:
        counts = load_showcase.graph_counts(client, domain)
        assert 40 <= counts["nodes"] <= 70, (domain, counts)
        assert counts["edges"] >= 100, (domain, counts)


def test_a_second_load_removes_only_the_stray_link(showcase):
    client = showcase["client"]
    assert showcase["same_source"]
    assert {k: v for k, v in showcase["second"].counts.items() if v} == {"UNCHANGED": WIKI_DOCS}
    assert not showcase["second"].failures
    assert showcase["curated"][1] == {
        "created": 0,
        "updated": 0,
        "links_added": 0,
        "links_removed": 1,
    }
    assert showcase["published"][1] == 0
    assert showcase["after_second"] == showcase["before_second"]
    assert ("ASSET_TYPE_UC_TABLE", showcase["stray"]) not in [
        link
        for link in showcase["after_second"][
            next(
                pid
                for pid, state in showcase["after_second"].items()
                if state[0] == showcase["manifest"][0]["display_name"]
            )
        ][3]
    ]
    assert len(list(client.list_snippets(f'source = "{showcase["source"]}"'))) == SNIPPETS


def test_a_third_load_changes_nothing(showcase):
    assert showcase["curated"][2] == {
        "created": 0,
        "updated": 0,
        "links_added": 0,
        "links_removed": 0,
    }
    assert showcase["published"][2] == 0
    published = sum(1 for state in showcase["after_second"].values() if state[1] == "PUBLISHED")
    assert published == PUBLISHED


def test_the_acme_catalog_domains_and_wiki_are_untouched(showcase):
    assert showcase["acme_after"] == showcase["acme_before"]
    assert showcase["acme_after"]["snippets"]
