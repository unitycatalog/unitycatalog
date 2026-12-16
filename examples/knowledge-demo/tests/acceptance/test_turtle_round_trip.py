"""Round-trip Pages Turtle exports without using sources or writing into acme."""

from __future__ import annotations

import socket

import generate_retail
import generate_showcase
import httpx
import load_catalog
import load_showcase
import pytest
import uc_server as uc_server_module
from unitycatalog.knowledge.client import KnowledgeClient
from unitycatalog.knowledge.connectors.rdf import import_rdf

pytestmark = pytest.mark.ontology

DOMAIN = "revenue"


def _free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def _export(uri: str, path, domain: str | None = None):
    params = {"format": "TURTLE"}
    if domain is not None:
        params["filter"] = f'domain = "domains/{domain}"'
    response = httpx.get(f"{uri}/api/2.1/unity-catalog/knowledge/export", params=params, timeout=60)
    response.raise_for_status()
    assert response.text.endswith("[] a uc:ExportPage .\n")
    path.write_text(response.text, encoding="utf-8")
    return path


def _seed_pages(client: KnowledgeClient, manifest: list[dict]) -> None:
    """Seed the showcase's curated pages and links directly through Pages."""
    pages = {}
    for index, item in enumerate(manifest):
        page = client.create_page(
            f"domains/{item['domain']}",
            item["display_name"],
            body=item["body"],
            state="PUBLISHED" if index % 2 == 0 else "DRAFT",
        )
        pages[(item["domain"], item["display_name"])] = page["name"]
    for item in manifest:
        page = pages[(item["domain"], item["display_name"])]
        for table in item["tables"]:
            client.create_page_asset_link(page, "RELATED_ASSETS", "ASSET_TYPE_UC_TABLE", table)
        if item["related"]:
            target = pages[(item["domain"], item["related"])]
            client.create_page_asset_link(page, "RELATED_ASSETS", "ASSET_TYPE_ACCOUNT_PAGE", target)


def _acme_snapshot(client: KnowledgeClient) -> dict:
    """Read eval metadata, its domain pages, and every link to an eval table."""
    schemas = list(client.list_schemas("acme"))
    tables = sorted(
        f"acme.{schema['name']}.{table['name']}"
        for schema in schemas
        for table in client.list_tables("acme", schema["name"])
    )
    paths = (
        ["/catalogs/acme/tags"]
        + [f"/schemas/acme.{schema['name']}/tags" for schema in schemas]
        + [f"/tables/{table}/tags" for table in tables]
    )
    domain_names = {"domains/finance", "domains/marketing"}
    pages = list(client.list_pages())
    domain_pages = {
        p["name"]: client.get_page(p["name"]) for p in pages if p.get("domain") in domain_names
    }
    domain_links = {}
    acme_links = {}
    categories = (
        "SOURCE",
        "RELATED_ASSETS",
        "DATA_MAPPING",
        "CHILD_OF",
        "EQUIVALENT_TO",
        "REPLACES",
        "CHILD_RELATIONSHIP_OF",
        "EQUIVALENT_RELATIONSHIP",
    )
    for page in pages:
        for category in categories:
            links = list(client.list_page_asset_links(page["name"], category))
            key = (page["name"], category)
            if page["name"] in domain_pages and links:
                domain_links[key] = links
            eval_links = [
                link
                for link in links
                if link.get("asset_type") == "ASSET_TYPE_UC_TABLE"
                and link.get("asset_id", "").split(".", 1)[0].lower() == "acme"
            ]
            if eval_links:
                acme_links[key] = eval_links
    return {
        "catalog": next(c for c in client.list_catalogs() if c["name"] == "acme"),
        "schemas": schemas,
        "tables": {name: client.get_table(name) for name in tables},
        "tags": {path: client.request("GET", path) for path in paths},
        "domain_pages": domain_pages,
        "domain_links": domain_links,
        "acme_links": acme_links,
    }


def _assert_no_acme_groundings(report) -> None:
    for page in report.pages:
        links = list(page.content.get("asset_links", []))
        if page.content.get("data_mapping"):
            links.append(page.content["data_mapping"])
        for link in links:
            if link.get("asset_type") == "ASSET_TYPE_UC_TABLE":
                assert link["asset_id"].split(".", 1)[0].lower() != "acme"


@pytest.fixture(scope="module")
def round_trip(tmp_path_factory):
    home = tmp_path_factory.mktemp("uc-server-turtle-round-trip")
    port = _free_port()
    process = uc_server_module.start_server(home, port)
    other_process = None
    try:
        uri = f"http://localhost:{port}"
        client = KnowledgeClient(uri)
        load_catalog.load_catalog(
            client, generate_retail.generate_retail(tmp_path_factory.mktemp("retail"))
        )
        acme_before = _acme_snapshot(client)
        generated = generate_showcase.generate_showcase(tmp_path_factory.mktemp("showcase"))
        manifest = load_showcase.load_manifest(generated["pages"])
        load_showcase.load_showcase(client, generated["data"])
        _seed_pages(client, manifest)

        out = tmp_path_factory.mktemp("exports")
        whole = _export(uri, out / "all.ttl")
        one = _export(uri, out / f"{DOMAIN}.ttl", DOMAIN)
        same_server = import_rdf(one, uri, domain=DOMAIN, client=client)

        # The second server has the same showcase assets and domains, but no pages.
        other_home = tmp_path_factory.mktemp("uc-server-turtle-other")
        other_port = _free_port()
        other_process = uc_server_module.start_server(other_home, other_port)
        other_uri = f"http://localhost:{other_port}"
        other = KnowledgeClient(other_uri)
        load_showcase.load_showcase(other, generated["data"])
        catalogs_before = {c["name"] for c in other.list_catalogs()}
        dry_runs = {
            domain: import_rdf(whole, other_uri, domain=domain, dry_run=True, client=other)
            for domain in sorted(d["name"].removeprefix("domains/") for d in other.list_domains())
        }
        first = import_rdf(one, other_uri, domain=DOMAIN, client=other)
        second = import_rdf(one, other_uri, domain=DOMAIN, client=other)
        dry = import_rdf(one, other_uri, domain=DOMAIN, dry_run=True, client=other)
        yield {
            "same_server": same_server,
            "dry_runs": dry_runs,
            "first": first,
            "second": second,
            "dry": dry,
            "acme_before": acme_before,
            "acme_after": _acme_snapshot(client),
            "catalogs_before": catalogs_before,
            "catalogs_after": {c["name"] for c in other.list_catalogs()},
        }
    finally:
        if other_process is not None:
            uc_server_module._stop_process(other_process)
        uc_server_module._stop_process(process)


def test_a_same_server_export_reimports_all_pages_unchanged(round_trip):
    report = round_trip["same_server"]
    assert report.pages and report.failures == []
    assert report.created == report.updated == report.dropped == []
    assert len(report.unchanged) == len(report.pages)
    _assert_no_acme_groundings(report)


def test_the_whole_export_maps_by_domain_without_acme_groundings(round_trip):
    for domain, report in round_trip["dry_runs"].items():
        assert {p.kind for p in report.problems} <= {"wrong_domain", "refused_catalog"}, domain
        assert report.updated == report.unchanged == []
        assert report.pages
        _assert_no_acme_groundings(report)


def test_a_domain_export_imports_into_another_server_then_is_all_unchanged(round_trip):
    first, second, dry = round_trip["first"], round_trip["second"], round_trip["dry"]
    records = len(first.pages)
    assert records > 0 and first.problems == [] and first.failures == []
    assert first.counts == {"CREATED": records, "UPDATED": 0, "UNCHANGED": 0, "DROPPED": 0}
    assert second.failures == []
    assert second.counts == {"CREATED": 0, "UPDATED": 0, "UNCHANGED": records, "DROPPED": 0}
    assert (dry.created, dry.updated, dry.dropped) == ([], [], [])
    assert len(dry.unchanged) == records
    _assert_no_acme_groundings(first)
    _assert_no_acme_groundings(second)


def test_the_acme_demo_is_untouched(round_trip):
    assert round_trip["acme_after"] == round_trip["acme_before"]
    assert "acme" not in round_trip["catalogs_before"]
    assert round_trip["catalogs_after"] == round_trip["catalogs_before"]


def test_seed_pages_accepts_unlinked_standalone_manifest_entries():
    """The expanded manifest can contain pages with no tables or related page."""
    import json

    created = []
    links = []
    manifest = [
        {
            "domain": "operations",
            "display_name": f"Page {index}",
            "slug": f"page-{index}",
            "body": "Body",
            "tables": ["acme_enterprise.sales.orders"] if index == 0 else [],
            "related": "Page 1" if index == 0 else None,
        }
        for index in range(28)
    ]

    def handler(request):
        path = request.url.path
        if path.endswith("/metastore_summary"):
            return httpx.Response(200, json={"metastore_id": "meta"})
        if path.endswith("/knowledge/pages") and request.method == "POST":
            page = {**json.loads(request.content), "name": f"pages/{len(created) + 1}"}
            created.append(page)
            return httpx.Response(200, json=page)
        if "/asset-link-categories/" in path and request.method == "POST":
            link = json.loads(request.content)
            links.append(link)
            return httpx.Response(200, json=link)
        raise AssertionError(f"unexpected request {request.method} {path}")

    client = KnowledgeClient(transport=httpx.MockTransport(handler))
    _seed_pages(client, manifest)
    assert len(created) == len(manifest)
    assert len(links) == 2
    assert {link["asset_type"] for link in links} == {
        "ASSET_TYPE_UC_TABLE",
        "ASSET_TYPE_ACCOUNT_PAGE",
    }
    assert all(link["asset_scope_id"] == "meta" for link in links)
