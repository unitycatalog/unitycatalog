"""The domains, pages and UI-bridge acceptance suite on a live
server. Assertions filter by the test's own source, as in the knowledge-loop
suite, and
expected sets come from the wiki front matter, never from hard-coded counts.
Tests that create domains and tags clean them up in isolation.
"""

from __future__ import annotations

import uuid

import pytest
from bridge import BridgeError, rpc
from conftest import BASE_URL, _start_bridge
from uc_server import _stop_process
from unitycatalog.knowledge.connectors.framework import sync
from unitycatalog.knowledge.connectors.markdown_folder import (
    MarkdownFolderConnector,
    read_documents,
)
from unitycatalog.knowledge.errors import KnowledgeApiError


def _wiki_ids(wiki_copy, table: str | None = None) -> set[str]:
    """The wiki docs naming ``table``, or naming any table when it is None."""
    return {
        doc.external_id
        for doc in read_documents(wiki_copy, [])
        if table is None or table in doc.front_matter.get("tables", [])
    }


def _create_page(client, *, domain: str, display_name: str, body: str | None = None) -> dict:
    return client.create_page(domain, display_name, body=body)


def _delete_page(client, page_name: str) -> None:
    try:
        client.delete_page(page_name)
    except KnowledgeApiError as error:
        if error.status != 404:
            raise


@pytest.mark.domains_pages_ui
def test_domains_and_membership(demo_catalog, uc_server, wiki_copy, fresh_source):
    """load_catalog's free-form tags put the whole sales schema in finance and
    its customers table in marketing; a snippet's domains are those of its
    linked assets, and the domain filter is flat."""
    client = uc_server.client
    domains = {domain["domain_id"] for domain in client.list_domains()}
    assert {"finance", "marketing"} <= domains
    assert "general" not in domains

    assignments = list(client.list_tag_assignments("finance"))
    assert [
        (assignment["securable_type"].lower(), assignment["full_name"])
        for assignment in assignments
    ] == [("schema", "acme.sales")]

    source = fresh_source()
    assert not sync(client, source, MarkdownFolderConnector(wiki_copy, base_url=BASE_URL)).failures
    snippets = list(client.list_snippets(filter=f'source = "{source}"'))
    assert {snippet["external_id"] for snippet in snippets} == _wiki_ids(wiki_copy)
    customers = _wiki_ids(wiki_copy, "acme.sales.customers")
    for snippet in snippets:
        # A snippet's domains are sorted by domain ID.
        expected = [] if snippet["external_id"] == "handbook/travel-policy" else ["domains/finance"]
        if snippet["external_id"] in customers:
            expected.append("domains/marketing")
        assert snippet["domains"] == expected, snippet["external_id"]
    marketing = client.list_snippets(filter=f'domain = "domains/marketing" AND source = "{source}"')
    assert {snippet["external_id"] for snippet in marketing} == customers


@pytest.mark.domains_pages_ui
def test_third_domain_membership(request, demo_catalog, uc_server, wiki_copy, fresh_source):
    """A third free-form tag puts the refunds snippets in a second domain too;
    domains are flat, so the revenue filter holds exactly those snippets."""
    client = uc_server.client

    def cleanup():
        # Delete the domain and the tag, even if one deletion fails.
        first = None
        for delete in (
            lambda: client.delete_domain("revenue"),
            lambda: client.request("DELETE", "/tables/acme.sales.refunds/tags/revenue"),
        ):
            try:
                delete()
            except KnowledgeApiError as error:
                if error.status != 404 and first is None:
                    first = error
        if first is not None:
            raise first

    request.addfinalizer(cleanup)

    client.create_domain("revenue", tag_key="revenue")
    client.set_tag("table", "acme.sales.refunds", "revenue")

    # A source without a domain: membership comes from the assets' tags alone.
    source = fresh_source()
    assert not sync(client, source, MarkdownFolderConnector(wiki_copy, base_url=BASE_URL)).failures
    refunds = _wiki_ids(wiki_copy, "acme.sales.refunds")
    customers = _wiki_ids(wiki_copy, "acme.sales.customers")
    for snippet in client.list_snippets(filter=f'source = "{source}"'):
        expected = [] if snippet["external_id"] == "handbook/travel-policy" else ["domains/finance"]
        if snippet["external_id"] in customers:
            expected.append("domains/marketing")
        if snippet["external_id"] in refunds:
            expected.append("domains/revenue")
        assert snippet["domains"] == expected, snippet["external_id"]
    revenue = client.list_snippets(filter=f'domain = "domains/revenue" AND source = "{source}"')
    assert {snippet["external_id"] for snippet in revenue} == refunds


@pytest.mark.domains_pages_ui
def test_curated_page_lifecycle(request, demo_catalog, uc_server, wiki_copy, fresh_source):
    """A page built from a snippet can be published and listed by state."""
    client = uc_server.client
    source = fresh_source()
    assert not sync(client, source, MarkdownFolderConnector(wiki_copy, base_url=BASE_URL)).failures
    snippet = next(
        found
        for found in client.list_snippets(filter=f'source = "{source}"')
        if found["external_id"] == "metrics/net-revenue"
    )
    wiki_url = next(
        link["asset_id"] for link in snippet["asset_links"] if link["category"] == "SOURCE"
    )
    display_name = f"Net revenue notes {uuid.uuid4().hex[:8]}"
    created_pages: list[str] = []
    request.addfinalizer(lambda: [_delete_page(client, name) for name in created_pages])

    page = _create_page(
        client, domain="domains/finance", display_name=display_name, body=snippet["body"]
    )
    created_pages.append(page["name"])
    assert page["state"] == "DRAFT"
    # The client fills asset_scope_id from GET /metastore_summary.
    client.create_page_asset_link(
        page["name"], "RELATED_ASSETS", "ASSET_TYPE_UC_TABLE", "acme.sales.orders"
    )
    client.create_page_asset_link(page["name"], "SOURCE", "ASSET_TYPE_EXTERNAL_URL", wiki_url)

    # The page can be listed in each state and retains its links.
    draft = list(client.list_pages(filter='domain = "domains/finance" AND state = "DRAFT"'))
    assert page["name"] in {item["name"] for item in draft}
    client.update_page(page["name"], {"state": "PUBLISHED"})
    published = list(client.list_pages(filter='domain = "domains/finance" AND state = "PUBLISHED"'))
    assert page["name"] in {item["name"] for item in published}
    assert {
        link["asset_id"]
        for category in ("SOURCE", "RELATED_ASSETS")
        for link in client.list_page_asset_links(page["name"], category)
    } == {"acme.sales.orders", wiki_url}

    # Published names are unique per domain, but drafts may share one: a second
    # draft under the same name is created, and publishing it gives 409.
    second = _create_page(client, domain="domains/finance", display_name=display_name)
    created_pages.append(second["name"])
    assert second["state"] == "DRAFT"
    with pytest.raises(KnowledgeApiError) as error:
        client.update_page(second["name"], {"state": "PUBLISHED"})
    assert error.value.status == 409

    client.update_page(page["name"], {"state": "DRAFT"})
    published = list(client.list_pages(filter='domain = "domains/finance" AND state = "PUBLISHED"'))
    assert page["name"] not in {item["name"] for item in published}


@pytest.mark.domains_pages_ui
def test_domain_delete_requires_force(request, demo_catalog, uc_server):
    """A domain holding a page refuses a plain delete and force-deletes it,
    page included."""
    client = uc_server.client
    suffix = uuid.uuid4().hex[:8]
    tag_key = f"p2scratch{suffix}"
    domain_id = f"p2-{suffix}"

    def cleanup():
        try:
            client.delete_domain(domain_id, force=True)
        except KnowledgeApiError as error:
            if error.status != 404:
                raise

    request.addfinalizer(cleanup)

    client.create_domain(domain_id, tag_key=tag_key)

    page = _create_page(
        client, domain=f"domains/{domain_id}", display_name=f"Scratch page {suffix}"
    )
    with pytest.raises(KnowledgeApiError) as error:
        client.delete_domain(domain_id)
    assert error.value.status == 400
    client.delete_domain(domain_id, force=True)
    with pytest.raises(KnowledgeApiError) as error:
        client.get_page(page["name"])
    assert error.value.status == 404


@pytest.mark.domains_pages_ui
def test_bridge_against_live_server(demo_catalog, uc_server, bridge, wiki_copy, fresh_source):
    """The bridge's typed services against the live server: domains, snippets,
    sources and a page round-trip."""
    client = uc_server.client
    source = fresh_source()
    report = sync(client, source, MarkdownFolderConnector(wiki_copy, base_url=BASE_URL))
    assert not report.failures

    domains = rpc(bridge, "DomainService", "ListDomains", {})["domains"]
    assert {"finance", "marketing"} <= {domain["domainId"] for domain in domains}

    finance = rpc(bridge, "DomainService", "ListDomainAssets", {"domainId": "finance"})["assets"]
    marketing = rpc(bridge, "DomainService", "ListDomainAssets", {"domainId": "marketing"})[
        "assets"
    ]
    assert {(asset["securableType"].lower(), asset["fullName"]) for asset in finance} == {
        ("schema", "acme.sales")
    }
    assert {(asset["securableType"].lower(), asset["fullName"]) for asset in marketing} == {
        ("table", "acme.sales.customers")
    }

    # ListSnippets with table returns the same names as REST.
    rest = {
        snippet["name"]
        for snippet in client.list_snippets(
            filter=f'table = "acme.sales.orders" AND source = "{source}"'
        )
    }
    assert rest
    listed = rpc(
        bridge,
        "SnippetService",
        "ListSnippets",
        {"filter": {"table": "acme.sales.orders", "source": source}},
    )["snippets"]
    assert {snippet["name"] for snippet in listed} == rest

    # GetSnippet maps the SOURCE URL and the tables.
    net_revenue = next(
        snippet
        for snippet in client.list_snippets(filter=f'source = "{source}"')
        if snippet["external_id"] == "metrics/net-revenue"
    )
    # The bridge may reorder the links, so compare them as multisets.
    rest_links = sorted(
        (link["category"], link["asset_type"], link["asset_id"])
        for link in net_revenue["asset_links"]
    )
    snippet_id = net_revenue["name"].removeprefix("snippets/")
    snippet = rpc(bridge, "SnippetService", "GetSnippet", {"snippetId": snippet_id})["snippet"]
    bridge_links = sorted(
        (link["category"], link["assetType"], link["assetId"]) for link in snippet["assetLinks"]
    )
    assert bridge_links == rest_links

    # A page round-trips through the pages API. The delete in the finally block
    # must not mask a failed assertion, so it only records its own failure.
    created = rpc(
        bridge,
        "PageService",
        "CreatePage",
        {
            "domain": "domains/finance",
            "displayName": f"Bridge page {uuid.uuid4().hex[:8]}",
            "requestId": str(uuid.uuid4()),
        },
    )
    page = created.get("page", {})
    page_id = page.get("name", "").removeprefix("pages/")
    published = fetched = delete_error = None
    try:
        published = rpc(
            bridge,
            "PageService",
            "UpdatePage",
            {"pageId": page_id, "state": "PAGE_STATE_PUBLISHED"},
        )
        fetched = rpc(bridge, "PageService", "GetPage", {"pageId": page_id})
    finally:
        if page_id:
            try:
                rpc(bridge, "PageService", "DeletePage", {"pageId": page_id})
            except BridgeError as error:
                delete_error = error
    assert page.get("state") == "PAGE_STATE_DRAFT" and page.get("displayName"), created
    assert published["page"]["state"] == "PAGE_STATE_PUBLISHED"
    assert fetched["page"]["state"] == "PAGE_STATE_PUBLISHED"
    assert delete_error is None, delete_error

    # Sources show the latest run's counts; proto3 JSON leaves zero counts out.
    sources = rpc(bridge, "KnowledgeService", "ListKnowledgeSources", {})["sources"]
    latest_run = next(entry for entry in sources if entry["name"] == source)["latestRun"]
    assert latest_run["state"] == "FINISHED"
    assert report.run["state"] == "FINISHED"
    for bridge_field, run_field in (
        ("createdCount", "created_count"),
        ("replacedCount", "replaced_count"),
        ("unchangedCount", "unchanged_count"),
        ("failedCount", "failed_count"),
        ("droppedCount", "dropped_count"),
    ):
        assert latest_run.get(bridge_field, 0) == (report.run.get(run_field) or 0), bridge_field


@pytest.mark.authorization
def test_bridge_admin_views_require_admin(uc_server_auth, tmp_path):
    """The bridge forwards identity for both snippet and source admin views."""
    process, bridge = _start_bridge(uc_server_auth.uri, tmp_path)
    try:
        admin = uc_server_auth.admin_token
        analyst = uc_server_auth.analyst_token
        source = uc_server_auth.source
        filter_ = {"source": source, "table": "acme.sales.orders"}
        listed = rpc(bridge, "SnippetService", "ListSnippets", {"filter": filter_}, token=admin)[
            "snippets"
        ]
        assert listed
        snippet_id = listed[0]["name"].removeprefix("snippets/")
        got = rpc(bridge, "SnippetService", "GetSnippet", {"snippetId": snippet_id}, token=admin)[
            "snippet"
        ]
        assert got["name"] == listed[0]["name"]
        sources = rpc(bridge, "KnowledgeService", "ListKnowledgeSources", {}, token=admin)[
            "sources"
        ]
        assert source in {item["name"] for item in sources}
        source_id = source.removeprefix("sources/")
        assert (
            rpc(
                bridge,
                "KnowledgeService",
                "GetKnowledgeSource",
                {"sourceId": source_id},
                token=admin,
            )["source"]["name"]
            == source
        )
        for service, method, body in (
            ("SnippetService", "ListSnippets", {"filter": filter_}),
            ("SnippetService", "GetSnippet", {"snippetId": snippet_id}),
            ("KnowledgeService", "ListKnowledgeSources", {}),
            ("KnowledgeService", "GetKnowledgeSource", {"sourceId": source_id}),
        ):
            with pytest.raises(BridgeError) as error:
                rpc(bridge, service, method, body, token=analyst)
            assert error.value.status == 403
            assert error.value.code == "permission_denied"
    finally:
        _stop_process(process)
