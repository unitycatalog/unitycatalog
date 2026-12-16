"""The demo's catalog setup calls the admin source and free-form tag APIs."""

import json

import httpx
import load_catalog
import pytest
from unitycatalog.knowledge.client import KnowledgeClient

pytestmark = pytest.mark.domains_pages_ui


def test_source_lookup_and_create_use_only_current_source_fields():
    calls = []

    def route(request):
        calls.append(request)
        if request.method == "GET":
            return httpx.Response(
                200, json={"sources": [{"name": "sources/existing", "display_name": "Wiki"}]}
            )
        assert json.loads(request.content) == {"display_name": "Glossary"}
        return httpx.Response(200, json={"name": "sources/new"})

    client = KnowledgeClient("http://uc.test", transport=httpx.MockTransport(route))
    assert load_catalog.ensure_source(client, "Wiki") == "sources/existing"
    assert load_catalog.ensure_source(client, "Glossary") == "sources/new"
    assert all("filter" not in request.url.params for request in calls)


def test_catalog_domain_setup_binds_free_form_tags(monkeypatch):
    calls = []
    monkeypatch.setattr(load_catalog, "_create_catalog", lambda client: None)
    monkeypatch.setattr(load_catalog, "_create_schema", lambda client: None)
    monkeypatch.setattr(load_catalog, "_create_table", lambda client, name, path: None)

    def route(request):
        calls.append(request)
        return httpx.Response(200, json={})

    client = KnowledgeClient("http://uc.test", transport=httpx.MockTransport(route))
    load_catalog.load_catalog(client, {name: None for name in load_catalog.TABLES})
    assert [(r.method, r.url.path.rsplit("/", 1)[-1]) for r in calls] == [
        ("POST", "domains"),
        ("POST", "domains"),
        ("PUT", "finance"),
        ("PUT", "marketing"),
    ]
    assert [json.loads(r.content)["tag_key"] for r in calls[:2]] == ["finance", "marketing"]
    assert "acme.sales" in calls[2].url.path
    assert "acme.sales.customers" in calls[3].url.path


def test_showcase_has_standalone_pages_and_minimal_snippets(tmp_path):
    import generate_showcase
    from unitycatalog.knowledge.connectors.markdown_folder import MarkdownFolderConnector

    root = generate_showcase.generate_wiki(tmp_path)
    snippets = MarkdownFolderConnector(root).items()
    assert len(snippets) == 150
    assert all(item.display_name and item.body for item in snippets)
    assert any("```sql" in item.body for item in snippets)
    manifest = generate_showcase.curated_manifest()
    assert len(manifest) == 28
    assert sum(not item["tables"] for item in manifest) == 8


def test_showcase_curated_pages_use_current_page_link_type():
    import load_showcase
    from test_typed_pages_ui_demo import FakeKnowledge

    fake = FakeKnowledge()
    client = KnowledgeClient("http://uc.test", transport=fake.transport())
    manifest = [
        {
            "domain": "operations",
            "display_name": "First",
            "body": "one",
            "tables": [],
            "related": "Second",
        },
        {
            "domain": "operations",
            "display_name": "Second",
            "body": "two",
            "tables": [],
            "related": None,
        },
    ]
    counts = load_showcase.load_curated_pages(client, manifest)
    assert counts == {"created": 2, "updated": 0, "links_added": 1, "links_removed": 0}
    links = fake.links[(fake.page_id("First"), "RELATED_ASSETS")]
    assert links[0]["asset_type"] == "ASSET_TYPE_ACCOUNT_PAGE"
    assert links[0]["asset_id"] == fake.page_id("Second")
    assert load_showcase.load_curated_pages(client, manifest) == {
        "created": 0,
        "updated": 0,
        "links_added": 0,
        "links_removed": 0,
    }


def test_showcase_glossary_sync_has_its_own_source_and_is_idempotent():
    from pathlib import Path

    import load_showcase
    from unitycatalog.knowledge.testing import FakeKnowledgeServer

    path = Path(__file__).resolve().parents[1] / "data" / "showcase_glossary.csv"
    fake = FakeKnowledgeServer()
    client = fake.client()
    first = load_showcase.sync_glossary(client, path)
    second = load_showcase.sync_glossary(client, path)
    assert first.source == second.source
    assert {k: v for k, v in first.counts.items() if v} == {"CREATED": 2}
    assert {k: v for k, v in second.counts.items() if v} == {"UNCHANGED": 2}
    assert not first.failures and not second.failures
    snippets = fake.source_snippets(first.source)
    assert len(snippets) == 2
    for record in snippets.values():
        assert all(
            link["asset_id"].startswith("acme_enterprise.")
            for link in record["snippet"]["asset_links"]
        )


def test_showcase_wiki_sync_creates_and_reuses_its_source(tmp_path):
    import generate_showcase
    import load_showcase
    from unitycatalog.knowledge.testing import FakeKnowledgeServer

    fake = FakeKnowledgeServer()
    client = fake.client()
    source = load_showcase.ensure_showcase_source(client)
    root = generate_showcase.generate_wiki(tmp_path)
    first = load_showcase.sync_showcase(client, source, root, "http://uc.test")
    second = load_showcase.sync_showcase(client, source, root, "http://uc.test")
    assert source == load_showcase.ensure_showcase_source(client)
    assert {k: v for k, v in first.counts.items() if v} == {"CREATED": 150}
    assert {k: v for k, v in second.counts.items() if v} == {"UNCHANGED": 150}
    assert not first.failures and not second.failures


def test_showcase_tags_and_domains_use_free_form_keys(monkeypatch):
    import generate_showcase
    import load_showcase

    calls = []

    def route(request):
        calls.append(request)
        if request.method == "GET" and "/tables/" in request.url.path:
            return httpx.Response(200, json={})
        return httpx.Response(200, json={})

    client = KnowledgeClient("http://uc.test", transport=httpx.MockTransport(route))
    data = {
        generate_showcase.SHORT[short]: None
        for short in {s for values in generate_showcase.DOMAINS.values() for s in values}
    }
    load_showcase.load_showcase(client, data)
    domains = [request for request in calls if request.url.path.endswith("/domains")]
    assert {json.loads(request.content)["tag_key"] for request in domains} == set(
        generate_showcase.DOMAINS
    )
    assert not any("tag-policies" in request.url.path for request in calls)
    tags = [request for request in calls if request.method == "PUT"]
    assert len(tags) == sum(len(values) for values in generate_showcase.DOMAINS.values())


def test_showcase_publishes_half_and_reconciles_again():
    import load_showcase
    from test_typed_pages_ui_demo import FakeKnowledge

    fake = FakeKnowledge()
    client = KnowledgeClient("http://uc.test", transport=fake.transport())
    manifest = [
        {
            "domain": "operations",
            "display_name": f"Page {i}",
            "body": str(i),
            "tables": [],
            "related": None,
        }
        for i in range(4)
    ]
    load_showcase.load_curated_pages(client, manifest)
    assert load_showcase.publish_half(client, None, manifest) == 2
    assert load_showcase.publish_half(client, None, manifest) == 0
    assert [fake.page(f"Page {i}")["state"] for i in range(4)] == [
        "PUBLISHED",
        "DRAFT",
        "PUBLISHED",
        "DRAFT",
    ]


def test_catalog_refuses_existing_domain_bound_to_other_tag(monkeypatch):
    import pytest

    monkeypatch.setattr(load_catalog, "_create_catalog", lambda client: None)
    monkeypatch.setattr(load_catalog, "_create_schema", lambda client: None)
    monkeypatch.setattr(load_catalog, "_create_table", lambda client, name, path: None)

    def route(request):
        if request.method == "POST" and request.url.path.endswith("/domains"):
            return httpx.Response(409, json={"error_code": "ALREADY_EXISTS", "message": "exists"})
        if request.method == "GET" and request.url.path.endswith("/domains/finance"):
            return httpx.Response(200, json={"tag_key": "other"})
        raise AssertionError(f"unexpected {request.method} {request.url}")

    client = KnowledgeClient("http://uc.test", transport=httpx.MockTransport(route))
    with pytest.raises(RuntimeError, match="finance.*other"):
        load_catalog.load_catalog(client, {name: None for name in load_catalog.TABLES})


def test_showcase_reconciles_page_body_and_stray_links():
    import load_showcase
    from test_typed_pages_ui_demo import FakeKnowledge

    fake = FakeKnowledge()
    client = KnowledgeClient("http://uc.test", transport=fake.transport())
    item = {
        "domain": "operations",
        "display_name": "Page",
        "body": "original",
        "tables": ["acme_enterprise.sales.orders"],
        "related": None,
    }
    load_showcase.load_curated_pages(client, [item])
    page_id = fake.page_id("Page")
    client.create_page_asset_link(
        page_id, "RELATED_ASSETS", "ASSET_TYPE_UC_TABLE", "acme_enterprise.sales.customers"
    )
    item["body"] = "updated"
    result = load_showcase.load_curated_pages(client, [item])
    assert result == {"created": 0, "updated": 1, "links_added": 0, "links_removed": 1}
    assert fake.page("Page")["body"] == "updated"
    assert [link["asset_id"] for link in fake.links[(page_id, "RELATED_ASSETS")]] == [
        "acme_enterprise.sales.orders"
    ]


def test_showcase_graph_counts_use_direct_tag_assignments():
    import load_showcase

    seen = []

    def route(request):
        seen.append(request)
        if request.url.path.endswith("/tags"):
            assert "include_inherited" not in request.url.params
            return httpx.Response(
                200,
                json={
                    "assignments": [
                        {"securable_type": "table", "full_name": "acme_enterprise.sales.orders"}
                    ]
                },
            )
        if request.url.path.endswith("/knowledge/snippets"):
            return httpx.Response(200, json={"snippets": []})
        if request.url.path.endswith("/knowledge/pages"):
            return httpx.Response(200, json={"pages": []})
        raise AssertionError(f"unexpected {request.url}")

    client = KnowledgeClient("http://uc.test", transport=httpx.MockTransport(route))
    assert load_showcase.graph_counts(client, "operations") == {
        "nodes": 2,
        "edges": 1,
        "tables": 1,
        "snippets": 0,
        "pages": 0,
    }
    assert len(seen) == 3


def test_glossary_refuses_skipped_rows_before_creating_source(tmp_path):
    import load_showcase
    from unitycatalog.knowledge.testing import FakeKnowledgeServer

    path = tmp_path / "invalid.csv"
    path.write_text("term,definition\nvalid,definition\nmissing,\n", encoding="utf-8")
    fake = FakeKnowledgeServer()
    with pytest.raises(ValueError, match="skipped.*missing"):
        load_showcase.sync_glossary(fake.client(), path)
    assert not fake.sources


def test_acme_wiki_preserves_titles_prose_links_and_structured_content():
    from pathlib import Path

    from unitycatalog.knowledge.connectors.markdown_folder import (
        MarkdownFolderConnector,
        read_documents,
    )

    root = Path(__file__).resolve().parents[1] / "wiki"
    base_url = "https://wiki.acme.example"
    skipped = []
    docs = read_documents(root, skipped)
    connector = MarkdownFolderConnector(root, base_url=base_url)
    items = {item.external_id: item for item in connector.items()}
    assert not skipped and not connector.skipped
    assert len(docs) == len(items) == 15
    for doc in docs:
        item = items[doc.external_id]
        front = doc.front_matter
        assert item.display_name == front["headline"]
        assert item.synonyms == front.get("synonyms")
        assert item.body.startswith(doc.body)
        assert item.asset_links == [
            {
                "category": "SOURCE",
                "asset_type": "ASSET_TYPE_EXTERNAL_URL",
                "asset_id": f"{base_url}/{doc.external_id}",
            },
            *[
                {
                    "category": "RELATED_ASSETS",
                    "asset_type": "ASSET_TYPE_UC_TABLE",
                    "asset_id": table,
                }
                for table in front.get("tables", [])
            ],
        ]
        sql = front.get("sql")
        join = front.get("join")
        if sql:
            assert f"```sql\n{sql['expression'].strip()}\n```" in item.body
            if sql.get("alias"):
                assert f"`{sql['alias']}`:" in item.body
        if join:
            conditions = [
                f"{join['left']}.{key['left']} = {join['right']}.{key['right']}"
                for key in join["keys"]
            ]
            assert (
                f"```sql\n{join['left']} JOIN {join['right']} ON {' AND '.join(conditions)}\n```"
                in item.body
            )
            assert join["cardinality"] in item.body
        if not sql and not join:
            assert item.body == doc.body
