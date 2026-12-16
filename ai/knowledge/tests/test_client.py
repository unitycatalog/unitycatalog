"""Tests for KnowledgeClient, using httpx.MockTransport only (no live server)."""

import json
import uuid

import httpx
import pytest

from unitycatalog.knowledge.client import KnowledgeClient
from unitycatalog.knowledge.errors import KnowledgeApiError


def make_client(handler, **kwargs):
    requests = []
    transport = httpx.MockTransport(handler_with_recorder(handler, requests))
    client = KnowledgeClient(transport=transport, **kwargs)
    return client, requests


def handler_with_recorder(handler, requests):
    def wrapped(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return handler(request)

    return wrapped


def json_response(body: dict, status: int = 200) -> httpx.Response:
    return httpx.Response(status, json=body)


def test_error_body_maps_to_knowledge_api_error():
    def handler(request):
        return json_response({"error_code": "NOT_FOUND", "message": "x"}, status=404)

    client, _ = make_client(handler)
    with pytest.raises(KnowledgeApiError) as excinfo:
        client.get_snippet("snippets/s1")
    assert excinfo.value.status == 404
    assert excinfo.value.error_code == "NOT_FOUND"
    assert excinfo.value.message == "x"


def test_bearer_token_sent_only_when_given():
    def handler(request):
        return json_response({})

    client, requests = make_client(handler, token="tok")
    client.get_source("abc")
    assert requests[0].headers["Authorization"] == "Bearer tok"

    anon, anon_requests = make_client(handler)
    anon.get_source("abc")
    assert "Authorization" not in anon_requests[0].headers


def test_list_snippets_follows_page_tokens():
    page = {"n": 0}

    def handler(request):
        page["n"] += 1
        if page["n"] == 1:
            assert "page_token" not in request.url.params
            return json_response(
                {
                    "snippets": [{"name": "snippets/a"}, {"name": "snippets/b"}],
                    "next_page_token": "t2",
                }
            )
        return json_response({"snippets": [{"name": "snippets/c"}], "next_page_token": None})

    client, requests = make_client(handler)
    snippets = list(client.list_snippets())
    assert snippets == [{"name": "snippets/a"}, {"name": "snippets/b"}, {"name": "snippets/c"}]
    assert len(requests) == 2
    assert requests[1].url.params["page_token"] == "t2"
    assert requests[1].url.params["page_size"] == "100"


def test_list_snippets_filter_is_sent():
    def handler(request):
        assert request.url.path == "/api/2.1/unity-catalog/knowledge/snippets"
        assert request.url.params["filter"] == 'source = "sources/finance-wiki"'
        assert request.url.params["page_size"] == "100"
        return json_response({"snippets": [], "next_page_token": None})

    client, _ = make_client(handler)
    assert list(client.list_snippets(filter='source = "sources/finance-wiki"')) == []


@pytest.mark.parametrize(
    "call,path",
    [
        ("list", "/api/2.1/unity-catalog/knowledge/snippets"),
        ("get", "/api/2.1/unity-catalog/knowledge/snippets/s1"),
        ("export", "/api/2.1/unity-catalog/knowledge/export"),
    ],
)
def test_admin_reads_denied_for_non_admin(call, path):
    def handler(request):
        return json_response(
            {"error_code": "PERMISSION_DENIED", "message": "metastore admin only"}, status=403
        )

    client, requests = make_client(handler)
    with pytest.raises(KnowledgeApiError) as excinfo:
        if call == "list":
            list(client.list_snippets())
        elif call == "get":
            client.get_snippet("snippets/s1")
        else:
            client.export_turtle()
    assert excinfo.value.status == 403
    assert excinfo.value.error_code == "PERMISSION_DENIED"
    assert len(requests) == 1
    assert requests[0].url.path == path


def test_source_name_or_id_both_accepted():
    def handler(request):
        return json_response({"name": "sources/abc"})

    client, requests = make_client(handler)
    by_name = client.get_source("sources/abc")
    by_id = client.get_source("abc")
    assert by_name == by_id == {"name": "sources/abc"}
    assert [r.url.path for r in requests] == [
        "/api/2.1/unity-catalog/knowledge/sources/abc",
        "/api/2.1/unity-catalog/knowledge/sources/abc",
    ]


def test_list_sources_follows_page_tokens():
    page = {"n": 0}

    def handler(request):
        page["n"] += 1
        if page["n"] == 1:
            assert "filter" not in request.url.params
            return json_response({"sources": [{"name": "sources/s1"}], "next_page_token": "p2"})
        assert request.url.params["page_token"] == "p2"
        return json_response({"sources": [], "next_page_token": None})

    client, _ = make_client(handler)
    sources = list(client.list_sources())
    assert sources == [{"name": "sources/s1"}]


def test_update_source_sends_mask_from_field_keys():
    def handler(request):
        assert request.method == "PATCH"
        assert request.url.path == "/api/2.1/unity-catalog/knowledge/sources/abc"
        assert request.url.params["update_mask"] == "display_name,description"
        assert json.loads(request.read()) == {"display_name": "Wiki", "description": "terms"}
        return json_response({"name": "sources/abc", "display_name": "Wiki"})

    client, _ = make_client(handler)
    source = client.update_source("sources/abc", {"display_name": "Wiki", "description": "terms"})
    assert source["display_name"] == "Wiki"


def test_merge_returns_results_in_request_order():
    def handler(request):
        body = request.read()
        assert b'"run_id"' in body
        return json_response(
            {
                "results": [
                    {"external_id": "a", "outcome": "CREATED"},
                    {"external_id": "b", "outcome": "UNCHANGED"},
                ]
            }
        )

    client, requests = make_client(handler)
    results = client.merge(
        "sources/abc",
        "7",
        [
            {"external_id": "a", "snippet": {"display_name": "A"}},
            {"external_id": "b", "snippet": {"display_name": "B"}},
        ],
    )
    assert [r["outcome"] for r in results] == ["CREATED", "UNCHANGED"]
    assert requests[0].url.path == "/api/2.1/unity-catalog/knowledge/sources/abc/merge"


def test_merge_sends_snippet_items_unchanged():
    items = [
        {
            "external_id": "net-revenue",
            "snippet": {
                "display_name": "Net revenue",
                "body": "Revenue minus returns.",
                "synonyms": ["net sales"],
                "asset_links": [
                    {
                        "category": "RELATED_ASSETS",
                        "asset_type": "ASSET_TYPE_UC_TABLE",
                        "asset_id": "cedar.sales.orders",
                    },
                    {
                        "category": "SOURCE",
                        "asset_type": "ASSET_TYPE_EXTERNAL_URL",
                        "asset_id": "https://wiki.example/net-revenue",
                    },
                ],
            },
        },
        {
            "external_id": "gross-revenue",
            "source_update_time": "2026-12-01T12:00:00Z",
            "snippet": {"display_name": "Gross revenue"},
        },
    ]
    results = [
        {"external_id": "net-revenue", "outcome": "CREATED", "name": "snippets/s1"},
        {"external_id": "gross-revenue", "outcome": "UNCHANGED", "name": "snippets/s2"},
    ]
    client, requests = make_client(lambda request: json_response({"results": results}))
    assert client.merge("sources/s1", "7", items) == results
    assert len(requests) == 1
    request = requests[0]
    assert request.method == "POST"
    assert request.url.path == "/api/2.1/unity-catalog/knowledge/sources/s1/merge"
    assert request.url.query == b""
    assert json.loads(request.read()) == {"run_id": "7", "items": items}


@pytest.mark.parametrize(
    "item",
    [
        {"external_id": "a", "page": {"display_name": "Account"}},
        {"snippet": {"display_name": "No key"}},
        {"external_id": "a"},
    ],
    ids=["page_item", "missing_external_id", "missing_snippet"],
)
def test_merge_maps_an_invalid_argument_rejection_to_knowledge_api_error(item):
    def handler(request):
        assert json.loads(request.read()) == {"run_id": "7", "items": [item]}
        return json_response(
            {"error_code": "INVALID_ARGUMENT", "message": "items are snippets only"}, status=400
        )

    client, requests = make_client(handler)
    with pytest.raises(KnowledgeApiError) as excinfo:
        client.merge("sources/s1", "7", [item])
    assert excinfo.value.status == 400
    assert excinfo.value.error_code == "INVALID_ARGUMENT"
    assert excinfo.value.message == "items are snippets only"
    assert len(requests) == 1


@pytest.mark.parametrize("force", [False, True])
def test_finish_run_returns_the_run(force):
    answer = {
        "run_id": "7",
        "state": "FINISHED",
        "created_count": 1,
        "replaced_count": 0,
        "unchanged_count": 0,
        "failed_count": 0,
        "dropped_count": 2,
    }
    client, requests = make_client(lambda request: json_response(answer))
    assert client.finish_run("sources/s1", "7", force=force) == answer
    assert len(requests) == 1
    request = requests[0]
    assert request.method == "POST"
    assert request.url.path == "/api/2.1/unity-catalog/knowledge/sources/s1/runs/7/finish"
    assert request.url.query == (b"force=true" if force else b"force=false")
    assert request.read() == b""


def test_finish_run_sends_force():
    def handler(request):
        assert request.url.params["force"] == "true"
        return json_response({"run_id": "7", "state": "FINISHED"})

    client, requests = make_client(handler)
    run = client.finish_run("sources/abc", "7", force=True)
    assert run["state"] == "FINISHED"
    assert requests[0].url.path == "/api/2.1/unity-catalog/knowledge/sources/abc/runs/7/finish"


def test_503_is_retried():
    calls = {"n": 0}

    def handler(request):
        calls["n"] += 1
        if calls["n"] == 1:
            return json_response(
                {"error_code": "UNAVAILABLE", "message": "lock timeout"}, status=503
            )
        return json_response({"results": [{"external_id": "a", "outcome": "CREATED"}]})

    client, requests = make_client(handler, sleep=lambda s: None)
    results = client.merge(
        "sources/abc", "7", [{"external_id": "a", "snippet": {"display_name": "A"}}]
    )
    assert results[0]["outcome"] == "CREATED"
    assert len(requests) == 2


def test_503_raises_after_max_retries():
    def handler(request):
        return json_response({"error_code": "UNAVAILABLE", "message": "lock timeout"}, status=503)

    sleeps = []
    client, requests = make_client(handler, max_retries=3, sleep=sleeps.append)
    with pytest.raises(KnowledgeApiError) as excinfo:
        client.get_source("abc")
    assert excinfo.value.status == 503
    assert len(requests) == 3
    assert sleeps == [0.5, 1.0]


def test_transport_error_retries_then_raises():
    def handler(request):
        raise httpx.ConnectError("boom", request=request)

    sleeps = []
    client, requests = make_client(handler, max_retries=3, sleep=sleeps.append)
    with pytest.raises(httpx.ConnectError):
        client.get_source("abc")
    assert len(requests) == 3
    assert sleeps == [0.5, 1.0]


def test_temporary_table_credentials_post_the_operation_and_keep_no_body():
    def handler(request):
        return json_response({"url": "file:///warehouse/refunds", "aws_temp_credentials": {}})

    client, requests = make_client(handler)
    assert client.generate_temporary_table_credentials("t1", "READ") is None
    assert requests[0].method == "POST"
    assert requests[0].url.path == "/api/2.1/unity-catalog/temporary-table-credentials"
    assert json.loads(requests[0].read()) == {"table_id": "t1", "operation": "READ"}


@pytest.mark.parametrize(
    "answer",
    [
        httpx.Response(201, json={"url": "file:///x"}),
        httpx.Response(302, json={"url": "file:///x"}),
        httpx.Response(204),
    ],
    ids=["201", "302", "204"],
)
def test_temporary_table_credentials_accept_only_status_200(answer):
    client, _ = make_client(lambda request: answer)
    with pytest.raises(KnowledgeApiError) as excinfo:
        client.generate_temporary_table_credentials("t1", "READ")
    assert excinfo.value.status == answer.status_code
    assert excinfo.value.error_code == "UNEXPECTED_STATUS"


def test_temporary_table_credentials_raise_on_denial():
    def handler(request):
        return json_response({"error_code": "PERMISSION_DENIED", "message": "no"}, status=403)

    client, _ = make_client(handler)
    with pytest.raises(KnowledgeApiError) as excinfo:
        client.generate_temporary_table_credentials("t1", "READ")
    assert excinfo.value.status == 403


def test_max_retries_below_one_is_rejected_at_construction():
    with pytest.raises(ValueError):
        KnowledgeClient(max_retries=0)
    with pytest.raises(ValueError):
        KnowledgeClient(max_retries=-1)


def test_max_retries_one_sends_exactly_once():
    def handler(request):
        return json_response({"error_code": "UNAVAILABLE", "message": "lock timeout"}, status=503)

    sleeps = []
    client, requests = make_client(handler, max_retries=1, sleep=sleeps.append)
    with pytest.raises(KnowledgeApiError) as excinfo:
        client.get_source("abc")
    assert excinfo.value.status == 503
    assert len(requests) == 1
    assert sleeps == []


def test_max_retries_one_transport_error_sends_exactly_once():
    def handler(request):
        raise httpx.ConnectError("boom", request=request)

    sleeps = []
    client, requests = make_client(handler, max_retries=1, sleep=sleeps.append)
    with pytest.raises(httpx.ConnectError):
        client.get_source("abc")
    assert len(requests) == 1
    assert sleeps == []


def test_core_uc_endpoints():
    def handler(request):
        path = request.url.path
        if path == "/api/2.1/unity-catalog/tables/main.s.orders":
            return json_response({"name": "orders", "table_id": "t1"})
        if path == "/api/2.1/unity-catalog/schemas":
            return json_response({"schemas": [{"name": "s"}], "next_page_token": None})
        if path == "/api/2.1/unity-catalog/tables":
            assert request.url.params["catalog_name"] == "main"
            assert request.url.params["schema_name"] == "s"
            return json_response({"tables": [{"name": "orders"}], "next_page_token": None})
        return json_response({})

    client, requests = make_client(handler)
    assert client.get_table("main.s.orders")["table_id"] == "t1"
    assert [s["name"] for s in client.list_schemas("main")] == ["s"]
    assert [t["name"] for t in client.list_tables("main", "s")] == ["orders"]
    schema_requests = [r for r in requests if r.url.path.endswith("/schemas")]
    assert all(r.url.params["catalog_name"] == "main" for r in schema_requests)
    assert all(r.url.params["max_results"] == "100" for r in schema_requests)


def test_create_catalog_schema_table():
    def handler(request):
        import json

        path = request.url.path
        body = json.loads(request.read())
        if path == "/api/2.1/unity-catalog/catalogs":
            assert body == {"name": "kp", "comment": "knowledge"}
            return json_response({"name": "kp"})
        if path == "/api/2.1/unity-catalog/schemas":
            assert body == {"name": "s", "catalog_name": "kp"}
            return json_response({"name": "s", "catalog_name": "kp"})
        if path == "/api/2.1/unity-catalog/tables":
            assert body == {"name": "t", "catalog_name": "kp", "schema_name": "s"}
            return json_response({"name": "t"})
        return json_response({})

    client, requests = make_client(handler)
    assert client.create_catalog("kp", comment="knowledge")["name"] == "kp"
    assert client.create_schema("kp", "s")["catalog_name"] == "kp"
    assert (
        client.create_table({"name": "t", "catalog_name": "kp", "schema_name": "s"})["name"] == "t"
    )


def test_create_source_sends_fields():
    def handler(request):
        import json

        body = json.loads(request.read())
        assert body == {
            "display_name": "Finance wiki",
            "description": "metrics",
        }
        return json_response({"name": "sources/abc", "display_name": "Finance wiki"})

    client, requests = make_client(handler)
    source = client.create_source("Finance wiki", description="metrics")
    assert source["name"] == "sources/abc"
    assert requests[0].url.path == "/api/2.1/unity-catalog/knowledge/sources"


def test_create_source_sends_only_the_given_fields():
    seen = []

    def handler(request):
        import json

        body = json.loads(request.read())
        seen.append(body)
        return json_response({"name": "sources/abc", "display_name": "Finance wiki"})

    client, _ = make_client(handler)
    assert client.create_source("Finance wiki")["name"] == "sources/abc"
    assert seen == [
        {"display_name": "Finance wiki"},
    ]


def test_create_source_reuses_a_given_request_id():
    seen = []

    def handler(request):
        seen.append(request.url.params["request_id"])
        return json_response({"name": "sources/abc"})

    client, _ = make_client(handler)
    client.create_source("Finance wiki", request_id="stable-id")
    client.create_source("Finance wiki")
    assert seen[0] == "stable-id"
    uuid.UUID(seen[1])  # a fresh UUID when omitted


def test_create_source_retries_with_same_request_id():
    calls = {"n": 0}
    seen: list[str] = []

    def handler(request):
        calls["n"] += 1
        seen.append(request.url.params["request_id"])
        if calls["n"] == 1:
            raise httpx.ConnectError("boom", request=request)
        return json_response({"name": "sources/abc"})

    client, requests = make_client(handler, sleep=lambda s: None)
    source = client.create_source("Finance wiki")
    assert source["name"] == "sources/abc"
    assert len(seen) == 2
    assert seen[0] == seen[1]
    uuid.UUID(seen[0])  # a valid UUID
    assert all(r.url.params["request_id"] == seen[0] for r in requests)


def test_start_run_has_no_body():
    def handler(request):
        assert request.url.path == "/api/2.1/unity-catalog/knowledge/sources/abc/runs"
        return json_response({"run_id": "1", "state": "RUNNING"})

    client, _ = make_client(handler)
    run = client.start_run("abc")
    assert run["run_id"] == "1"


def test_delete_source():
    def handler(request):
        assert request.method == "DELETE"
        assert request.url.path == "/api/2.1/unity-catalog/knowledge/sources/abc"
        return json_response({})

    client, _ = make_client(handler)
    assert client.delete_source("abc") is None


def test_plain_text_success_body_ignored_for_delete_only():
    # The server's DELETE handlers answer 200 with a plain body, not JSON;
    # any other non-JSON 200 stays an error rather than an empty result.
    def handler(request):
        return httpx.Response(200, text="200 OK")

    client, _ = make_client(handler)
    assert client.request("DELETE", "/knowledge/sources/abc") == {}
    with pytest.raises(ValueError):
        client.get_source("abc")


def test_domain_methods_and_pagination():
    import json

    def handler(request):
        if request.method == "GET" and request.url.path.endswith("/domains"):
            if "page_token" not in request.url.params:
                assert request.url.params["page_size"] == "100"
                return json_response(
                    {"domains": [{"domain_id": "finance"}], "next_page_token": "next"}
                )
            assert request.url.params["page_token"] == "next"
            return json_response({"domains": [{"domain_id": "marketing"}]})
        if request.method == "POST":
            assert request.url.params["domain_id"] == "finance"
            assert json.loads(request.read()) == {
                "tag_key": "finance",
                "draft": True,
                "description": "money",
            }
            return json_response({"domain_id": "finance"})
        if request.method == "DELETE":
            assert request.url.params["force"] == "true"
            return json_response({})
        return json_response({"domain_id": "finance"})

    client, requests = make_client(handler)
    assert [d["domain_id"] for d in client.list_domains()] == ["finance", "marketing"]
    assert (
        client.create_domain("finance", tag_key="finance", draft=True, description="money")[
            "domain_id"
        ]
        == "finance"
    )
    assert client.get_domain("finance")["domain_id"] == "finance"
    assert client.delete_domain("finance", force=True) is None
    assert [r.method for r in requests] == ["GET", "GET", "POST", "GET", "DELETE"]


def test_tag_assignment_requests():
    import json

    def handler(request):
        if request.method == "PUT":
            assert request.url.raw_path.endswith(b"/schemas/acme.sales/tags/a%2Fb")
            assert json.loads(request.read()) == {"tag_value": "yes"}
            return json_response({"tag_key": "a/b"})
        assert request.url.params["tag_key"] == "a/b"
        assert request.url.params["max_results"] == "100"
        assert "include_inherited" not in request.url.params
        if "page_token" not in request.url.params:
            return json_response(
                {"assignments": [{"full_name": "acme.sales"}], "next_page_token": "p2"}
            )
        assert request.url.params["page_token"] == "p2"
        return json_response({"assignments": [{"full_name": "acme.sales.customers"}]})

    client, _ = make_client(handler)
    assert client.set_tag("ScHeMa", "acme.sales", "a/b", "yes")["tag_key"] == "a/b"
    assert [a["full_name"] for a in client.list_tag_assignments("a/b")] == [
        "acme.sales",
        "acme.sales.customers",
    ]


def test_create_domain_without_id_gets_a_server_uuid_and_sends_optional_fields():
    def handler(request):
        import json

        assert "domain_id" not in request.url.params
        assert json.loads(request.read()) == {
            "tag_key": "finance",
            "draft": False,
            "description": "money",
            "subtitle": "Money",
            "icon": {"name": "coins", "color": "#c0a060"},
        }
        return json_response({"name": "domains/uuid-1"})

    client, _ = make_client(handler)
    assert client.create_domain(
        tag_key="finance",
        description="money",
        subtitle="Money",
        icon={"name": "coins", "color": "#c0a060"},
    ) == {"name": "domains/uuid-1"}


def test_update_domain_sends_mask_from_field_keys():
    def handler(request):
        assert request.method == "PATCH"
        assert request.url.path == "/api/2.1/unity-catalog/domains/finance"
        assert request.url.params["update_mask"] == "description,draft"
        assert json.loads(request.read()) == {"description": "money", "draft": True}
        return json_response({"domain_id": "finance", "draft": True})

    client, _ = make_client(handler)
    domain = client.update_domain("finance", {"description": "money", "draft": True})
    assert domain["draft"] is True


@pytest.mark.parametrize(
    "fields",
    [
        {"tag_key": "other"},
        {"technical_owner_ids": [1]},
        {"business_owner_ids": [2]},
        {"subtitle": "s", "technical_owner_ids": [1]},
    ],
)
def test_update_domain_refuses_owner_id_masks(fields):
    client, requests = make_client(lambda request: json_response({}))
    with pytest.raises(ValueError):
        client.update_domain("finance", fields)
    assert not requests


@pytest.mark.parametrize(
    "securable,path",
    [
        ("catalog", "catalogs"),
        ("schema", "schemas"),
        ("table", "tables"),
        ("function", "functions"),
    ],
)
def test_set_tag_supported_securables_and_key_only(securable, path):
    import json

    def handler(request):
        assert request.url.path.endswith(f"/{path}/x/tags/key")
        assert json.loads(request.read()) == {}
        return json_response({"tag_key": "key"})

    client, _ = make_client(handler)
    assert client.set_tag(securable.upper(), "x", "key")["tag_key"] == "key"


@pytest.mark.parametrize("securable", ["volume", "", None, 42])
def test_set_tag_rejects_unknown_securable(securable):
    client, requests = make_client(lambda request: json_response({}))
    with pytest.raises(ValueError):
        client.set_tag(securable, "x", "key")
    assert not requests


PAGES_PATH = "/api/2.1/unity-catalog/knowledge/pages"
METASTORE_PATH = "/api/2.1/unity-catalog/metastore_summary"


def test_create_page_sends_fields_and_omits_none():
    import json

    def handler(request):
        body = json.loads(request.read())
        assert request.url.path == PAGES_PATH
        assert body == {
            "domain": "domains/finance",
            "display_name": "Travel policy",
            "state": "DRAFT",
            "body": "Book early.",
            "synonyms": ["trips"],
            "description": "policy",
        }
        return json_response({"name": "pages/p1"})

    client, requests = make_client(handler)
    page = client.create_page(
        "domains/finance",
        "Travel policy",
        body="Book early.",
        synonyms=["trips"],
        description="policy",
        request_id="11111111-1111-1111-1111-111111111111",
    )
    assert page["name"] == "pages/p1"
    assert requests[0].url.params["request_id"] == "11111111-1111-1111-1111-111111111111"

    def minimal_handler(request):
        assert json.loads(request.read()) == {
            "domain": "domains/finance",
            "display_name": "x",
            "state": "DRAFT",
        }
        return json_response({})

    minimal, minimal_requests = make_client(minimal_handler)
    minimal.create_page("domains/finance", "x")
    uuid.UUID(minimal_requests[0].url.params["request_id"])  # a valid UUID is generated


@pytest.mark.parametrize(
    "typed_fields",
    [
        {"page_type": "DEFAULT"},
        {"page_type": "CLASS", "description": "A customer account."},
        {"page_type": "PROPERTY", "datatype": "STRING", "applies_to": "pages/c1"},
        {
            "page_type": "PROPERTY",
            "datatype": "DECIMAL",
            "applies_to": "pages/c1",
            "data_mapping": {
                "asset_type": "ASSET_TYPE_UC_TABLE",
                "asset_id": "cedar.sales.accounts",
            },
            "column": "balance",
        },
        {"page_type": "RELATIONSHIP", "origin": "pages/c1", "destination": "pages/c2"},
        {
            "page_type": "RELATIONSHIP",
            "origin": "pages/c1",
            "destination": "pages/c2",
            "cardinality": "MANY_TO_ONE",
            "axioms": '<urn:owns> <urn:label> "owns" .\n',
        },
    ],
)
def test_create_page_sends_typed_fields(typed_fields):
    client, requests = make_client(lambda request: json_response({"name": "pages/p1"}))
    assert client.create_page(
        "domains/sales", "Account", request_id="typed-create", **typed_fields
    ) == {"name": "pages/p1"}
    assert len(requests) == 1
    request = requests[0]
    assert request.method == "POST"
    assert request.url.path == PAGES_PATH
    assert request.url.query == b"request_id=typed-create"
    assert json.loads(request.read()) == {
        "domain": "domains/sales",
        "display_name": "Account",
        "state": "DRAFT",
        **typed_fields,
    }


def test_create_page_sends_owner_ids():
    def handler(request):
        import json

        assert json.loads(request.read()) == {
            "domain": "domains/finance",
            "display_name": "Travel policy",
            "state": "DRAFT",
            "owner_ids": ["curator@example.net"],
        }
        return json_response({"name": "pages/p1"})

    client, _ = make_client(handler)
    assert client.create_page(
        "domains/finance", "Travel policy", owner_ids=["curator@example.net"]
    ) == {"name": "pages/p1"}


def test_create_page_state_and_retry_request_id():
    seen: list[str] = []
    calls = {"n": 0}

    def handler(request):
        import json

        calls["n"] += 1
        seen.append(request.url.params["request_id"])
        assert json.loads(request.read())["state"] == "PUBLISHED"
        if calls["n"] == 1:
            raise httpx.ConnectError("boom", request=request)
        return json_response({"name": "pages/p1"})

    client, _ = make_client(handler, sleep=lambda s: None)
    assert client.create_page("domains/finance", "x", state="PUBLISHED")["name"] == "pages/p1"
    assert len(seen) == 2
    assert seen[0] == seen[1]
    uuid.UUID(seen[0])


def test_get_page_name_or_id_both_accepted():
    def handler(request):
        return json_response({"name": "pages/p1"})

    client, requests = make_client(handler)
    assert client.get_page("pages/p1") == client.get_page("p1") == {"name": "pages/p1"}
    assert [r.url.path for r in requests] == [f"{PAGES_PATH}/p1", f"{PAGES_PATH}/p1"]


def test_escape_filter_value_escapes_backslash_and_quote():
    from unitycatalog.knowledge.client import escape_filter_value

    assert escape_filter_value("pages/c1") == "pages/c1"
    assert (
        escape_filter_value('pages/a\\b" AND state = "DRAFT')
        == 'pages/a\\\\b\\" AND state = \\"DRAFT'
    )


def test_list_pages_follows_page_tokens_and_filter():
    def handler(request):
        assert request.url.path == PAGES_PATH
        assert request.url.params["page_size"] == "100"
        assert request.url.params["filter"] == 'domain = "domains/finance"'
        if "page_token" not in request.url.params:
            return json_response({"pages": [{"name": "pages/a"}], "next_page_token": "t2"})
        assert request.url.params["page_token"] == "t2"
        return json_response({"pages": [{"name": "pages/b"}], "next_page_token": None})

    client, requests = make_client(handler)
    pages = list(client.list_pages(filter='domain = "domains/finance"'))
    assert pages == [{"name": "pages/a"}, {"name": "pages/b"}]
    assert len(requests) == 2


@pytest.mark.parametrize(
    "filters,expected",
    [
        ({"page_type": "PROPERTY"}, 'page_type = "PROPERTY"'),
        ({"applies_to": "pages/c1"}, 'applies_to = "pages/c1"'),
        ({"origin": "pages/c1"}, 'origin = "pages/c1"'),
        ({"destination": "pages/c2"}, 'destination = "pages/c2"'),
        (
            {"applies_to": 'pages/a\\b" AND state = "DRAFT'},
            r'applies_to = "pages/a\\b\" AND state = \"DRAFT"',
        ),
    ],
)
def test_list_pages_quotes_typed_filters(filters, expected):
    client, requests = make_client(lambda request: json_response({"pages": []}))
    assert list(client.list_pages(**filters)) == []
    assert len(requests) == 1
    request = requests[0]
    assert request.method == "GET"
    assert request.url.path == PAGES_PATH
    assert dict(request.url.params) == {"page_size": "100", "filter": expected}
    assert request.read() == b""


def test_list_pages_ands_typed_filters_and_keeps_them_when_paginating():
    def handler(request):
        if "page_token" not in request.url.params:
            return json_response({"pages": [{"name": "pages/a"}], "next_page_token": "t2"})
        return json_response({"pages": [{"name": "pages/b"}]})

    client, requests = make_client(handler)
    pages = list(
        client.list_pages(
            'domain = "domains/sales" AND state = "PUBLISHED"',
            page_type="RELATIONSHIP",
            applies_to="pages/c1",
            origin="pages/c1",
            destination="pages/c2",
        )
    )
    assert pages == [{"name": "pages/a"}, {"name": "pages/b"}]
    expected = {
        "page_size": "100",
        "filter": 'domain = "domains/sales" AND state = "PUBLISHED"'
        ' AND page_type = "RELATIONSHIP" AND applies_to = "pages/c1"'
        ' AND origin = "pages/c1" AND destination = "pages/c2"',
    }
    assert len(requests) == 2
    assert all(r.method == "GET" and r.url.path == PAGES_PATH for r in requests)
    assert dict(requests[0].url.params) == expected
    assert dict(requests[1].url.params) == {**expected, "page_token": "t2"}


def test_list_pages_without_filter_omits_it():
    def handler(request):
        assert "filter" not in request.url.params
        return json_response({"pages": [], "next_page_token": None})

    client, _ = make_client(handler)
    assert list(client.list_pages()) == []


def test_update_page_sends_mask_from_field_keys():
    import json

    def handler(request):
        assert request.method == "PATCH"
        assert request.url.path == f"{PAGES_PATH}/p1"
        assert request.url.params["update_mask"] == "display_name,body"
        assert json.loads(request.read()) == {"display_name": "New", "body": "Text"}
        return json_response({"name": "pages/p1", "display_name": "New"})

    client, _ = make_client(handler)
    page = client.update_page("pages/p1", {"display_name": "New", "body": "Text"})
    assert page["display_name"] == "New"


@pytest.mark.parametrize(
    "fields,expected_mask",
    [
        ({"datatype": "INT", "applies_to": "pages/c2"}, "datatype,applies_to"),
        (
            {
                "data_mapping": {
                    "asset_type": "ASSET_TYPE_UC_TABLE",
                    "asset_id": "cedar.sales.accounts",
                },
                "column": "account_id",
            },
            "data_mapping,column",
        ),
        (
            {
                "origin": "pages/c2",
                "destination": "pages/c1",
                "cardinality": "MANY_TO_MANY",
                "axioms": '<urn:owns> <urn:label> "owns" .',
            },
            "origin,destination,cardinality,axioms",
        ),
        ({"data_mapping": None, "column": None}, "data_mapping,column"),
        # Empty axioms is a stored value; None clears optional fields.
        ({"cardinality": None, "axioms": ""}, "cardinality,axioms"),
        ({"state": "PUBLISHED", "owner_ids": ["curator@example.net"]}, "state,owner_ids"),
    ],
)
def test_update_page_sends_typed_fields_and_clear_values(fields, expected_mask):
    client, requests = make_client(lambda request: json_response({"name": "pages/p1"}))
    assert client.update_page("pages/p1", fields) == {"name": "pages/p1"}
    assert len(requests) == 1
    request = requests[0]
    assert request.method == "PATCH"
    assert request.url.path == f"{PAGES_PATH}/p1"
    assert dict(request.url.params) == {"update_mask": expected_mask}
    assert json.loads(request.read()) == fields


def test_delete_page_removes_by_id():
    def handler(request):
        assert request.method == "DELETE"
        assert request.url.path == f"{PAGES_PATH}/p1"
        return json_response({})

    client, _ = make_client(handler)
    assert client.delete_page("pages/p1") is None


def test_create_page_asset_link_fills_scope_from_metastore_once():
    import json

    metastore_calls = {"n": 0}
    link_bodies = []

    def handler(request):
        if request.url.path == METASTORE_PATH:
            metastore_calls["n"] += 1
            return json_response({"metastore_id": "m-1"})
        assert request.method == "POST"
        assert request.url.path == f"{PAGES_PATH}/p1/asset-link-categories/SOURCE/asset-links"
        link_bodies.append(json.loads(request.read()))
        return json_response({"name": "pages/p1/asset-links/l1"})

    client, _ = make_client(handler)
    client.create_page_asset_link(
        "pages/p1", "SOURCE", "ASSET_TYPE_EXTERNAL_URL", "https://wiki.example/x"
    )
    client.create_page_asset_link(
        "pages/p1", "SOURCE", "ASSET_TYPE_EXTERNAL_URL", "https://wiki.example/y"
    )
    assert metastore_calls["n"] == 1
    assert link_bodies == [
        {
            "asset_type": "ASSET_TYPE_EXTERNAL_URL",
            "asset_scope_id": "m-1",
            "asset_id": "https://wiki.example/x",
        },
        {
            "asset_type": "ASSET_TYPE_EXTERNAL_URL",
            "asset_scope_id": "m-1",
            "asset_id": "https://wiki.example/y",
        },
    ]


def test_create_page_asset_link_explicit_scope_skips_metastore():
    import json

    def handler(request):
        assert request.url.path != METASTORE_PATH
        assert json.loads(request.read()) == {
            "asset_type": "ASSET_TYPE_UC_TABLE",
            "asset_scope_id": "m-2",
            "asset_id": "main.s.orders",
        }
        return json_response({"name": "pages/p1/asset-links/l1"})

    client, requests = make_client(handler)
    link = client.create_page_asset_link(
        "p1",
        "RELATED_ASSETS",
        "ASSET_TYPE_UC_TABLE",
        "main.s.orders",
        asset_scope_id="m-2",
    )
    assert link["name"] == "pages/p1/asset-links/l1"
    assert len(requests) == 1


@pytest.mark.parametrize(
    "category,asset_type,asset_id",
    [
        ("DATA_MAPPING", "ASSET_TYPE_UC_TABLE", "cedar.sales.accounts"),
        ("CHILD_OF", "ASSET_TYPE_ACCOUNT_PAGE", "pages/c2"),
        ("EQUIVALENT_TO", "ASSET_TYPE_ACCOUNT_PAGE", "pages/c2"),
        ("REPLACES", "ASSET_TYPE_ACCOUNT_PAGE", "pages/c2"),
        ("CHILD_RELATIONSHIP_OF", "ASSET_TYPE_ACCOUNT_PAGE", "pages/r2"),
        ("EQUIVALENT_RELATIONSHIP", "ASSET_TYPE_ACCOUNT_PAGE", "pages/r2"),
    ],
)
def test_create_page_asset_link_accepts_typed_categories(category, asset_type, asset_id):
    client, requests = make_client(lambda request: json_response({"asset_id": asset_id}))
    link = client.create_page_asset_link(
        "pages/p1", category, asset_type, asset_id, asset_scope_id="m1"
    )
    assert link["asset_id"] == asset_id
    assert len(requests) == 1
    request = requests[0]
    assert request.method == "POST"
    assert request.url.path == f"{PAGES_PATH}/p1/asset-link-categories/{category}/asset-links"
    assert request.url.query == b""
    assert json.loads(request.read()) == {
        "asset_type": asset_type,
        "asset_scope_id": "m1",
        "asset_id": asset_id,
    }


def test_list_page_asset_links_by_category_paginates():
    def handler(request):
        assert (
            request.url.path == f"{PAGES_PATH}/p1/asset-link-categories/RELATED_ASSETS/asset-links"
        )
        assert request.url.params["page_size"] == "100"
        if "page_token" not in request.url.params:
            return json_response(
                {"asset_links": [{"name": "pages/p1/asset-links/a"}], "next_page_token": "t2"}
            )
        assert request.url.params["page_token"] == "t2"
        return json_response({"asset_links": [{"name": "pages/p1/asset-links/b"}]})

    client, _ = make_client(handler)
    links = list(client.list_page_asset_links("pages/p1", "RELATED_ASSETS"))
    assert [link["name"] for link in links] == [
        "pages/p1/asset-links/a",
        "pages/p1/asset-links/b",
    ]


@pytest.mark.parametrize(
    "name", ["../../tables/acme.sales.orders", "snippets/a/b", "sources/a/b", "..", ""]
)
def test_resource_names_reject_extra_segments(name):
    client, requests = make_client(lambda request: json_response({}))
    with pytest.raises(ValueError):
        client.get_snippet(name)
    with pytest.raises(ValueError):
        client.get_source(name)
    assert not requests


def test_caller_path_segments_are_encoded():
    client, requests = make_client(lambda request: json_response({}))
    client.get_table("acme.sales.orders/../x")
    client.get_domain("a/b")
    client.delete_domain("a/b")
    client.set_tag("table", "a/b", "c/d")
    client.finish_run("sources/abc", "a/b")
    assert [r.url.raw_path for r in requests] == [
        b"/api/2.1/unity-catalog/tables/acme.sales.orders%2F..%2Fx",
        b"/api/2.1/unity-catalog/domains/a%2Fb",
        b"/api/2.1/unity-catalog/domains/a%2Fb?force=false",
        b"/api/2.1/unity-catalog/tables/a%2Fb/tags/c%2Fd",
        b"/api/2.1/unity-catalog/knowledge/sources/abc/runs/a%2Fb/finish?force=false",
    ]


def test_list_catalogs_follows_page_tokens():
    def handler(request):
        assert request.url.params["max_results"] == "100"
        return json_response({"catalogs": [{"name": "acme"}, {"name": "unity"}]})

    client, _ = make_client(handler)
    assert list(client.list_catalogs()) == [{"name": "acme"}, {"name": "unity"}]


EXPORT_PATH = "/api/2.1/unity-catalog/knowledge/export"


def test_export_turtle_returns_text_and_filter():
    def handler(request):
        assert request.method == "GET"
        assert request.url.path == EXPORT_PATH
        assert dict(request.url.params) == {
            "format": "TURTLE",
            "filter": 'domain = "domains/finance"',
        }
        return httpx.Response(200, text="<urn:one> a uc:Page .\n[] a uc:ExportPage .\n")

    client, _ = make_client(handler)
    assert client.export_turtle(filter='domain = "domains/finance"') == (
        "<urn:one> a uc:Page .\n[] a uc:ExportPage .\n"
    )


def test_export_turtle_follows_page_tokens():
    fltr = 'domain = "domains/finance"'
    page = {"n": 0}

    def handler(request):
        page["n"] += 1
        assert request.method == "GET"
        assert request.url.path == EXPORT_PATH
        assert request.url.params["format"] == "TURTLE"
        assert request.url.params["filter"] == fltr
        if page["n"] == 1:
            assert "page_token" not in request.url.params
            return httpx.Response(
                200, text='<urn:a> a uc:Page .\n[] a uc:ExportPage ; uc:nextPageToken "t2" .\n'
            )
        assert request.url.params["page_token"] == "t2"
        assert "filter" in request.url.params
        return httpx.Response(200, text="<urn:b> a uc:Page .\n[] a uc:ExportPage .\n")

    client, requests = make_client(handler)
    assert client.export_turtle(filter=fltr) == (
        "<urn:a> a uc:Page .\n<urn:b> a uc:Page .\n[] a uc:ExportPage .\n"
    )
    assert len(requests) == 2


@pytest.mark.parametrize(
    "pages",
    [
        ["<urn:a> a uc:Page .\n"],  # missing end statement
        ["<urn:a> a uc:Page .\n[] a uc:ExportPage ."],  # no trailing newline
    ],
    ids=["missing_marker", "no_trailing_newline"],
)
def test_export_turtle_rejects_a_malformed_page(pages):
    remaining = list(pages)

    def handler(request):
        return httpx.Response(200, text=remaining.pop(0))

    client, _ = make_client(handler)
    with pytest.raises(ValueError):
        client.export_turtle()


def test_export_turtle_rejects_a_repeated_page_token():
    def handler(request):
        if "page_token" in request.url.params:
            assert request.url.params["page_token"] == "t2"
            return httpx.Response(
                200, text='<urn:b> a uc:Page .\n[] a uc:ExportPage ; uc:nextPageToken "t2" .\n'
            )
        return httpx.Response(
            200, text='<urn:a> a uc:Page .\n[] a uc:ExportPage ; uc:nextPageToken "t2" .\n'
        )

    client, requests = make_client(handler)
    with pytest.raises(ValueError):
        client.export_turtle()
    assert len(requests) == 2


def _yaml_enum(name: str) -> tuple[str, ...]:
    """The enum values of one schema in api/all.yaml, without a YAML parser."""
    import re
    from pathlib import Path

    spec = Path(__file__).resolve().parents[3] / "api" / "all.yaml"
    schema = re.search(rf"^    {name}:\n((?:      .*\n|\n)*)", spec.read_text(), re.M).group(1)
    inline = re.search(r"^\s*enum: \[(.*)\]\s*$", schema, re.M)
    if inline:
        return tuple(value.strip() for value in inline.group(1).split(","))
    block = re.search(r"^\s*enum:\n((?:\s+- .*\n)+)", schema, re.M)
    return tuple(re.findall(r"- (\S+)", block.group(1)))


def test_api_constants_match_the_yaml_enums():
    from unitycatalog.knowledge import client as client_module

    assert client_module.PAGE_ASSET_TYPES == _yaml_enum("PageAssetType")
    assert client_module.SNIPPET_ASSET_TYPES == _yaml_enum("SnippetAssetType")
    assert client_module.ASSET_LINK_CATEGORIES == _yaml_enum("AssetLinkCategory")
    assert client_module.PAGE_STATES == _yaml_enum("PageState")
    assert client_module.PAGE_TYPES == _yaml_enum("PageType")
    assert client_module.MERGE_OUTCOMES == _yaml_enum("MergeOutcome")
    assert "ASSET_TYPE_PAGE" not in client_module.PAGE_ASSET_TYPES
    assert "ASSET_TYPE_UC_FUNCTION" not in client_module.PAGE_ASSET_TYPES


def test_namespace_coexists_with_client():
    pytest.importorskip("unitycatalog.client")
    import unitycatalog.knowledge

    assert unitycatalog.knowledge.KnowledgeClient is KnowledgeClient


def test_public_api_omits_the_removed_source_sync():
    import importlib

    import unitycatalog.knowledge

    assert not hasattr(unitycatalog.knowledge, "SourceSync")
    assert unitycatalog.knowledge.__all__ == [
        "KnowledgeApiError",
        "KnowledgeClient",
        "NotAttemptedError",
    ]
    with pytest.raises(ModuleNotFoundError):
        importlib.import_module("unitycatalog.knowledge.sync")
