"""Live ontology endpoint discovery and caller authorization checks."""

from __future__ import annotations

import json
import socket

import generate_retail
import generate_showcase
import httpx
import load_catalog
import load_showcase
import pytest
import test_showcase
import uc_server as uc_server_module
from unitycatalog.knowledge.client import KnowledgeClient

pytestmark = pytest.mark.domains_pages_ui

SHOWCASE_CATALOG = generate_showcase.CATALOG
# Queries whose terms match showcase knowledge; the positive control matches
# the Acme wiki's net-revenue snippet, as the knowledge-loop suite's SEARCH_CASES pin it.
SHOWCASE_QUERIES = (
    ("invoiced", "net invoiced revenue"),
    ("gross", "gross order value"),
    ("recognition", "recognition schedule"),
    ("shipment", "cost per shipment"),
)
ACME_QUERY = "net revenue"


def _free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


@pytest.fixture(scope="module")
def showcase_stack(tmp_path_factory):
    """One server with the Acme demo and its synced wiki, then the showcase
    loaded once, as run_demo.sh up, sync and showcase load them."""
    home = tmp_path_factory.mktemp("uc-server-mcp-scope")
    port = _free_port()
    process = uc_server_module.start_server(home, port)
    try:
        uri = f"http://localhost:{port}"
        client = KnowledgeClient(uri)
        load_catalog.load_catalog(
            client, generate_retail.generate_retail(tmp_path_factory.mktemp("retail"))
        )
        acme_source = test_showcase._sync_acme(client, uri)
        generated = generate_showcase.generate_showcase(tmp_path_factory.mktemp("showcase"))
        manifest = load_showcase.load_manifest(generated["pages"])
        load_showcase.load_showcase(client, generated["data"])
        showcase_source = load_showcase.ensure_showcase_source(client)
        result = load_showcase.sync_showcase(client, showcase_source, generated["wiki"], uri)
        assert not result.failures, result.failures
        load_showcase.load_curated_pages(client, manifest)
        load_showcase.publish_half(client, generated["wiki"], manifest)

        def snippet_name(source: str, external_id: str) -> str:
            return next(
                snippet["name"]
                for snippet in client.list_snippets(filter=f'source = "{source}"')
                if snippet["external_id"] == external_id
            )

        yield {
            "uri": uri,
            "client": client,
            "acme_snippet": snippet_name(acme_source, "metrics/net-revenue"),
            "showcase_snippet": snippet_name(showcase_source, "metrics/net-invoiced-revenue"),
            "showcase_headline": "Net invoiced revenue",
        }
    finally:
        uc_server_module._stop_process(process)


def _mcp_calls(uri: str, token: str | None, calls: list[tuple[str, str, dict]]) -> dict[str, dict]:
    """Initialize the HTTP endpoint and return decoded tool payloads."""
    headers = {"Accept": "application/json, text/event-stream"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    with httpx.Client(base_url=uri, headers=headers, timeout=60) as client:

        def rpc(method, params=None, request_id=1):
            response = client.post(
                "/api/2.1/unity-catalog/mcp/ontology",
                json={"jsonrpc": "2.0", "id": request_id, "method": method, "params": params or {}},
            )
            assert response.status_code == 200, response.text
            body = response.json()
            assert "error" not in body, body
            return body["result"]

        init = rpc(
            "initialize",
            {
                "protocolVersion": "2025-06-18",
                "capabilities": {},
                "clientInfo": {"name": "acceptance", "version": "1"},
            },
        )
        assert init["protocolVersion"] == "2025-06-18"
        assert init["serverInfo"]["name"] == "unitycatalog-ontology"
        client.headers["MCP-Protocol-Version"] = init["protocolVersion"]
        response = client.post(
            "/api/2.1/unity-catalog/mcp/ontology",
            json={"jsonrpc": "2.0", "method": "notifications/initialized"},
        )
        assert response.status_code == 202
        names = {tool["name"] for tool in rpc("tools/list")["tools"]}
        assert names == {
            "ontology_search",
            "ontology_get_asset_info",
            "ontology_create_page",
            "ontology_submit_feedback",
            "ontology_list_domains",
        }
        results = {}
        for key, name, arguments in calls:
            result = rpc("tools/call", {"name": name, "arguments": arguments})
            text = result["content"][0]["text"]
            if result.get("isError"):
                results[key] = {"error": text}
            else:
                results[key] = json.loads(text)
        return results


def _search_hit_links(client, hits):
    """Read page links as the caller; snippet search hits already include theirs."""
    links = []
    for hit in hits:
        if hit["kind"] == "snippet":
            links.extend(hit.get("links", []))
        elif hit["kind"] == "page":
            for category in ("SOURCE", "RELATED_ASSETS", "DATA_MAPPING"):
                links.extend(client.list_page_asset_links(hit["id"], category))
    return links


def test_search_discovers_both_catalogs(showcase_stack):
    """A shared endpoint can find accessible records in both catalogs."""
    results = _mcp_calls(
        showcase_stack["uri"],
        None,
        [
            ("acme", "ontology_search", {"search_query": ACME_QUERY, "max_results": 10}),
            (
                "showcase",
                "ontology_search",
                {"search_query": SHOWCASE_QUERIES[0][1], "max_results": 10},
            ),
        ],
    )
    assert any(hit["id"] == showcase_stack["acme_snippet"] for hit in results["acme"]["results"])
    assert any(
        hit["id"] == showcase_stack["showcase_snippet"] for hit in results["showcase"]["results"]
    )


def test_search_and_asset_info_enforce_caller_permissions(uc_server_auth):
    """The admin can find refunds; the analyst cannot see it but can read orders."""
    calls = [
        ("search", "ontology_search", {"search_query": "refund", "max_results": 10}),
        ("positive", "ontology_search", {"search_query": "active customer", "max_results": 10}),
        (
            "refunds",
            "ontology_get_asset_info",
            {"asset_type": "table", "asset_id": "acme.sales.refunds"},
        ),
        (
            "orders",
            "ontology_get_asset_info",
            {"asset_type": "table", "asset_id": "acme.sales.orders"},
        ),
    ]
    admin = _mcp_calls(uc_server_auth.uri, uc_server_auth.admin_token, calls)
    analyst = _mcp_calls(uc_server_auth.uri, uc_server_auth.analyst_token, calls)
    assert admin["refunds"]["full_name"] == "acme.sales.refunds"
    assert "error" in analyst["refunds"]
    assert analyst["orders"]["full_name"] == "acme.sales.orders"

    admin_client = KnowledgeClient(uc_server_auth.uri, uc_server_auth.admin_token)
    analyst_client = KnowledgeClient(uc_server_auth.uri, uc_server_auth.analyst_token)
    admin_links = _search_hit_links(admin_client, admin["search"]["results"])
    analyst_links = _search_hit_links(analyst_client, analyst["search"]["results"])
    positive_links = _search_hit_links(analyst_client, analyst["positive"]["results"])
    assert any(link.get("asset_id") == "acme.sales.refunds" for link in admin_links)
    assert not any(link.get("asset_id") == "acme.sales.refunds" for link in analyst_links)
    assert any(link.get("asset_id") == "acme.sales.orders" for link in positive_links), analyst[
        "positive"
    ]


def test_search_link_inspection_reads_page_links():
    class Client:
        def list_page_asset_links(self, page, category):
            assert page == "pages/p1"
            return [{"asset_id": "acme.sales.refunds"}] if category == "RELATED_ASSETS" else []

    hits = [
        {"kind": "snippet", "id": "snippets/s1", "links": [{"asset_id": "acme.sales.orders"}]},
        {"kind": "page", "id": "pages/p1"},
    ]
    assert {link["asset_id"] for link in _search_hit_links(Client(), hits)} == {
        "acme.sales.orders",
        "acme.sales.refunds",
    }


def test_http_client_negotiates_protocol_headers(monkeypatch):
    real_client = httpx.Client
    seen = []

    def handle(request):
        body = json.loads(request.content)
        seen.append((body["method"], request.headers))
        if body["method"] == "notifications/initialized":
            return httpx.Response(202)
        result = (
            {"protocolVersion": "2025-06-18", "serverInfo": {"name": "unitycatalog-ontology"}}
            if body["method"] == "initialize"
            else {
                "tools": [
                    {"name": n}
                    for n in (
                        "ontology_search",
                        "ontology_get_asset_info",
                        "ontology_create_page",
                        "ontology_submit_feedback",
                        "ontology_list_domains",
                    )
                ]
            }
        )
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": body["id"], "result": result})

    def client(**kwargs):
        return real_client(**kwargs, transport=httpx.MockTransport(handle))

    monkeypatch.setattr(httpx, "Client", client)
    assert _mcp_calls("http://localhost:9", "token", []) == {}
    assert all(headers["accept"] == "application/json, text/event-stream" for _, headers in seen)
    assert "mcp-protocol-version" not in seen[0][1]
    assert all(headers["mcp-protocol-version"] == "2025-06-18" for _, headers in seen[1:])
