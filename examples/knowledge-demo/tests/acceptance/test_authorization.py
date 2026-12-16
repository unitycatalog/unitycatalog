"""The authorization acceptance suite: read gating with authorization on, the MCP
server as the analyst, and the admin-only Turtle export.

The admin and the analyst share one server (``uc_server_auth``). Every hidden
record has a positive control, so a hidden-record assertion cannot pass only
because nothing was returned at all.
"""

from __future__ import annotations

import uuid

import pytest
from sql_server import _call
from sql_tool import SqlEngine, table_full_name
from test_mcp_scope import _mcp_calls as _ontology_calls
from test_mcp_scope import _search_hit_links
from unitycatalog.knowledge.client import KnowledgeClient
from unitycatalog.knowledge.errors import KnowledgeApiError

REFUNDS = "acme.sales.refunds"


def _mcp_calls(uri: str, token: str, calls: list[tuple[str, str, dict]]) -> dict[str, dict]:
    """Call the local SQL tools and the caller-authenticated ontology endpoint."""
    client = KnowledgeClient(uri, token)
    engine = SqlEngine(client, "acme")
    try:
        result = {}
        for key, name, arguments in calls:
            if name.startswith("ontology_"):
                result.update(_ontology_calls(uri, token, [(key, name, arguments)]))
            else:
                try:
                    result[key] = _call(client, engine, name, arguments)
                except Exception as exc:
                    result[key] = {"error": str(exc)}
        return result
    finally:
        engine.close()


@pytest.mark.authorization
def test_snippet_and_source_reads_are_admin_only(uc_server_auth):
    admin = KnowledgeClient(uc_server_auth.uri, uc_server_auth.admin_token)
    analyst = KnowledgeClient(uc_server_auth.uri, uc_server_auth.analyst_token)
    snippets = list(admin.list_snippets(filter=f'source = "{uc_server_auth.source}"'))
    assert snippets
    assert admin.get_snippet(snippets[0]["name"])["name"] == snippets[0]["name"]
    assert uc_server_auth.source in {source["name"] for source in admin.list_sources()}
    for read in (
        lambda: list(analyst.list_snippets()),
        lambda: analyst.get_snippet(snippets[0]["name"]),
        lambda: list(analyst.list_sources()),
        lambda: analyst.get_source(uc_server_auth.source),
    ):
        with pytest.raises(KnowledgeApiError) as error:
            read()
        assert error.value.status == 403


@pytest.mark.authorization
def test_reverse_tag_lookup_filters_unreadable_assets(uc_server_auth):
    admin = KnowledgeClient(uc_server_auth.uri, uc_server_auth.admin_token)
    analyst = KnowledgeClient(uc_server_auth.uri, uc_server_auth.analyst_token)
    key = f"authz-{uuid.uuid4().hex}"
    admin.set_tag("table", REFUNDS, key)
    try:
        assert REFUNDS in {item["full_name"] for item in admin.list_tag_assignments(key)}
        assert REFUNDS not in {item["full_name"] for item in analyst.list_tag_assignments(key)}
        assert "acme.sales" in {
            item["full_name"] for item in analyst.list_tag_assignments("finance")
        }
    finally:
        admin.request("DELETE", f"/tables/{REFUNDS}/tags/{key}")


@pytest.mark.authorization
def test_mcp_with_analyst_token(uc_server_auth):
    """The ontology and demo SQL tools with the analyst's token: refunds is invisible to every
    tool; the readable tables keep their knowledge and their SQL."""
    uri = uc_server_auth.uri
    admin = KnowledgeClient(uri, uc_server_auth.admin_token)
    analyst = KnowledgeClient(uri, uc_server_auth.analyst_token)

    # Control: refunds exists, and the admin's own MCP reads it.
    assert REFUNDS in {table_full_name(table) for table in admin.list_tables("acme", "sales")}
    admin_results = _mcp_calls(
        uri,
        uc_server_auth.admin_token,
        [("sql_refunds", "run_sql", {"sql": "SELECT count(*) AS n FROM acme.sales.refunds"})],
    )
    assert "rows" in admin_results["sql_refunds"], admin_results["sql_refunds"]

    results = _mcp_calls(
        uri,
        uc_server_auth.analyst_token,
        [
            ("tables", "list_tables", {"catalog": "acme", "schema": "sales"}),
            ("describe_refunds", "describe_table", {"full_name": REFUNDS}),
            ("sql_refunds", "run_sql", {"sql": "SELECT * FROM acme.sales.refunds"}),
            ("sql_orders", "run_sql", {"sql": "SELECT count(*) AS n FROM acme.sales.orders"}),
            ("describe_orders", "describe_table", {"full_name": "acme.sales.orders"}),
            ("search", "ontology_search", {"search_query": "refund", "max_results": 10}),
            ("positive", "ontology_search", {"search_query": "active customer", "max_results": 10}),
        ],
    )

    # Control: the admin finds at least one snippet linked to refunds.
    admin_search = _ontology_calls(
        uri,
        uc_server_auth.admin_token,
        [("search", "ontology_search", {"search_query": "refund", "max_results": 10})],
    )["search"]
    assert any(
        any(link.get("asset_id") == REFUNDS for link in hit.get("links", []))
        for hit in admin_search["results"]
    )

    tables = {table["full_name"] for table in results["tables"]["tables"]}
    assert "acme.sales.orders" in tables
    assert REFUNDS not in tables
    assert "error" in results["describe_refunds"]
    assert "error" in results["sql_refunds"]
    # The analyst can query and search knowledge for a readable table.
    assert "rows" in results["sql_orders"], results["sql_orders"]
    assert results["describe_orders"]["full_name"] == "acme.sales.orders"
    positive_links = _search_hit_links(analyst, results["positive"]["results"])
    assert any(link.get("asset_id") == "acme.sales.orders" for link in positive_links)
    refund_links = _search_hit_links(analyst, results["search"]["results"])
    assert not any(link.get("asset_id") == REFUNDS for link in refund_links)


@pytest.mark.authorization
def test_run_sql_needs_select_not_only_listing(uc_server_auth):
    """READ METADATA lets the analyst list refunds, but not read its data: the
    analyst's run_sql on refunds is refused, and the tables it can SELECT still answer."""
    uri = uc_server_auth.uri
    admin = KnowledgeClient(uri, uc_server_auth.admin_token)
    analyst = KnowledgeClient(uri, uc_server_auth.analyst_token)

    def change_analyst_privilege(add: list[str], remove: list[str]) -> None:
        admin.request(
            "PATCH",
            f"/permissions/table/{REFUNDS}",
            json={
                "changes": [
                    {"principal": uc_server_auth.analyst_email, "add": add, "remove": remove}
                ]
            },
        )

    change_analyst_privilege(add=["READ METADATA"], remove=[])
    try:
        # Controls: the analyst lists and gets refunds, and the admin's engine reads it.
        assert analyst.get_table(REFUNDS)["name"] == "refunds"
        assert REFUNDS in {table_full_name(table) for table in analyst.list_tables("acme", "sales")}
        admin_results = _mcp_calls(
            uri,
            uc_server_auth.admin_token,
            [("sql_refunds", "run_sql", {"sql": "SELECT count(*) AS n FROM acme.sales.refunds"})],
        )
        assert "rows" in admin_results["sql_refunds"], admin_results["sql_refunds"]

        results = _mcp_calls(
            uri,
            uc_server_auth.analyst_token,
            [
                ("sql_refunds", "run_sql", {"sql": "SELECT count(*) AS n FROM acme.sales.refunds"}),
                ("sql_orders", "run_sql", {"sql": "SELECT count(*) AS n FROM acme.sales.orders"}),
                (
                    "sql_customers",
                    "run_sql",
                    {"sql": "SELECT count(*) AS n FROM acme.sales.customers"},
                ),
            ],
        )
        assert "error" in results["sql_refunds"], "run_sql returned refunds rows without SELECT"
        assert "rows" in results["sql_orders"], results["sql_orders"]
        assert "rows" in results["sql_customers"], results["sql_customers"]
    finally:
        change_analyst_privilege(add=[], remove=["READ METADATA"])


@pytest.mark.authorization
def test_export_is_admin_only_turtle(uc_server_auth):
    admin = KnowledgeClient(uc_server_auth.uri, uc_server_auth.admin_token)
    analyst = KnowledgeClient(uc_server_auth.uri, uc_server_auth.analyst_token)
    title = f"Export control {uuid.uuid4().hex}"
    page = admin.create_page("domains/finance", title, body="Export positive control")
    try:
        turtle = admin.export_turtle()
        assert 'uc:tagKey "finance"' in turtle
        assert title in turtle
        assert "uc:ExportPage" in turtle
        assert "uc:Snippet" not in turtle and "uc:KnowledgeSource" not in turtle
        with pytest.raises(KnowledgeApiError) as error:
            analyst.export_turtle()
        assert error.value.status == 403
    finally:
        admin.delete_page(page["name"])


@pytest.mark.authorization
def test_tokens_are_hidden_from_reprs(uc_server_auth):
    """The tokens' values reach requests, but no repr shows them, so a failing
    frame's arguments in pytest's traceback don't leak them."""
    # Each check is a bool, so a failure's explanation can't print the value either.
    for token in (uc_server_auth.admin_token, uc_server_auth.analyst_token):
        usable = bool(token) and str(token) == token
        assert usable, "a token is empty or its str() differs from its value"
        leaked = token in repr(token) or token in repr(uc_server_auth)
        assert not leaked, "a repr shows a token"
