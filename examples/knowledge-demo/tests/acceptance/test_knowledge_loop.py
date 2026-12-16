"""The knowledge-loop acceptance suite: the knowledge loop, end to end, on a real
server — catalog, sync semantics, search, the MCP server and the eval
harness. Each syncing test uses its own source (``fresh_source``) and filters
its assertions by it, so tests cannot see each other's records.
"""

from __future__ import annotations

import json
import re
import subprocess
import sys
from pathlib import Path

import load_catalog
import pytest
import run_eval
from conftest import BASE_URL, DEMO_DIR
from sql_server import _call
from sql_tool import SqlEngine
from test_mcp_scope import _mcp_calls
from unitycatalog.knowledge.client import KnowledgeClient
from unitycatalog.knowledge.connectors.framework import FailedSafeError, sync
from unitycatalog.knowledge.connectors.markdown_folder import (
    MarkdownFolderConnector,
    read_documents,
)
from unitycatalog.knowledge.errors import KnowledgeApiError

QUESTIONS_PATH = DEMO_DIR / "eval" / "questions.toml"
NAIVE_PATH = Path(__file__).resolve().parent / "naive.toml"
KNOWLEDGE_DIR = DEMO_DIR.parents[1] / "ai" / "knowledge"

# Query, expected top result. The terms are guaranteed by the wiki's pinned
# wording, which test_search_table_terms_present guards.
SEARCH_CASES = [
    ("net revenue", "metrics/net-revenue"),
    ("active customer", "glossary/active-customer"),
    ("fiscal quarter", "glossary/fiscal-calendar"),
    ("test accounts", "rules/test-accounts"),
    ("refunds orders", "joins/refunds-to-orders"),
    ("amount cents", "data-quality/amounts-in-cents"),
]


def _snippet_names(client: KnowledgeClient, source: str) -> set[str]:
    return {s["name"] for s in client.list_snippets(filter=f'source = "{source}"')}


def _snippets_by_display_name(client: KnowledgeClient, source: str) -> dict[str, str]:
    return {
        s["display_name"]: s["name"] for s in client.list_snippets(filter=f'source = "{source}"')
    }


@pytest.mark.knowledge_loop
def test_catalog_loaded(demo_catalog, uc_server):
    """acme.sales holds the three demo tables with their columns and comments."""
    client = uc_server.client
    tables = {table["name"] for table in client.list_tables("acme", "sales")}
    assert tables == set(load_catalog.TABLES)
    for name, (comment, columns) in load_catalog.TABLES.items():
        table = client.get_table(f"acme.sales.{name}")
        assert table["comment"] == comment
        got = [(c["name"], c["type_text"], c["comment"]) for c in table["columns"]]
        want = [(c[0], c[2], c[4]) for c in columns]
        assert got == want


@pytest.mark.knowledge_loop
def test_sync_lifecycle(demo_catalog, wiki_copy, fresh_source, uc_server):
    """Sync semantics against the server: create, unchanged, replace, drop,
    the fail-safe refusal, and a forced drop."""
    client = uc_server.client
    source = fresh_source()

    def run_sync(**kwargs):
        result = sync(
            client, source, MarkdownFolderConnector(wiki_copy, base_url=BASE_URL), **kwargs
        )
        assert not result.failures
        return result

    # 1. The first sync creates one snippet per wiki doc that names an asset.
    report = run_sync()
    assert {k: v for k, v in report.counts.items() if v} == {"CREATED": 15}
    assert not report.failures
    first_names = _snippet_names(client, source)
    assert len(first_names) == 15

    # 2. Re-syncing changes nothing.
    report = run_sync()
    assert {k: v for k, v in report.counts.items() if v} == {"UNCHANGED": 15}
    assert _snippet_names(client, source) == first_names

    # 3. A new headline replaces the snippet: the old name 404s, the new one serves.
    names = _snippets_by_display_name(client, source)
    page = wiki_copy / "metrics" / "net-revenue.md"
    page.write_text(
        page.read_text()
        .replace('headline = "Net revenue"', 'headline = "Net revenue (revised)"')
        .replace("updated = 2026-11-30T00:00:00Z", "updated = 2026-12-05T00:00:00Z")
    )
    report = run_sync()
    assert {k: v for k, v in report.counts.items() if v} == {"REPLACED": 1, "UNCHANGED": 14}
    with pytest.raises(KnowledgeApiError) as error:
        client.get_snippet(names["Net revenue"])
    assert error.value.status == 404
    revised = _snippets_by_display_name(client, source)["Net revenue (revised)"]
    assert client.get_snippet(revised)["display_name"] == "Net revenue (revised)"

    # 4. Deleting a page drops exactly its snippet.
    (wiki_copy / "metrics" / "refund-rate.md").unlink()
    report = run_sync()
    assert {k: v for k, v in report.counts.items() if v} == {"UNCHANGED": 14}
    assert report.run["dropped_count"] == 1
    assert len(_snippet_names(client, source)) == 14

    # 5. An empty run is rejected before it starts, preserving the last run.
    before = client.get_source(source)["latest_run"]
    for page in wiki_copy.rglob("*.md"):
        page.unlink()
    with pytest.raises(FailedSafeError) as error:
        run_sync()
    assert "run merged no items" in error.value.message
    assert client.get_source(source)["latest_run"] == before
    assert len(_snippet_names(client, source)) == 14

    # 6. A forced run drops the rest.
    report = run_sync(force=True)
    assert not any(report.counts.values())
    assert report.run["dropped_count"] == 14
    assert _snippet_names(client, source) == set()


@pytest.mark.knowledge_loop
def test_table_listing_matches_front_matter(uc_server, demo_catalog, fresh_source, wiki_copy):
    """For each demo table, the snippets listed under it are exactly the wiki
    docs whose front matter names that table."""
    client = uc_server.client
    source = fresh_source()
    assert not sync(client, source, MarkdownFolderConnector(wiki_copy, base_url=BASE_URL)).failures
    docs = read_documents(wiki_copy, [])
    for table in ("acme.sales.customers", "acme.sales.orders", "acme.sales.refunds"):
        expected = {doc.external_id for doc in docs if table in doc.front_matter.get("tables", [])}
        found = {
            s["external_id"]
            for s in client.list_snippets(filter=f'table = "{table}" AND source = "{source}"')
        }
        assert found == expected, table


@pytest.mark.knowledge_loop
def test_mcp_tools_end_to_end(uc_server, demo_catalog, wiki_copy, fresh_source):
    """Search the ontology endpoint and run read-only SQL against the demo catalog."""
    source = fresh_source()
    assert not sync(
        uc_server.client, source, MarkdownFolderConnector(wiki_copy, base_url=BASE_URL)
    ).failures
    search = _mcp_calls(
        uc_server.uri,
        None,
        [("search", "ontology_search", {"search_query": "net revenue", "max_results": 10})],
    )["search"]
    source_names = _snippet_names(uc_server.client, source)
    assert any(hit["id"] in source_names for hit in search["results"])
    questions = run_eval.load_questions(QUESTIONS_PATH)
    engine = SqlEngine(uc_server.client, "acme")
    try:
        gold = run_eval.gold_answers(questions, engine)
        result = _call(uc_server.client, engine, "run_sql", {"sql": questions[0].gold_sql})
        assert result["rows"][0][0] == pytest.approx(gold["q1"])
        assert "error" in _call(
            uc_server.client, engine, "run_sql", {"sql": "DROP TABLE acme.sales.orders"}
        )
        assert (
            _call(uc_server.client, engine, "describe_table", {"full_name": "acme.sales.orders"})[
                "full_name"
            ]
            == "acme.sales.orders"
        )
    finally:
        engine.close()


def _eval_lines(stdout: str) -> list[str]:
    """The report's one line per question, without the arm header."""
    return [line for line in stdout.splitlines() if re.match(r"q\d \w+\s+gold=", line)]


@pytest.mark.knowledge_loop
def test_eval_harness_without_a_model(uc_server, demo_catalog):
    """The gold backend scores 8/8, and the scripted naive replies miss every
    question: the harness works and every trap bites."""
    common = [sys.executable, "eval/run_eval.py", "--runs", "1", "--uri", uc_server.uri]
    gold = subprocess.run(
        [*common, "--backend", "gold", "--arm", "knowledge"],
        cwd=DEMO_DIR,
        capture_output=True,
        text=True,
        timeout=600,
    )
    assert gold.returncode == 0, gold.stderr[-2000:]
    lines = _eval_lines(gold.stdout)
    assert len(lines) == 8
    assert all(line.rsplit(None, 1)[1] == "correct" for line in lines)
    assert "mean per-run accuracy: 1.000" in gold.stdout

    naive = subprocess.run(
        [*common, "--backend", "scripted", "--replies", str(NAIVE_PATH), "--arm", "baseline"],
        cwd=DEMO_DIR,
        capture_output=True,
        text=True,
        timeout=600,
    )
    assert naive.returncode == 0, naive.stderr[-2000:]
    lines = _eval_lines(naive.stdout)
    assert len(lines) == 8
    assert all(line.rsplit(None, 1)[1] == "WRONG" for line in lines)
    assert "mean per-run accuracy: 0.000" in naive.stdout
    # Every trap bit on a run SQL, not on a failed run: the results JSON's
    # runs carry the failure reason, and a failed run would also be WRONG.
    written = next(
        line for line in naive.stdout.splitlines() if line.startswith("results written to ")
    )
    report = json.loads(Path(written.removeprefix("results written to ")).read_text())
    assert all(run.get("error") is None for record in report["questions"] for run in record["runs"])
