"""The snippet generator on a live server, over the fixture catalog ``acme_fixture``.

The generator reads a catalog's comments, views and metric views and writes LEARNED
snippets through a source of its own. These tests never touch ``acme``: the server also
holds the Acme demo, and the last test checks its snippets, sources and tags are as
they were. They run under the ``ontology`` marker, which ``run_demo.sh test all`` includes.
"""

from __future__ import annotations

import re
import subprocess

import load_generator_fixture as fixture
import pytest
from conftest import DEMO_DIR
from unitycatalog.knowledge.generators.catalog_metadata import generate_snippets, source_description

pytestmark = pytest.mark.ontology

RUN_DEMO = DEMO_DIR / "run_demo.sh"
FIXTURE_SOURCE = f"Catalog metadata: {fixture.CATALOG}"


@pytest.fixture(scope="module")
def fixture_catalog(uc_server, tmp_path_factory):
    fixture.load_generator_fixture(uc_server.client, tmp_path_factory.mktemp("generator-fixture"))
    return fixture.CATALOG


def _commented_columns(client) -> int:
    """Counts the commented columns of every asset in the catalog, straight from UC."""
    total = 0
    for schema in client.list_schemas(fixture.CATALOG):
        for listed in client.list_tables(fixture.CATALOG, schema["name"]):
            table = client.get_table(f"{fixture.CATALOG}.{schema['name']}.{listed['name']}")
            total += sum(1 for c in table["columns"] if (c.get("comment") or "").strip())
    return total


def _snippets(client, source: str) -> list[dict]:
    return list(client.list_snippets(f'source = "{source}"'))


def test_one_table_semantics_snippet_per_commented_column_then_all_unchanged(
    uc_server, fixture_catalog
):
    client = uc_server.client
    commented = _commented_columns(client)
    assert commented == fixture.commented_columns() > 0

    first = generate_snippets(fixture_catalog, uc_server.uri, client=client)
    snippets = _snippets(client, first.source)
    columns = [s for s in snippets if s["external_id"].startswith("column/")]
    assert len(columns) == commented
    assert all(s["display_name"] and s["body"] for s in columns)
    # Table-level comments are snippets of their own, counted apart.
    tables = [s for s in snippets if s["external_id"].startswith("table/")]
    # invoices, payments, the two views and the metric view; not audit_log.
    assert len(tables) == 5
    assert {k: v for k, v in first.counts.items() if v} == {"CREATED": len(snippets)}
    assert not first.failed

    second = generate_snippets(fixture_catalog, uc_server.uri, client=client)
    assert second.source == first.source
    assert {k: v for k, v in second.counts.items() if v} == {"UNCHANGED": len(snippets)}
    assert not second.failed
    assert len(_snippets(client, first.source)) == len(snippets)


def test_source_is_the_catalog_generator_source(uc_server, fixture_catalog):
    report = generate_snippets(fixture_catalog, uc_server.uri, client=uc_server.client)
    assert not report.failed
    source = uc_server.client.get_source(report.source)
    assert source["description"] == source_description(fixture.CATALOG)
    assert source["display_name"] == FIXTURE_SOURCE
    own = [s for s in uc_server.client.list_sources() if s["name"] == report.source]
    assert [s["description"] for s in own] == [source_description(fixture.CATALOG)]
    # A second run finds the same source by its description marker and makes no other.
    again = generate_snippets(fixture_catalog, uc_server.uri, client=uc_server.client)
    assert again.source == report.source
    assert not again.failed


def test_metric_view_measures_are_metric_definitions(uc_server, fixture_catalog):
    """The server's TableInfo carries a metric view's definition, so the measures are read."""
    metric = uc_server.client.get_table(f"{fixture.CATALOG}.{fixture.SCHEMA}.{fixture.METRIC_VIEW}")
    assert metric["table_type"] == "METRIC_VIEW"
    assert "measures:" in metric["view_definition"]
    report = generate_snippets(fixture_catalog, uc_server.uri, client=uc_server.client)
    assert not report.failed
    measures = [
        s
        for s in _snippets(uc_server.client, report.source)
        if s["external_id"].startswith("measure/")
    ]
    assert {s["external_id"].rsplit("/", 1)[-1] for s in measures} == set(fixture.MEASURES)
    for snippet in measures:
        name = snippet["external_id"].rsplit("/", 1)[-1]
        assert f"```sql\n{fixture.MEASURES[name][0]}\n```" in snippet["body"]
    invoices = f"{fixture.CATALOG}.{fixture.SCHEMA}.invoices"
    view = f"{fixture.CATALOG}.{fixture.SCHEMA}.{fixture.METRIC_VIEW}"
    for snippet in measures:
        links = {(l["category"], l["asset_id"]) for l in snippet["asset_links"]}
        assert links == {("SOURCE", view), ("RELATED_ASSETS", invoices)}


def test_view_snippets_relate_the_table_in_its_sql(uc_server, fixture_catalog):
    report = generate_snippets(fixture_catalog, uc_server.uri, client=uc_server.client)
    assert not report.failed
    view = f"{fixture.CATALOG}.{fixture.SCHEMA}.{fixture.VIEW}"
    snippets = list(uc_server.client.list_snippets(f'source = "{report.source}"'))
    for snippet in (s for s in snippets if s["external_id"].startswith(("table/", "column/"))):
        if view not in snippet["external_id"]:
            continue
        related = {
            l["asset_id"] for l in snippet["asset_links"] if l["category"] == "RELATED_ASSETS"
        }
        assert related == {f"{fixture.CATALOG}.{fixture.SCHEMA}.invoices"}


def test_generator_leaves_acme_alone(uc_server, demo_catalog, fixture_catalog):
    client = uc_server.client

    def acme_state():
        snippets = sorted(
            s["name"]
            for s in client.list_snippets()
            if any(link["asset_id"].startswith("acme.") for link in s.get("asset_links", []))
        )
        columns = {
            f"{table['name']}.{c['name']}": c.get("comment")
            for table in client.list_tables("acme", "sales")
            for c in client.get_table(f"acme.sales.{table['name']}")["columns"]
        }
        comments = {t["name"]: t.get("comment") for t in client.list_tables("acme", "sales")}
        return snippets, columns, comments

    before = acme_state()
    sources_before = {s["name"] for s in client.list_sources()}
    report = generate_snippets(fixture_catalog, uc_server.uri, client=client)
    assert not report.failed
    assert acme_state() == before
    assert {s["name"] for s in client.list_sources()} - sources_before <= {report.source}
    for snippet in _snippets(client, report.source):
        assert not any(l["asset_id"].startswith("acme.") for l in snippet["asset_links"])


def test_view_without_dependencies_gets_the_tables_its_sql_names(uc_server, fixture_catalog):
    view = uc_server.client.get_table(f"{fixture.CATALOG}.{fixture.SCHEMA}.{fixture.SQL_VIEW}")
    assert not (view.get("view_dependencies") or {}).get("dependencies")
    report = generate_snippets(fixture_catalog, uc_server.uri, client=uc_server.client)
    assert not report.failed
    name = f"{fixture.CATALOG}.{fixture.SCHEMA}.{fixture.SQL_VIEW}"
    snippet = next(
        s for s in _snippets(uc_server.client, report.source) if s["external_id"] == f"table/{name}"
    )
    related = {l["asset_id"] for l in snippet["asset_links"] if l["category"] == "RELATED_ASSETS"}
    assert related == {
        f"{fixture.CATALOG}.{fixture.SCHEMA}.payments",
        f"{fixture.CATALOG}.{fixture.SCHEMA}.invoices",
    }


def test_run_demo_refuses_acme():
    for name in ("acme", "ACME"):
        result = subprocess.run(
            [str(RUN_DEMO), "generate", "--catalog", name],
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert result.returncode == 2
        assert "refuses the acme catalog" in result.stderr
        assert not result.stdout


def test_up_sync_and_eval_never_run_the_generator():
    script = RUN_DEMO.read_text()
    functions = dict(re.findall(r"^(cmd_\w+)\(\) \{\n(.*?)^\}", script, re.S | re.M))
    for name in ("cmd_up", "cmd_load", "cmd_sync", "cmd_eval", "cmd_showcase", "cmd_test"):
        for marker in (
            "cmd_generate",
            "catalog_metadata",
            "load_generator_fixture",
            "acme_fixture",
        ):
            assert marker not in functions[name], (name, marker)
