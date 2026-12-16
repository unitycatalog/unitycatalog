"""Tests for the catalog metadata snippet generator, using httpx.MockTransport only."""

import json

import httpx
import pytest

from unitycatalog.knowledge.client import KnowledgeClient
from unitycatalog.knowledge.connectors.framework import FailedSafeError
from unitycatalog.knowledge.errors import KnowledgeApiError
from unitycatalog.knowledge.generators import catalog_metadata
from unitycatalog.knowledge.generators.catalog_metadata import (
    RefusedCatalogError,
    RefusedSourceError,
    generate_snippets,
    main,
    make_resolver,
    read_catalog,
    to_snippet_items,
)

URI = "http://gen.test"
UC = "/api/2.1/unity-catalog"
KNOWLEDGE = f"{UC}/knowledge"
SOURCE = "sources/gen"
CATALOG = "acme_fixture"
OWN_NAME = f"Catalog metadata: {CATALOG}"
OWN_MARKER = f"catalog_metadata catalog={CATALOG}. Snippets generated from that catalog's metadata."
OTHER_MARKER = (
    "catalog_metadata catalog=acme_enterprise. Snippets generated from that catalog's metadata."
)


def column(name, comment=None, type_text="STRING", metadata=None):
    type_json = {"name": name, "type": "string", "nullable": True, "metadata": metadata or {}}
    info = {"name": name, "type_text": type_text, "type_json": json.dumps(type_json)}
    if comment is not None:
        info["comment"] = comment
    return info


def table(name, *, comment=None, columns=(), table_type="EXTERNAL", schema="finance", **extra):
    info = {
        "name": name,
        "catalog_name": CATALOG,
        "schema_name": schema,
        "table_type": table_type,
        "columns": list(columns),
        "updated_at": 1790000000000,
    }
    if comment is not None:
        info["comment"] = comment
    return {**info, **extra}


def deps(*names):
    return {"dependencies": [{"table": {"table_full_name": name}} for name in names]}


def dep_functions(*names):
    return {"dependencies": [{"function": {"function_full_name": name}} for name in names]}


INVOICES = table(
    "invoices",
    comment="One row per invoice",
    columns=[column("id", "Invoice key"), column("status", "OPEN, PAID or VOID"), column("note")],
)
PLAIN = table("plain", columns=[column("x")])
BIG_VIEW = table(
    "big_invoices",
    comment="Invoices over a threshold",
    table_type="VIEW",
    columns=[column("id", "Invoice key")],
    view_definition="SELECT id FROM acme_fixture.finance.invoices WHERE amount > 100",
    view_dependencies=deps("acme_fixture.finance.invoices"),
)
METRIC_YAML = """version: "0.1"
source: acme_fixture.finance.invoices
dimensions:
  - name: status
    expr: status
measures:
  - name: invoice_count
    expr: count(*)
    comment: Invoices issued
  - name: open_invoices
    expr: "count(*) FILTER (WHERE status = 'OPEN')"
"""
MEASURE = {"metric_view.type": "measure"}
METRIC = table(
    "invoice_metrics",
    comment="Invoice measures",
    table_type="METRIC_VIEW",
    columns=[
        column("status", None, metadata={"metric_view.type": "dimension"}),
        column(
            "invoice_count",
            "Invoices issued",
            "BIGINT",
            {**MEASURE, "metric_view.expr": "count(*)"},
        ),
        column("open_invoices", None, "BIGINT", {**MEASURE, "metric_view.expr": "count(*) o"}),
    ],
    view_definition=METRIC_YAML,
    view_dependencies=deps("acme_fixture.finance.invoices"),
)
ALL = [INVOICES, PLAIN, BIG_VIEW, METRIC]


class FakeServer:
    """Serves one catalog and a knowledge source; records the merged items."""

    def __init__(
        self,
        tables=ALL,
        *,
        existing_sources=(),
        in_list=True,
        unchanged=False,
        list_definitions=False,
        fail_ids=(),
        finish=(200, {"run_id": "1", "state": "FINISHED"}),
        other_tables=(),
        source_exists=True,
        source_record=None,
    ):
        self.source_exists = source_exists  # False: GET sources/gen answers 404
        self.source_record = {
            "display_name": OWN_NAME,
            "description": OWN_MARKER,
            "max_merge_items": 100,
            **(source_record or {}),
        }
        self.other_tables = set(other_tables)  # exact names served from other catalogs
        self.raw_paths: list[str] = []
        self.tables = {t["name"]: t for t in tables}
        self.in_list = in_list
        self.list_definitions = list_definitions
        self.fail_ids = set(fail_ids)
        self.finish = finish
        self.unchanged = unchanged
        self.sources = list(existing_sources)
        self.merges: list[list[dict]] = []
        self.created_sources: list[dict] = []
        self.table_gets: list[str] = []
        self.finishes = 0
        self.writes: list[str] = []

    def client(self) -> KnowledgeClient:
        return KnowledgeClient(URI, transport=httpx.MockTransport(self))

    def __call__(self, request: httpx.Request) -> httpx.Response:
        path, method = request.url.path, request.method
        self.raw_paths.append(request.url.raw_path.decode())
        if method != "GET":
            self.writes.append(f"{method} {path}")
        if method == "GET" and path == f"{UC}/schemas":
            return httpx.Response(200, json={"schemas": [{"name": "finance"}]})
        if method == "GET" and path == f"{UC}/tables":
            listed = [dict(t) for t in self.tables.values()]
            if not self.in_list:
                for entry in listed:
                    del entry["columns"]
            if not self.list_definitions:
                for entry in listed:
                    entry.pop("view_definition", None)
            return httpx.Response(200, json={"tables": listed})
        if method == "GET" and path.removeprefix(f"{UC}/tables/") in self.other_tables:
            return httpx.Response(200, json={"name": "x"})
        if method == "GET" and path.startswith(f"{UC}/tables/"):
            name = path.rsplit(".", 1)[1]
            self.table_gets.append(name)
            if path.split("/")[-1].split(".")[0] != CATALOG or name not in self.tables:
                return httpx.Response(404, json={"error_code": "NOT_FOUND", "message": path})
            return httpx.Response(200, json=self.tables[name])
        if method == "GET" and path.startswith(f"{UC}/functions/"):
            return httpx.Response(404, json={"error_code": "NOT_FOUND", "message": path})
        if method == "GET" and path == f"{KNOWLEDGE}/{SOURCE}":
            if not self.source_exists:
                return httpx.Response(404, json={"error_code": "NOT_FOUND", "message": path})
            return httpx.Response(200, json={"name": SOURCE, **self.source_record})
        if method == "GET" and path == f"{KNOWLEDGE}/sources":
            return httpx.Response(200, json={"sources": self.sources})
        if method == "POST" and path == f"{KNOWLEDGE}/sources":
            body = json.loads(request.read())
            self.created_sources.append(body)
            return httpx.Response(200, json={"name": SOURCE, **body, "max_merge_items": 100})
        if method == "POST" and path == f"{KNOWLEDGE}/{SOURCE}/runs":
            return httpx.Response(200, json={"run_id": "1", "state": "RUNNING"})
        if method == "POST" and path == f"{KNOWLEDGE}/{SOURCE}/merge":
            items = json.loads(request.read())["items"]
            self.merges.append(items)
            outcome = "UNCHANGED" if self.unchanged else "CREATED"
            results = [{"external_id": i["external_id"], "outcome": outcome} for i in items]
            for result in results:
                if result["external_id"] in self.fail_ids:
                    result.update(
                        outcome="FAILED", error_code="INVALID_ARGUMENT", message="bad link"
                    )
            return httpx.Response(200, json={"results": results})
        if method == "POST" and path == f"{KNOWLEDGE}/{SOURCE}/runs/1/finish":
            self.finishes += 1
            return httpx.Response(self.finish[0], json=self.finish[1])
        return httpx.Response(404, json={"error_code": "NOT_FOUND", "message": path})

    @property
    def items(self) -> dict[str, dict]:
        return {item["external_id"]: item for batch in self.merges for item in batch}


def items_of(info):
    return {item.external_id: item for item in to_snippet_items(info)[0]}


def sql_of(body: str) -> str:
    """The expression inside a body's fenced sql code block."""
    start = body.index("```sql\n") + len("```sql\n")
    return body[start : body.index("\n```", start)]


def test_one_snippet_per_commented_column():
    items = items_of(INVOICES)
    columns = [item for external_id, item in items.items() if external_id.startswith("column/")]
    assert sorted(item.external_id for item in columns) == [
        f"column/{CATALOG}.finance.invoices/id",
        f"column/{CATALOG}.finance.invoices/status",
    ]


def test_table_comment_is_its_own_snippet_not_a_column_one():
    item = items_of(INVOICES)[f"table/{CATALOG}.finance.invoices"]
    assert item.body == "One row per invoice"
    assert item.display_name == "invoices table"


def test_column_snippet_body_and_links():
    item = items_of(INVOICES)[f"column/{CATALOG}.finance.invoices/status"]
    assert item.asset_links == [
        {
            "category": "SOURCE",
            "asset_type": "ASSET_TYPE_UC_TABLE",
            "asset_id": f"{CATALOG}.finance.invoices",
        }
    ]
    assert item.body.startswith("OPEN, PAID or VOID")
    assert "type STRING" in item.body
    assert item.source_update_time == "2026-09-21T14:13:20Z"


def test_uncommented_table_makes_no_snippet():
    assert to_snippet_items(PLAIN) == ([], [])
    blank = table("blank", comment="   ", columns=[column("x", "  ")])
    assert to_snippet_items(blank) == ([], [])


def test_view_snippets_relate_the_tables_its_sql_names():
    items = items_of(BIG_VIEW)
    assert set(items) == {
        f"table/{CATALOG}.finance.big_invoices",
        f"column/{CATALOG}.finance.big_invoices/id",
    }
    for item in items.values():
        categories = {(link["category"], link["asset_id"]) for link in item.asset_links}
        assert categories == {
            ("SOURCE", f"{CATALOG}.finance.big_invoices"),
            ("RELATED_ASSETS", f"{CATALOG}.finance.invoices"),
        }


def test_function_dependency_is_reported_not_linked():
    view = table(
        "v",
        comment="c",
        table_type="VIEW",
        view_dependencies=dep_functions(f"{CATALOG}.finance.fx"),
    )
    (item,), skipped = to_snippet_items(view)
    assert item.asset_links == [
        {
            "category": "SOURCE",
            "asset_type": "ASSET_TYPE_UC_TABLE",
            "asset_id": f"{CATALOG}.finance.v",
        }
    ]
    assert skipped == [
        (
            f"{CATALOG}.finance.v",
            f"related function {CATALOG}.finance.fx cannot be linked: "
            "snippet links take tables only",
        )
    ]


def test_metric_view_measures_become_snippets_with_fenced_sql():
    items = items_of(METRIC)
    measures = {
        external_id: item
        for external_id, item in items.items()
        if external_id.startswith("measure/")
    }
    assert sorted(measures) == [
        f"measure/{CATALOG}.finance.invoice_metrics/invoice_count",
        f"measure/{CATALOG}.finance.invoice_metrics/open_invoices",
    ]
    count = measures[f"measure/{CATALOG}.finance.invoice_metrics/invoice_count"]
    assert count.display_name == "invoice_count (invoice_metrics)"
    assert "Invoices issued" in count.body
    assert sql_of(count.body) == "count(*)"
    assert count.asset_links == [
        {
            "category": "SOURCE",
            "asset_type": "ASSET_TYPE_UC_TABLE",
            "asset_id": f"{CATALOG}.finance.invoice_metrics",
        },
        {
            "category": "RELATED_ASSETS",
            "asset_type": "ASSET_TYPE_UC_TABLE",
            "asset_id": f"{CATALOG}.finance.invoices",
        },
    ]


def test_measures_fall_back_to_the_yaml_definition():
    bare = {**METRIC, "columns": [column("status"), column("invoice_count")]}
    measures = items_of(bare)
    assert (
        sql_of(measures[f"measure/{CATALOG}.finance.invoice_metrics/invoice_count"].body)
        == "count(*)"
    )
    assert (
        sql_of(measures[f"measure/{CATALOG}.finance.invoice_metrics/open_invoices"].body)
        == "count(*) FILTER (WHERE status = 'OPEN')"
    )
    assert measures[f"measure/{CATALOG}.finance.invoice_metrics/invoice_count"].body.startswith(
        "Invoices issued"
    )


def test_metric_view_source_in_yaml_is_related_even_without_dependencies():
    metric = {**METRIC, "view_dependencies": None}
    item = items_of(metric)[f"measure/{CATALOG}.finance.invoice_metrics/invoice_count"]
    assert [link["asset_id"] for link in item.asset_links[1:]] == [f"{CATALOG}.finance.invoices"]


def test_metric_view_without_measures_is_reported():
    empty = {**METRIC, "columns": [column("status")], "view_definition": "version: '0.1'"}
    items, skipped = to_snippet_items(empty)
    assert not [item for item in items if item.external_id.startswith("measure/")]
    assert skipped == [
        (
            f"{CATALOG}.finance.invoice_metrics",
            "metric view with no measures found in its definition",
        )
    ]


def test_display_name_is_cut_to_200_utf16_units():
    long = table("t", comment="c", columns=[column("c" * 300, "x")])
    for item in to_snippet_items(long)[0]:
        assert len(item.display_name.encode("utf-16-le")) // 2 <= 200


def test_read_catalog_fetches_views_and_tables_without_columns():
    server = FakeServer(in_list=False)
    tables = read_catalog(server.client(), CATALOG)
    assert [t["name"] for t in tables] == ["big_invoices", "invoice_metrics", "invoices", "plain"]
    assert sorted(server.table_gets) == ["big_invoices", "invoice_metrics", "invoices", "plain"]
    server = FakeServer()
    read_catalog(server.client(), CATALOG)
    assert sorted(server.table_gets) == ["big_invoices", "invoice_metrics"]


def test_generate_creates_its_own_source_and_merges_every_snippet():
    server = FakeServer()
    report = generate_snippets(CATALOG, URI, client=server.client())
    assert server.created_sources == [{"display_name": OWN_NAME, "description": OWN_MARKER}]
    assert report.source == SOURCE
    assert report.scopes == {"table": 3, "column": 4, "measure": 2}
    assert report.counts["CREATED"] == 9
    assert len(server.items) == 9
    assert server.finishes == 1


def test_generate_reuses_an_existing_source_by_its_marker():
    existing = [{"name": SOURCE, "display_name": OWN_NAME, "description": OWN_MARKER}]
    server = FakeServer(existing_sources=existing, unchanged=True)
    report = generate_snippets(CATALOG, URI, client=server.client())
    assert server.created_sources == []
    assert report.source == SOURCE
    assert report.counts["UNCHANGED"] == 9


def test_second_run_sends_identical_items():
    first, second = FakeServer(), FakeServer()
    generate_snippets(CATALOG, URI, client=first.client())
    generate_snippets(CATALOG, URI, client=second.client())
    assert first.items == second.items


def test_merged_items_carry_the_new_snippet_shape():
    server = FakeServer()
    generate_snippets(CATALOG, URI, client=server.client())
    item = server.items[f"column/{CATALOG}.finance.invoices/status"]
    assert set(item) == {"external_id", "source_update_time", "snippet"}
    assert set(item["snippet"]) == {"display_name", "body", "asset_links"}


def test_dry_run_reads_the_catalog_and_writes_nothing():
    server = FakeServer()
    report = generate_snippets(CATALOG, URI, dry_run=True, client=server.client())
    assert report.scopes == {"table": 3, "column": 4, "measure": 2}
    assert report.counts == {} and report.source is None
    assert server.writes == []


def test_main_prints_outcomes(capsys, monkeypatch):
    server = FakeServer(
        unchanged=True,
        existing_sources=[{"name": SOURCE, "display_name": OWN_NAME, "description": OWN_MARKER}],
    )
    monkeypatch.setattr(catalog_metadata, "KnowledgeClient", lambda *a, **k: server.client())
    code = main(["--catalog", CATALOG, "--uri", URI])
    out = capsys.readouterr().out.splitlines()
    assert code == 0
    assert out == ["UNCHANGED 9", "snippets table=3 column=4 measure=2"]


def test_main_reports_api_errors(capsys, monkeypatch):
    def refuse(request):
        return httpx.Response(404, json={"error_code": "NOT_FOUND", "message": "no catalog"})

    client = KnowledgeClient(URI, transport=httpx.MockTransport(refuse))
    monkeypatch.setattr(catalog_metadata, "KnowledgeClient", lambda *a, **k: client)
    assert main(["--catalog", "nope", "--uri", URI]) == 1
    assert "error:" in capsys.readouterr().err


def test_api_error_propagates():
    def refuse(request):
        return httpx.Response(403, json={"error_code": "PERMISSION_DENIED", "message": "no"})

    client = KnowledgeClient(URI, transport=httpx.MockTransport(refuse))
    with pytest.raises(KnowledgeApiError):
        generate_snippets(CATALOG, URI, client=client)


# The YAML fallback reads only what it can read.


def yaml_measures(body: str):
    metric = {
        **METRIC,
        "columns": [column("status")],
        "view_definition": "version: '0.1'\nsource: acme_fixture.finance.invoices\nmeasures:\n"
        + body,
    }
    items, skipped = to_snippet_items(metric)
    measures = {
        item.external_id.rsplit("/", 1)[1]: sql_of(item.body)
        for item in items
        if item.external_id.startswith("measure/")
    }
    return measures, dict(skipped)


@pytest.mark.parametrize("marker", ["|", ">", "|-", ">-", "|+", ">+", "| # long"])
def test_yaml_block_scalar_expression_is_skipped_not_emitted(marker):
    body = f"  - name: big\n    expr: {marker}\n      sum(a)\n      + sum(b)\n  - name: ok\n    expr: count(*)\n"
    measures, skipped = yaml_measures(body)
    assert measures == {"ok": "count(*)"}
    reason = skipped[f"measure/{CATALOG}.finance.invoice_metrics/big"]
    assert "block scalar" in reason


def test_yaml_nested_name_does_not_rename_the_measure():
    body = (
        "  - name: revenue\n    expr: sum(x)\n    format:\n      type: currency\n"
        "      name: usd\n    comment: Revenue\n"
        "  - name: units\n    expr: sum(u)\n    format: {type: number, name: plain}\n"
    )
    measures, skipped = yaml_measures(body)
    assert measures == {"revenue": "sum(x)", "units": "sum(u)"}
    assert skipped == {}


def test_yaml_comment_after_a_nested_list_is_kept():
    body = (
        "  - name: rolling\n    expr: sum(x)\n    window:\n      - order: day\n"
        "        range: trailing 7 day\n    comment: Seven day total\n"
    )
    metric = {**METRIC, "columns": [], "view_definition": "measures:\n" + body}
    (item,) = [
        item for item in to_snippet_items(metric)[0] if item.external_id.startswith("measure/")
    ]
    assert item.body.startswith("Seven day total")
    assert sql_of(item.body) == "sum(x)"


def test_yaml_inline_comments_are_stripped_from_unquoted_values_only():
    body = (
        "  - name: a # the name\n    expr: sum(x) # total\n"
        "  - name: b\n    expr: 'count(*) # kept'\n"
        '  - name: c\n    expr: "max(y)" # cut\n'
        "  - name: d\n    expr: a#b\n"
    )
    measures, _ = yaml_measures(body)
    assert measures == {
        "a": "sum(x)",
        "b": "count(*) # kept",
        "c": "max(y)",
        "d": "a#b",
    }


def test_yaml_comment_and_blank_lines_do_not_end_the_section():
    body = "  - name: a\n    expr: sum(x)\n\n# a note at column 0\n  - name: b\n    expr: sum(y)\n"
    measures, _ = yaml_measures(body)
    assert measures == {"a": "sum(x)", "b": "sum(y)"}


def test_yaml_section_ends_at_the_next_top_level_key():
    body = "  - name: a\n    expr: sum(x)\nfilter: status = 'OPEN'\n  - name: late\n    expr: 1\n"
    measures, _ = yaml_measures(body)
    assert measures == {"a": "sum(x)"}


def test_yaml_list_items_at_column_zero():
    measures, _ = yaml_measures("- name: a\n  expr: sum(x)\n- name: b\n  expr: sum(y)\n")
    assert measures == {"a": "sum(x)", "b": "sum(y)"}


def test_yaml_measure_without_expr_is_reported():
    measures, skipped = yaml_measures("  - name: a\n    comment: nothing\n")
    assert measures == {}
    assert "no expr" in skipped[f"measure/{CATALOG}.finance.invoice_metrics/a"]


def test_yaml_fills_in_measures_the_metadata_lacks():
    metric = {
        **METRIC,
        "columns": [column("status"), column("invoice_count", None, "BIGINT", MEASURE)],
        "view_definition": METRIC_YAML,
    }
    names = {
        item.external_id.rsplit("/", 1)[1]
        for item in to_snippet_items(metric)[0]
        if item.external_id.startswith("measure/")
    }
    assert names == {"invoice_count", "open_invoices"}


# Tables named in a plain view's SQL.


def known(*names):
    wanted = set(names)
    return lambda asset_type, name: name in wanted


def related(info, resolve):
    (item, *_) = to_snippet_items(info, resolve)[0]
    return [link["asset_id"] for link in item.asset_links if link["category"] == "RELATED_ASSETS"]


def sql_view(sql, **extra):
    return table("v", comment="c", table_type="VIEW", view_definition=sql, **extra)


def test_view_without_dependencies_relates_the_tables_its_sql_names():
    view = sql_view(
        "WITH recent AS (SELECT * FROM finance.invoices) "
        "SELECT * FROM recent r JOIN `acme_fixture`.`finance`.`payments` p ON r.id = p.id "
        "JOIN other_catalog.x.y z ON 1 = 1 -- FROM finance.ghost\n"
        "WHERE EXISTS (SELECT 1 FROM ledger_unknown.t)",
        view_dependencies=None,
    )
    resolve = known(f"{CATALOG}.finance.invoices", f"{CATALOG}.finance.payments")
    assert related(view, resolve) == [
        f"{CATALOG}.finance.invoices",
        f"{CATALOG}.finance.payments",
    ]


def test_sql_names_keep_only_what_resolves_and_need_a_resolver():
    view = sql_view("SELECT * FROM finance.invoices", view_dependencies={"dependencies": []})
    assert related(view, known()) == []
    assert related(view, None) == []


def test_declared_dependencies_win_over_the_sql():
    view = sql_view(
        "SELECT * FROM finance.payments", view_dependencies=deps(f"{CATALOG}.finance.invoices")
    )
    resolve = known(f"{CATALOG}.finance.invoices", f"{CATALOG}.finance.payments")
    assert related(view, resolve) == [f"{CATALOG}.finance.invoices"]


def test_generate_resolves_sql_tables_against_the_catalog_listing():
    view = sql_view(
        f"SELECT id FROM {CATALOG}.finance.invoices JOIN finance.ghost ON 1 = 1",
        view_dependencies=None,
        schema_name="finance",
    )
    server = FakeServer([INVOICES, view])
    generate_snippets(CATALOG, URI, client=server.client())
    links = server.items[f"table/{CATALOG}.finance.v"]["snippet"]["asset_links"]
    assert [link["asset_id"] for link in links if link["category"] == "RELATED_ASSETS"] == [
        f"{CATALOG}.finance.invoices"
    ]


# Dependencies that cannot be read.


def test_unreadable_dependency_is_dropped_and_reported():
    view = {**BIG_VIEW, "view_dependencies": deps(f"{CATALOG}.finance.invoices", "other.s.gone")}
    server = FakeServer([INVOICES, view])
    resolve = make_resolver(server.client(), CATALOG, [INVOICES, view])
    items, skipped = to_snippet_items(view, resolve)
    assert [link["asset_id"] for link in items[0].asset_links[1:]] == [
        f"{CATALOG}.finance.invoices"
    ]
    assert skipped == [
        (f"{CATALOG}.finance.big_invoices", "related other.s.gone cannot be read: link dropped")
    ]
    assert resolve("ASSET_TYPE_UC_FUNCTION", "other.s.fn") is False


def test_dropped_catalog_table_is_unreadable_without_a_request():
    server = FakeServer([INVOICES])
    resolve = make_resolver(server.client(), CATALOG, [INVOICES])
    assert resolve("ASSET_TYPE_UC_TABLE", f"{CATALOG}.finance.dropped") is False
    assert server.table_gets == []


def test_failed_results_are_reported_and_printed(capsys, monkeypatch):
    existing = [{"name": SOURCE, "display_name": OWN_NAME, "description": OWN_MARKER}]
    bad = f"table/{CATALOG}.finance.invoices"
    server = FakeServer(existing_sources=existing, fail_ids=[bad])
    report = generate_snippets(CATALOG, URI, client=server.client())
    assert report.failed == [(bad, "INVALID_ARGUMENT bad link")]
    monkeypatch.setattr(catalog_metadata, "KnowledgeClient", lambda *a, **k: server.client())
    assert main(["--catalog", CATALOG, "--uri", URI]) == 1
    assert f"failed {bad}: INVALID_ARGUMENT bad link" in capsys.readouterr().err


# The YAML source name.


def test_yaml_source_is_lowercased_and_matched_with_the_declared_dependency():
    definition = METRIC_YAML.replace(
        "acme_fixture.finance.invoices", "ACME_Fixture.Finance.Invoices"
    )
    metric = {**METRIC, "view_definition": definition}
    item = items_of(metric)[f"measure/{CATALOG}.finance.invoice_metrics/invoice_count"]
    assert [link["asset_id"] for link in item.asset_links[1:]] == [f"{CATALOG}.finance.invoices"]
    metric = {**metric, "view_dependencies": None}
    item = items_of(metric)[f"measure/{CATALOG}.finance.invoice_metrics/invoice_count"]
    assert [link["asset_id"] for link in item.asset_links[1:]] == [f"{CATALOG}.finance.invoices"]


# Fail-safe.


def test_fail_safe_refusal_is_raised_and_exits_2(capsys, monkeypatch):
    # The server's real form: 400 FAILED_PRECONDITION with a message that
    # starts "Finishing would drop".
    refusal = {"error_code": "FAILED_PRECONDITION", "message": "Finishing would drop 9 of 10"}
    existing = [{"name": SOURCE, "display_name": OWN_NAME, "description": OWN_MARKER}]
    server = FakeServer(existing_sources=existing, finish=(400, refusal))
    with pytest.raises(FailedSafeError):
        generate_snippets(CATALOG, URI, client=server.client())
    monkeypatch.setattr(catalog_metadata, "KnowledgeClient", lambda *a, **k: server.client())
    assert main(["--catalog", CATALOG, "--uri", URI]) == 2
    assert capsys.readouterr().out == "FAILED_SAFE: Finishing would drop 9 of 10\n"


def test_other_finish_errors_stay_api_errors():
    existing = [{"name": SOURCE, "display_name": OWN_NAME, "description": OWN_MARKER}]
    other = {"error_code": "FAILED_PRECONDITION", "message": "run expired"}
    server = FakeServer(existing_sources=existing, finish=(400, other))
    with pytest.raises(KnowledgeApiError) as error:
        generate_snippets(CATALOG, URI, client=server.client())
    assert not isinstance(error.value, FailedSafeError)


# No extra GET when the listing is complete.


def test_listing_with_definitions_needs_no_table_gets():
    server = FakeServer(list_definitions=True)
    tables = read_catalog(server.client(), CATALOG)
    assert server.table_gets == []
    assert tables[1]["view_definition"] == METRIC_YAML


# An explicit source.


def test_explicit_source_is_used_without_listing_or_creating_sources():
    server = FakeServer()
    report = generate_snippets(CATALOG, URI, source=SOURCE, client=server.client())
    assert report.source == SOURCE and server.created_sources == []
    assert report.counts["CREATED"] == 9


def test_main_passes_the_source_option(capsys, monkeypatch):
    server = FakeServer(unchanged=True)
    monkeypatch.setattr(catalog_metadata, "KnowledgeClient", lambda *a, **k: server.client())
    assert main(["--catalog", CATALOG, "--source", SOURCE]) == 0
    assert server.created_sources == []


# The source guard: --source must be this catalog's own generator source.


def _run_or_merge(server):
    return [w for w in server.writes if "/runs" in w or "/merge" in w]


def test_unknown_source_is_refused_with_a_clear_error(capsys, monkeypatch):
    server = FakeServer(source_exists=False)
    with pytest.raises(RefusedSourceError, match="does not exist"):
        generate_snippets(CATALOG, URI, source=SOURCE, client=server.client())
    monkeypatch.setattr(catalog_metadata, "KnowledgeClient", lambda *a, **k: server.client())
    assert main(["--catalog", CATALOG, "--source", SOURCE]) == 2
    assert "does not exist" in capsys.readouterr().err
    assert server.writes == []


REFUSAL_CASES = {
    "unknown": {"source_exists": False},
    "other_catalog": {
        "source_record": {
            "display_name": "Catalog metadata: acme_enterprise",
            "description": OTHER_MARKER,
        }
    },
    "other_producer": {"source_record": {"display_name": "Nightly lineage", "description": "x"}},
}


def run_main(server, monkeypatch, capsys, *args):
    monkeypatch.setattr(catalog_metadata, "KnowledgeClient", lambda *a, **k: server.client())
    code = main(["--catalog", CATALOG, "--source", SOURCE, *args])
    captured = capsys.readouterr()
    return code, captured.out, captured.err


@pytest.mark.parametrize("case", sorted(REFUSAL_CASES))
def test_dry_run_refuses_what_the_real_run_refuses(case, capsys, monkeypatch):
    real = FakeServer(**REFUSAL_CASES[case])
    real_code, _, real_err = run_main(real, monkeypatch, capsys)
    dry = FakeServer(**REFUSAL_CASES[case])
    dry_code, _, dry_err = run_main(dry, monkeypatch, capsys, "--dry-run")
    assert real_code == dry_code == 2
    assert real_err == dry_err and "error:" in dry_err and SOURCE in dry_err
    assert dry.writes == []
    assert not [p for p in dry.raw_paths if "/schemas" in p or "/tables" in p]
    with pytest.raises(RefusedSourceError):
        generate_snippets(CATALOG, URI, source=SOURCE, dry_run=True, client=dry.client())


def test_dry_run_refuses_acme_before_any_request(capsys, monkeypatch):
    server = FakeServer()
    monkeypatch.setattr(catalog_metadata, "KnowledgeClient", lambda *a, **k: server.client())
    assert main(["--catalog", "acme", "--source", SOURCE, "--dry-run"]) == 2
    assert "refuses" in capsys.readouterr().err
    assert server.raw_paths == []


def test_dry_run_with_another_catalogs_source_reads_no_catalog_and_writes_nothing(
    capsys, monkeypatch
):
    server = FakeServer(**REFUSAL_CASES["other_catalog"])
    code, _, err = run_main(server, monkeypatch, capsys, "--dry-run")
    assert code == 2 and "catalog acme_enterprise" in err
    assert server.writes == [] and server.table_gets == []
    assert server.raw_paths == [f"{KNOWLEDGE}/{SOURCE}"]


def test_dry_run_with_the_catalogs_own_source_is_accepted_and_writes_nothing(capsys, monkeypatch):
    server = FakeServer(source_record={"description": OWN_MARKER})
    code, out, _ = run_main(server, monkeypatch, capsys, "--dry-run")
    lines = out.splitlines()
    assert code == 0
    # A dry run prints every snippet, then the scope summary.
    assert lines[0].startswith(f"table/{CATALOG}.finance.")
    assert "\t" in lines[0]
    assert lines[-1] == "snippets table=3 column=4 measure=2"
    assert len(lines) == 10
    assert server.writes == [] and server.merges == []


def test_dry_run_without_a_source_sends_no_writes_and_creates_no_source():
    server = FakeServer()
    report = generate_snippets(CATALOG, URI, dry_run=True, client=server.client())
    assert report.source is None and report.counts == {}
    assert server.writes == [] and server.created_sources == []
    assert not [p for p in server.raw_paths if "/knowledge/" in p]


def refused_source(record, capsys, monkeypatch):
    server = FakeServer(source_record=record)
    with pytest.raises(RefusedSourceError) as error:
        generate_snippets(CATALOG, URI, source=SOURCE, client=server.client())
    assert server.writes == [] and server.table_gets == []
    assert not [p for p in server.raw_paths if "/schemas" in p or "/tables" in p]
    monkeypatch.setattr(catalog_metadata, "KnowledgeClient", lambda *a, **k: server.client())
    assert main(["--catalog", CATALOG, "--source", SOURCE, "--force"]) == 2
    assert SOURCE in capsys.readouterr().err
    assert server.writes == [] and server.merges == []
    return str(error.value)


def test_another_catalogs_generator_source_is_refused(capsys, monkeypatch):
    message = refused_source(
        {"display_name": "Catalog metadata: acme_enterprise", "description": OTHER_MARKER},
        capsys,
        monkeypatch,
    )
    assert SOURCE in message and "catalog acme_enterprise" in message


def test_a_renamed_copy_of_another_catalogs_source_is_still_refused(capsys, monkeypatch):
    # The display name alone doesn't make it ours: the marker names another catalog.
    message = refused_source({"description": OTHER_MARKER}, capsys, monkeypatch)
    assert "catalog acme_enterprise" in message


def test_a_source_of_another_producer_is_refused(capsys, monkeypatch):
    message = refused_source(
        {"display_name": "Nightly lineage", "description": "Lineage hints"}, capsys, monkeypatch
    )
    assert "another producer" in message and "Nightly lineage" in message


def test_a_default_named_source_with_a_foreign_description_is_refused(capsys, monkeypatch):
    refused_source({"description": "Somebody else's"}, capsys, monkeypatch)


def test_own_source_with_the_marker_is_accepted():
    server = FakeServer(source_record={"description": OWN_MARKER})
    report = generate_snippets(CATALOG, URI, source=SOURCE, client=server.client())
    assert report.source == SOURCE and report.counts["CREATED"] == 9


def test_created_source_carries_the_marker_and_is_found_again():
    server = FakeServer()
    generate_snippets(CATALOG, URI, client=server.client())
    (body,) = server.created_sources
    assert body == {"display_name": OWN_NAME, "description": OWN_MARKER}
    created = {"name": SOURCE, "description": OWN_MARKER}
    again = FakeServer(existing_sources=[created], unchanged=True)
    report = generate_snippets(CATALOG, URI, client=again.client())
    assert again.created_sources == [] and report.source == SOURCE


def test_other_catalogs_source_is_not_picked_by_default_lookup():
    other = {
        "name": "sources/other",
        "display_name": "Catalog metadata: acme_enterprise",
        "description": OTHER_MARKER,
    }
    server = FakeServer(existing_sources=[other])
    generate_snippets(CATALOG, URI, client=server.client())
    assert len(server.created_sources) == 1


def test_source_catalog_marker_parsing():
    assert catalog_metadata.source_catalog({"description": OWN_MARKER}) == CATALOG
    assert catalog_metadata.source_catalog({"description": "catalog_metadata catalog=x"}) is None
    assert catalog_metadata.source_catalog({}) is None


# acme.


@pytest.mark.parametrize("name", ["acme", "ACME", " Acme "])
def test_acme_is_refused(name, capsys):
    server = FakeServer()
    with pytest.raises(RefusedCatalogError):
        generate_snippets(name, URI, client=server.client())
    assert main(["--catalog", name]) == 2
    assert "refuses" in capsys.readouterr().err
    assert server.writes == [] and server.table_gets == []


def test_acme_prefixed_catalogs_are_allowed():
    for name in ("acme_enterprise", "acme_fixture", "myacme"):
        catalog_metadata.check_catalog(name)


def test_commented_measure_column_has_a_column_and_a_measure_snippet():
    items = items_of(METRIC)
    base = f"{CATALOG}.finance.invoice_metrics"
    assert f"column/{base}/invoice_count" in items
    assert f"measure/{base}/invoice_count" in items


@pytest.mark.parametrize(
    ("info", "display_name"),
    [
        (INVOICES, "invoices table"),
        (BIG_VIEW, "big_invoices view"),
        (METRIC, "invoice_metrics metric view"),
    ],
)
def test_table_display_name_names_the_asset_type(info, display_name):
    full = f"{info['catalog_name']}.{info['schema_name']}.{info['name']}"
    assert items_of(info)[f"table/{full}"].display_name == display_name


def test_dependency_truncation_is_reported():
    many = [f"{CATALOG}.finance.t{i:02d}" for i in range(45)]
    view = {**BIG_VIEW, "view_dependencies": deps(*many)}
    items, skipped = to_snippet_items(view)
    assert len(items[0].asset_links) == 1 + 40
    assert any("only the first 40" in reason for _, reason in skipped)


def test_overlong_external_id_is_skipped_with_a_reason():
    long_name = "c" * 600
    info = table("t", comment="c", columns=[column(long_name, "x"), column("ok", "y")])
    items, skipped = to_snippet_items(info)
    assert [
        item.external_id.rsplit("/", 1)[1]
        for item in items
        if item.external_id.startswith("column/")
    ] == ["ok"]
    assert len(skipped) == 1 and "512" in skipped[0][1]


# A table with no timestamps.


def test_table_without_timestamps_has_no_source_update_time():
    info = {k: v for k, v in INVOICES.items() if k != "updated_at"}
    items = to_snippet_items(info)[0]
    assert items and all(item.source_update_time is None for item in items)
    created = {**info, "created_at": 1790000000000}
    assert items_of(created)[f"table/{CATALOG}.finance.invoices"].source_update_time


# String literals and comments in a view's SQL.


def sql_names(sql):
    return catalog_metadata._sql_tables(sql, CATALOG)


def test_sql_names_inside_string_literals_are_not_tables():
    sql = "SELECT * FROM c.s.a WHERE note = 'copied from c.s.secret' AND x = 'it''s FROM c.s.b'"
    assert sql_names(sql) == ["c.s.a"]


def test_dashes_inside_a_literal_do_not_start_a_comment():
    assert sql_names("SELECT '--' AS d, x FROM c.s.a") == ["c.s.a"]
    assert sql_names("SELECT '/*' AS d FROM c.s.a JOIN c.s.b ON 1 = 1 -- FROM c.s.c") == [
        "c.s.a",
        "c.s.b",
    ]


def test_quoted_identifiers_stay_names():
    assert sql_names('SELECT 1 FROM `c`.`s`.`a` JOIN "c"."s"."b" ON 1 = 1') == [
        "c.s.a",
        "c.s.b",
    ]


# Refused catalogs are never read or linked.


def test_refused_catalog_names_resolve_false_without_a_request():
    server = FakeServer([INVOICES])
    resolve = make_resolver(server.client(), CATALOG, [INVOICES])
    assert resolve("ASSET_TYPE_UC_TABLE", "acme.sales.orders") is False
    assert resolve("ASSET_TYPE_UC_TABLE", "ACME.sales.orders") is False
    assert resolve("ASSET_TYPE_UC_FUNCTION", "acme.sales.fn") is False
    assert server.raw_paths == []


def test_refused_catalog_is_dropped_from_sql_dependencies_and_yaml_source():
    server = FakeServer([INVOICES])
    resolve = make_resolver(server.client(), CATALOG, [INVOICES])
    by_sql = sql_view("SELECT * FROM acme.sales.orders o JOIN finance.invoices i ON 1 = 1")
    by_dep = {**BIG_VIEW, "view_dependencies": deps("acme.sales.orders")}
    metric = {
        **METRIC,
        "view_dependencies": None,
        "view_definition": METRIC_YAML.replace(
            "acme_fixture.finance.invoices", "ACME.sales.orders"
        ),
    }
    for info in (by_sql, by_dep, metric):
        items, skipped = to_snippet_items(info, resolve)
        for item in items:
            assert all(not link["asset_id"].startswith("acme.") for link in item.asset_links)
        assert any("refused catalog" in reason for _, reason in skipped)
    assert related(by_sql, resolve) == [f"{CATALOG}.finance.invoices"]
    assert server.raw_paths == []


def test_refused_catalog_is_dropped_even_without_a_resolver():
    by_dep = {**BIG_VIEW, "view_dependencies": deps("acme.sales.orders", f"{CATALOG}.finance.t")}
    items, skipped = to_snippet_items(by_dep)
    assert [link["asset_id"] for link in items[0].asset_links[1:]] == [f"{CATALOG}.finance.t"]
    assert len(skipped) == 1


# Names are looked up as written and encoded; `@` is a name character.


def test_mixed_case_name_in_another_catalog_is_requested_as_written():
    server = FakeServer([INVOICES], other_tables=["Other_Cat.Sales.Orders"])
    resolve = make_resolver(server.client(), CATALOG, [INVOICES])
    assert resolve("ASSET_TYPE_UC_TABLE", "Other_Cat.Sales.Orders") is True
    assert server.raw_paths == [f"{UC}/tables/Other_Cat.Sales.Orders"]
    assert resolve("ASSET_TYPE_UC_TABLE", "other_cat.sales.orders") is True  # cached, one entry
    view = {**BIG_VIEW, "view_dependencies": deps("Other_Cat.Sales.Orders")}
    (item, *_) = to_snippet_items(view, resolve)[0]
    assert item.asset_links[1]["asset_id"] == "other_cat.sales.orders"


def test_at_sign_names_are_encoded_and_found_in_sql_and_yaml():
    server = FakeServer([INVOICES], other_tables=["other@cat.s.t@x"])
    resolve = make_resolver(server.client(), CATALOG, [INVOICES])
    assert resolve("ASSET_TYPE_UC_TABLE", "other@cat.s.t@x") is True
    assert server.raw_paths == [f"{UC}/tables/other%40cat.s.t%40x"]
    assert sql_names("SELECT * FROM other@cat.s.t@x") == ["other@cat.s.t@x"]
    metric = {
        **METRIC,
        "view_dependencies": None,
        "view_definition": METRIC_YAML.replace("acme_fixture.finance.invoices", "other@cat.s.t@x"),
    }
    item = items_of(metric)[f"measure/{CATALOG}.finance.invoice_metrics/invoice_count"]
    assert item.asset_links[1]["asset_id"] == "other@cat.s.t@x"


def test_function_names_are_segment_encoded():
    server = FakeServer([INVOICES])
    resolve = make_resolver(server.client(), CATALOG, [INVOICES])
    assert resolve("ASSET_TYPE_UC_FUNCTION", "Other@cat.s.Fn") is False
    assert server.raw_paths == [f"{UC}/functions/Other%40cat.s.Fn"]


def test_a_503_on_a_catalog_read_is_retried():
    """Reads outside sync carry the framework's transient retry: one 503 on
    the schema listing does not fail the run."""
    server = FakeServer()
    inner = server
    calls = {"schemas": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path == f"{UC}/schemas":
            calls["schemas"] += 1
            if calls["schemas"] == 1:
                return httpx.Response(503, json={"error_code": "UNAVAILABLE", "message": "locked"})
        return inner(request)

    client = KnowledgeClient(
        URI, transport=httpx.MockTransport(handler), max_retries=1, sleep=lambda seconds: None
    )
    report = generate_snippets(CATALOG, URI, client=client, sleep=lambda seconds: None)
    assert calls["schemas"] == 2
    assert report.counts["CREATED"] == 9
