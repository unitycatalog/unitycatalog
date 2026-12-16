"""Tests for the ontology derivation CLI, on a fake client (the one the RDF tests use)."""

import json

import pytest
import rdflib
from test_rdf import FakeClient

from unitycatalog.knowledge.errors import KnowledgeApiError
from unitycatalog.knowledge.generators import derive_ontology
from unitycatalog.knowledge.generators.catalog_metadata import RefusedCatalogError
from unitycatalog.knowledge.generators.derive_ontology import (
    Table,
    class_label,
    derive,
    foreign_key_target,
    is_primary_key,
    main,
    read_tables,
    singularize,
    to_turtle,
    xsd_for,
)
from unitycatalog.knowledge.generators.derive_ontology import (
    derive_ontology as run,
)

CATALOG = "acme_derive_demo"
SCHEMA = "supply"
UC = "https://unitycatalog.io/ns/knowledge#"


def col(name, type_name="STRING", comment=None, position=0, type_text=None):
    info = {
        "name": name,
        "type_name": type_name,
        "type_text": type_text or type_name.lower(),
        "position": position,
    }
    if comment:
        info["comment"] = comment
    return info


def row(name, columns, comment=None, schema=SCHEMA):
    columns = [{**c, "position": i} for i, c in enumerate(columns)]
    full = f"{CATALOG}.{schema}.{name}"
    return {
        "name": name,
        "catalog_name": CATALOG,
        "schema_name": schema,
        "full_name": full,
        "table_id": f"id-{full}",
        "columns": columns,
        **({"comment": comment} if comment else {}),
    }


ROWS = [
    row(
        "customers",
        [
            col("customer_id", "LONG"),
            col("name", comment="Customer name"),
            col("is_test", "BOOLEAN"),
            col("created_at", "TIMESTAMP"),
        ],
        comment="Accounts that buy goods",
    ),
    row(
        "orders",
        [
            col("order_id", "LONG"),
            col("customer_id", "LONG"),
            col("product_id", "LONG"),
            col("warehouse_id", "LONG"),
            col("total", "DECIMAL", type_text="decimal(12,2)"),
            col("raw", "BINARY"),
        ],
    ),
    row("products", [col("product_id", "LONG"), col("sku"), col("price", "DOUBLE")]),
    row("categories", [col("id", "LONG"), col("name")]),
    row("order_items", [col("order_item_id", "LONG"), col("order_id", "LONG"), col("qty", "INT")]),
]


def tables(rows=ROWS):
    return [
        Table(r["full_name"], r["schema_name"], r["name"], r.get("comment", ""), r["columns"])
        for r in rows
    ]


class Fake(FakeClient):
    """The RDF fake with derivation catalog rows."""

    def __init__(self, rows=ROWS):
        super().__init__(tables=rows, domains=("revenue",))
        self.schemas = [{"name": SCHEMA}]

    def list_pages(self, filter=None, **kwargs):
        return [*super().list_pages(filter), *getattr(self, "other_pages", [])]

    @property
    def writes(self):
        return len(self.page_writes)


def labels(report, page_type):
    return sorted(
        p.content["display_name"] for p in report.pages if p.content.get("page_type") == page_type
    )


# Naming.


@pytest.mark.parametrize(
    ("word", "singular"),
    [
        ("customers", "customer"),
        ("categories", "category"),
        ("addresses", "address"),
        ("statuses", "status"),
        ("boxes", "box"),
        ("branches", "branch"),
        ("people", "person"),
        ("children", "child"),
        ("shelves", "shelf"),
        ("analyses", "analysis"),
        ("series", "series"),
        ("class", "class"),
        ("bus", "bus"),
        ("data", "datum"),
        ("order", "order"),
    ],
)
def test_singularize(word, singular):
    assert singularize(word) == singular


@pytest.mark.parametrize(
    ("table", "label"),
    [
        ("order_items", "Order Item"),
        ("categories", "Category"),
        ("addresses", "Address"),
        ("statuses", "Status"),
        ("customers", "Customer"),
        ("sales_people", "Sales Person"),
    ],
)
def test_class_labels(table, label):
    assert class_label(table) == label


# Types.


@pytest.mark.parametrize(
    ("type_name", "type_text", "xsd"),
    [
        ("BOOLEAN", None, "boolean"),
        ("INT", None, "integer"),
        ("LONG", None, "integer"),
        ("SHORT", None, "integer"),
        ("FLOAT", None, "float"),
        ("DOUBLE", None, "double"),
        ("DECIMAL", "decimal(10,2)", "decimal"),
        ("DATE", None, "date"),
        ("TIMESTAMP", None, "dateTime"),
        ("TIMESTAMP_NTZ", None, "dateTime"),
        ("STRING", None, "string"),
        ("USER_DEFINED_TYPE", "decimal(5,1)", "decimal"),
        ("USER_DEFINED_TYPE", "bigint", "integer"),
        ("BINARY", None, None),
        ("ARRAY", "array<int>", None),
        ("STRUCT", "struct<a:int>", None),
    ],
)
def test_type_mapping(type_name, type_text, xsd):
    assert xsd_for({"type_name": type_name, "type_text": type_text}) == xsd


# Keys and foreign keys.


def test_primary_key_detection():
    assert is_primary_key("orders", "order_id") and is_primary_key("orders", "ID")
    assert is_primary_key("order_items", "order_item_id")
    assert is_primary_key("categories", "category_id")
    assert not is_primary_key("orders", "customer_id")
    assert not is_primary_key("orders", "total")


def test_foreign_key_matches_plural_and_singular_tables():
    names = {"customers": "c.s.customers", "category": "c.s.category", "order_items": "c.s.oi"}
    assert foreign_key_target("orders", "customer_id", names) == "c.s.customers"
    assert foreign_key_target("orders", "category_id", names) == "c.s.category"
    assert foreign_key_target("lines", "order_item_id", names) == "c.s.oi"
    assert foreign_key_target("orders", "warehouse_id", names) is None
    assert foreign_key_target("orders", "customer", names) is None
    assert foreign_key_target("customers", "customer_id", names) is None  # its own key


def test_relationships_properties_and_skips():
    derived = derive(tables())
    rels = {(r.origin.name, r.destination.name): r for r in derived.relationships}
    assert set(rels) == {
        ("orders", "customers"),
        ("orders", "products"),
        ("order_items", "orders"),
    }
    assert {r.cardinality for r in rels.values()} == {"MANY_TO_ONE"}
    assert rels[("orders", "customers")].label == "Order to Customer"
    assert rels[("order_items", "orders")].label == "Order Item to Order"
    props = {(t.name, c["name"]): x for t, c, x in derived.properties}
    # No match for warehouse_id: it stays a property. Keys and foreign keys are not properties.
    assert props[("orders", "warehouse_id")] == "integer"
    assert ("orders", "customer_id") not in props and ("customers", "customer_id") not in props
    assert ("categories", "id") not in props
    assert props[("orders", "total")] == "decimal" and props[("products", "price")] == "double"
    assert derived.skipped == [f"{CATALOG}.{SCHEMA}.orders.raw: type binary has no datatype"]
    assert len(derived.relationships) == 3


def test_two_foreign_keys_to_one_table_get_distinct_names():
    rows = [
        row("people", [col("person_id", "LONG"), col("name")]),
        row("loans", [col("loan_id", "LONG"), col("person_id", "LONG")]),
    ]
    two = [row("flights", [col("flight_id", "LONG"), col("person_id"), col("people_id")])]
    derived = derive(tables(rows + two))
    names = [r.label for r in derived.relationships if r.origin.name == "flights"]
    assert names == ["Flight to Person", "Flight to Person via people_id"]
    assert len({r.iri for r in derived.relationships}) == len(derived.relationships)


# Turtle.


def test_turtle_parses_and_has_the_importers_vocabulary():
    turtle = to_turtle(derive(tables()))
    graph = rdflib.Graph().parse(data=turtle, format="turtle")
    owl = "http://www.w3.org/2002/07/owl#"
    rdf_type = rdflib.RDF.type
    assert len(list(graph.subjects(rdf_type, rdflib.URIRef(owl + "Class")))) == 5
    assert len(list(graph.subjects(rdf_type, rdflib.URIRef(owl + "ObjectProperty")))) == 3
    assert len(list(graph.subjects(rdf_type, rdflib.URIRef(owl + "DatatypeProperty")))) == 9
    full_names = {str(o) for o in graph.objects(None, rdflib.URIRef(UC + "fullName"))}
    assert f"{CATALOG}.{SCHEMA}.orders" in full_names
    functional = rdflib.URIRef(owl + "FunctionalProperty")
    assert len(list(graph.subjects(rdf_type, functional))) == 3


def test_turtle_escapes_text_and_is_deterministic():
    rows = [row("notes", [col("note_id", "LONG"), col("body", comment='say "hi"\nbye \\')])]
    first, second = to_turtle(derive(tables(rows))), to_turtle(derive(tables(rows)))
    assert first == second
    graph = rdflib.Graph().parse(data=first, format="turtle")
    assert 'say "hi"\nbye \\' in {str(o) for o in graph.objects(None, rdflib.SKOS.definition)}


def test_class_description_falls_back_to_a_plain_one():
    graph = rdflib.Graph().parse(data=to_turtle(derive(tables())), format="turtle")
    texts = {str(o) for o in graph.objects(None, rdflib.SKOS.definition)}
    assert f"Records in {CATALOG}.{SCHEMA}.orders." in texts
    assert "Accounts that buy goods" in texts


# The import.


def test_dry_run_plans_the_import_and_writes_nothing():
    client = Fake()
    result = run(CATALOG, domain="revenue", dry_run=True, client=client)
    assert client.writes == 0
    report = result.report
    assert labels(report, "CLASS") == [
        "Category",
        "Customer",
        "Order",
        "Order Item",
        "Product",
    ]
    assert len(labels(report, "PROPERTY")) == 9 and len(labels(report, "RELATIONSHIP")) == 3
    assert len(report.created) == 17
    assert report.problems == []


def test_real_run_lands_pages_and_a_second_run_is_all_unchanged():
    client = Fake()
    first = run(CATALOG, domain="revenue", client=client)
    assert first.report.counts == {"CREATED": 17, "UPDATED": 0, "UNCHANGED": 0, "DROPPED": 0}
    assert first.report.failures == []
    second = run(CATALOG, domain="revenue", client=client)
    assert second.report.counts == {"CREATED": 0, "UPDATED": 0, "UNCHANGED": 17, "DROPPED": 0}
    assert [p for p in second.report.problems if p.kind == "name_collision"] == []


def test_publish_publishes_the_pages():
    client = Fake()
    result = run(CATALOG, domain="revenue", publish=True, client=client)
    assert result.report.published == 17


def test_emit_ttl_writes_the_derived_file(tmp_path):
    client = Fake()
    path = tmp_path / "out.ttl"
    run(CATALOG, domain="revenue", dry_run=True, emit_ttl=path, client=client)
    assert path.read_text() == to_turtle(derive(sorted(tables(ROWS), key=lambda t: t.full_name)))


def test_schema_scope_limits_tables():
    rows = ROWS + [
        row("shipments", [col("shipment_id", "LONG"), col("carrier")], schema="logistics")
    ]
    client = Fake(rows)
    client.schemas = [{"name": SCHEMA}, {"name": "logistics"}]
    assert [t.name for t in read_tables(client, CATALOG, ["logistics"])] == ["shipments"]
    result = run(CATALOG, schemas=["logistics"], domain="revenue", client=client)
    assert [t.name for t in result.derived.tables] == ["shipments"]


def test_summary_line_format():
    result = run(CATALOG, domain="revenue", dry_run=True, client=Fake())
    assert result.summary == (
        f"derived from {CATALOG}: classes 5, properties 9, relationships 3 "
        "(from column naming), groundings 17"
    )


# acme and the CLI.


@pytest.mark.parametrize("name", ["acme", "ACME", " Acme "])
def test_acme_is_refused(name, capsys):
    client = Fake()
    with pytest.raises(RefusedCatalogError):
        run(name, client=client)
    assert main(["--catalog", name, "--domain", "revenue", "--dry-run"]) == 2
    assert "refuses" in capsys.readouterr().err
    assert client.writes == 0


def test_main_prints_the_summary_then_the_report(capsys, monkeypatch):
    client = Fake()
    monkeypatch.setattr(derive_ontology, "KnowledgeClient", lambda *a, **k: client)
    assert main(["--catalog", CATALOG, "--domain", "revenue", "--dry-run"]) == 0
    captured = capsys.readouterr()
    lines = captured.out.splitlines()
    assert lines[0].startswith(f"derived from {CATALOG}: classes 5, properties 9")
    assert "created 17" in lines and "updated 0" in lines and "dropped 0" in lines
    assert "groundings 17" in lines
    assert any(
        line.startswith(f"skipped {CATALOG}.{SCHEMA}.orders.raw")
        for line in captured.err.splitlines()
    )
    assert client.writes == 0


def test_main_reports_api_errors(capsys, monkeypatch):
    class Broken(Fake):
        def list_schemas(self, catalog):
            raise KnowledgeApiError(404, "NOT_FOUND", "no catalog")

    monkeypatch.setattr(derive_ontology, "KnowledgeClient", lambda *a, **k: Broken())
    assert main(["--catalog", "nope", "--domain", "revenue"]) == 1
    assert "error:" in capsys.readouterr().err


def test_json_safe_names_in_iris():
    graph = rdflib.Graph().parse(data=to_turtle(derive(tables())), format="turtle")
    iris = {str(s) for s in graph.subjects() if isinstance(s, rdflib.URIRef)}
    assert f"{derive_ontology.ONTOLOGY_BASE}{CATALOG}/{SCHEMA}/orders" in iris
    assert f"{derive_ontology.ONTOLOGY_BASE}{CATALOG}/{SCHEMA}/orders/total" in iris
    assert f"{derive_ontology.ONTOLOGY_BASE}{CATALOG}/{SCHEMA}/orders/ref/customer_id" in iris
    json.dumps(sorted(iris))


# The importer's dry run over real HTTP: only reads.


def _transport():
    import httpx

    seen = []
    uc = "/api/2.1/unity-catalog"
    by_name = {r["full_name"]: r for r in ROWS}

    def handler(request):
        seen.append((request.method, request.url.path))
        path = request.url.path
        if path == f"{uc}/schemas":
            return httpx.Response(200, json={"schemas": [{"name": SCHEMA}]})
        if path == f"{uc}/tables":
            return httpx.Response(200, json={"tables": ROWS})
        if path.startswith(f"{uc}/tables/"):
            name = path.rsplit("/", 1)[1]
            found = by_name.get(name)
            return httpx.Response(200 if found else 404, json=found or {"error_code": "NOT_FOUND"})
        if path == f"{uc}/domains":
            return httpx.Response(200, json={"domains": [{"name": "domains/revenue"}]})
        if path == f"{uc}/knowledge/pages":
            return httpx.Response(200, json={"pages": []})
        raise AssertionError(f"unexpected request {request.method} {path}")

    return httpx.MockTransport(handler), seen


def test_dry_run_over_http_makes_no_post_patch_or_delete():
    from unitycatalog.knowledge.client import KnowledgeClient

    transport, seen = _transport()
    client = KnowledgeClient("http://uc.test", transport=transport)
    result = run(CATALOG, domain="revenue", dry_run=True, client=client)
    assert len(result.report.pages) == 17
    assert seen and {method for method, _ in seen} == {"GET"}
    assert not any("/snippets" in path or "/sources" in path for _, path in seen)


# Unique page names (published names are unique per domain).

DUP_ROWS = [
    row("orders", [col("order_id", "LONG"), col("channel"), col("status")]),
    row("promotions", [col("promotion_id", "LONG"), col("channel"), col("status")]),
    row("order_lines", [col("order_line_id", "LONG"), col("product_id", "LONG")]),
    row("returns", [col("return_id", "LONG"), col("product_id", "LONG"), col("reason")]),
]


def test_colliding_property_labels_get_their_class_prefix_and_others_stay():
    derived = derive(tables(DUP_ROWS))
    labels_by_column = {
        f"{t.name}.{c['name']}": derived.label_of(t, c) for t, c, _ in derived.properties
    }
    assert labels_by_column["orders.channel"] == "Order Channel"
    assert labels_by_column["promotions.channel"] == "Promotion Channel"
    assert labels_by_column["order_lines.product_id"] == "Order Line Product Id"
    assert labels_by_column["returns.product_id"] == "Return Product Id"
    assert labels_by_column["orders.status"] == "Order Status"  # collides with Promotion's
    assert labels_by_column["returns.reason"] == "Reason"  # unique: unchanged
    names = [label.casefold() for label in derived.all_labels()]
    assert len(names) == len(set(names))


def test_label_dedupe_is_deterministic_and_keeps_the_iris():
    first, second = to_turtle(derive(tables(DUP_ROWS))), to_turtle(derive(tables(DUP_ROWS)))
    assert first == second
    graph = rdflib.Graph().parse(data=first, format="turtle")
    base = f"{derive_ontology.ONTOLOGY_BASE}{CATALOG}/{SCHEMA}"
    label = graph.value(rdflib.URIRef(f"{base}/orders/channel"), rdflib.RDFS.label)
    assert str(label) == "Order Channel"
    assert graph.value(rdflib.URIRef(f"{base}/promotions/channel"), rdflib.RDFS.label)


def test_a_property_named_like_a_class_is_prefixed():
    rows = [
        row("orders", [col("order_id", "LONG"), col("customer", comment="Who")]),
        row("customers", [col("customer_id", "LONG")]),
    ]
    derived = derive(tables(rows))
    (prop,) = [derived.label_of(t, c) for t, c, _ in derived.properties]
    assert prop == "Order Customer"


def test_tables_with_one_label_in_two_schemas_get_their_schema():
    rows = [
        row("orders", [col("order_id", "LONG")], schema="eu"),
        row("orders", [col("order_id", "LONG")], schema="us"),
    ]
    derived = derive(tables(rows))
    assert [t.label for t in derived.tables] == ["Order (eu)", "Order (us)"]


def test_derived_pages_have_unique_names_end_to_end():
    client = Fake(DUP_ROWS)
    result = run(CATALOG, domain="revenue", dry_run=True, client=client)
    names = [p.content["display_name"].casefold() for p in result.report.pages]
    assert len(names) == len(set(names)) == 11
    again = Fake(DUP_ROWS)
    assert run(CATALOG, domain="revenue", client=again).report.counts == {
        "CREATED": 11,
        "UPDATED": 0,
        "UNCHANGED": 0,
        "DROPPED": 0,
    }
    assert run(CATALOG, domain="revenue", client=again).report.counts == {
        "CREATED": 0,
        "UPDATED": 0,
        "UNCHANGED": 11,
        "DROPPED": 0,
    }


def test_names_taken_by_pages_of_other_sources_are_reported_not_renamed():
    client = Fake(DUP_ROWS)
    client.other_pages = [
        {
            "name": "pages/x1",
            "domain": "domains/revenue",
            "display_name": "Order",
            "page_type": "DEFAULT",
            "state": "PUBLISHED",
        },
        {
            "name": "pages/x2",
            "domain": "domains/revenue",
            "display_name": "Order Channel",
            "page_type": "CLASS",
            "state": "PUBLISHED",
        },
    ]
    result = run(CATALOG, domain="revenue", dry_run=True, client=client)
    found = [p for p in result.report.problems if p.kind == "name_collision"]
    assert [p.detail.split("'")[1] for p in found] == ["Order"]
    assert "pages/x1" in found[0].detail
    assert "Order Channel" in labels(result.report, "PROPERTY")
    assert client.writes == 0
    published = run(CATALOG, domain="revenue", dry_run=True, publish=True, client=client)
    assert any(
        "published display name" in reason and "Order" in reason
        for reason in published.report.dropped
    )
    assert [
        p.detail.split("'")[1] for p in published.report.problems if p.kind == "name_collision"
    ] == ["Order"]


def test_pages_of_our_own_source_are_not_collisions():
    # Historical test name: the pages now have no source, and match in place.
    client = Fake(DUP_ROWS)
    run(CATALOG, domain="revenue", client=client)
    result = run(CATALOG, domain="revenue", dry_run=True, client=client)
    assert [p for p in result.report.problems if p.kind == "name_collision"] == []
    assert len(result.report.unchanged) == 11


def test_derivation_creates_typed_pages_over_http_without_snippets():
    import httpx

    from unitycatalog.knowledge.client import KnowledgeClient

    rows = [
        row("customers", [col("customer_id", "LONG"), col("name")]),
        row("orders", [col("order_id", "LONG"), col("customer_id", "LONG")]),
    ]
    requests = []
    pages = []

    def handler(request):
        requests.append(request)
        path = request.url.path.split("/api/2.1/unity-catalog", 1)[1]
        if path == "/schemas":
            return httpx.Response(200, json={"schemas": [{"name": SCHEMA}]})
        if path == "/tables":
            return httpx.Response(200, json={"tables": rows})
        if path.startswith("/tables/"):
            name = path.removeprefix("/tables/")
            return httpx.Response(200, json=next(row for row in rows if row["full_name"] == name))
        if path == "/domains":
            return httpx.Response(200, json={"domains": [{"name": "domains/revenue"}]})
        if path == "/metastore_summary":
            return httpx.Response(200, json={"metastore_id": "metastore"})
        if path == "/knowledge/pages":
            if request.method == "GET":
                return httpx.Response(200, json={"pages": []})
            page = {**json.loads(request.content), "name": f"pages/{len(pages) + 1}"}
            pages.append(page)
            return httpx.Response(200, json=page)
        if "/asset-link-categories/" in path and request.method == "POST":
            return httpx.Response(200, json=json.loads(request.content))
        raise AssertionError(f"unexpected request {request.method} {path}")

    client = KnowledgeClient(transport=httpx.MockTransport(handler))
    result = run(CATALOG, domain="revenue", client=client)
    assert result.report.failures == []
    assert [page["page_type"] for page in pages] == ["CLASS", "CLASS", "PROPERTY", "RELATIONSHIP"]
    assert all(page["state"] == "DRAFT" for page in pages)
    assert pages[2]["applies_to"] == pages[0]["name"]
    assert pages[3]["origin"] == pages[1]["name"]
    assert pages[3]["destination"] == pages[0]["name"]
    assert all("/snippets" not in str(r.url) and "/sources" not in str(r.url) for r in requests)


def test_cli_requires_domain(capsys):
    with pytest.raises(SystemExit) as error:
        main(["--catalog", CATALOG, "--dry-run"])
    assert error.value.code == 2
    assert "--domain" in capsys.readouterr().err


def test_matching_class_is_not_a_collision_when_default_draft_has_same_name():
    client = Fake(DUP_ROWS)
    order = client.create_page(
        "domains/revenue",
        "Order",
        page_type="CLASS",
        description=f"Records in {CATALOG}.{SCHEMA}.orders.",
    )
    client.create_page_asset_link(
        order["name"], "DATA_MAPPING", "ASSET_TYPE_UC_TABLE", f"{CATALOG}.{SCHEMA}.orders"
    )
    client.create_page("domains/revenue", "Order", page_type="DEFAULT")
    client.page_writes.clear()
    result = run(CATALOG, domain="revenue", dry_run=True, client=client)
    assert not [
        p for p in result.report.problems if p.kind == "name_collision" and "'Order'" in p.detail
    ]
    assert "page Order" in result.report.unchanged
    published = run(CATALOG, domain="revenue", dry_run=True, publish=True, client=client)
    assert "page Order" in published.report.updated
    assert not [
        p for p in published.report.problems if p.kind == "name_collision" and "'Order'" in p.detail
    ]
    assert not client.page_writes
