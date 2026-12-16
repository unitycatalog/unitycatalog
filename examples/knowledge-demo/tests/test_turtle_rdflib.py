"""Cross-check live Turtle exports and committed samples using the optional RDF extra."""

from __future__ import annotations

import os
import re
import socket
import subprocess
from pathlib import Path

import httpx
import pytest
from rdflib import BNode, Graph, Literal, Namespace, URIRef
from rdflib.namespace import DCTERMS, OWL, RDF, RDFS, SKOS, XSD
from unitycatalog.knowledge.client import KnowledgeClient

DEMO = Path(__file__).resolve().parents[1]
REPO = DEMO.parents[1]
RUN = DEMO / "run_demo.sh"
VOCABULARY = REPO / "api" / "knowledge-vocabulary.ttl"
UC = Namespace("https://unitycatalog.io/ns/knowledge#")
PAGE_TYPES = {
    "DEFAULT": UC.DefaultPage,
    "CLASS": UC.ClassPage,
    "PROPERTY": UC.PropertyPage,
    "RELATIONSHIP": UC.RelationshipPage,
}
MARKER = re.compile(r'\[\] a uc:ExportPage(?: ; uc:nextPageToken "([A-Za-z0-9_-]+)")? \.\n\Z')


def _free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def _run(env: dict[str, str], *args: str) -> None:
    result = subprocess.run(
        [str(RUN), *args], cwd=DEMO, env=env, capture_output=True, text=True, timeout=900
    )
    assert result.returncode == 0, result.stdout + result.stderr


def _export(uri: str, domain: str | None = None) -> list[str]:
    pages: list[str] = []
    token = None
    seen: set[str] = set()
    while True:
        params = {"format": "TURTLE"}
        if domain is not None:
            params["filter"] = f'domain = "domains/{domain}"'
        if token is not None:
            params["page_token"] = token
        response = httpx.get(
            uri + "/api/2.1/unity-catalog/knowledge/export", params=params, timeout=60
        )
        response.raise_for_status()
        pages.append(response.text)
        marker = MARKER.search(response.text)
        assert marker is not None
        token = marker.group(1)
        if token is None:
            break
        assert token not in seen and len(pages) < 100
        seen.add(token)
    return pages


def _graphs(pages: list[str]) -> tuple[Graph, list[Graph]]:
    union = Graph()
    individual = []
    for text in pages:
        marker = MARKER.search(text)
        assert marker is not None
        graph = Graph().parse(data=text, format="turtle")
        ends = list(graph.subjects(RDF.type, UC.ExportPage))
        assert len(ends) == 1 and isinstance(ends[0], BNode)
        tokens = list(graph.objects(ends[0], UC.nextPageToken))
        assert [str(token) for token in tokens] == ([marker.group(1)] if marker.group(1) else [])
        union += graph
        individual.append(graph)
    return union, individual


def _defined_terms(graph: Graph, vocabulary: Graph) -> None:
    defined = set(vocabulary.subjects())
    emitted = {
        term
        for triple in graph
        for term in triple
        if isinstance(term, URIRef) and str(term).startswith(str(UC))
    }
    assert emitted <= defined, sorted(str(term) for term in emitted - defined)
    legacy = UC["Default"]
    assert all(legacy not in triple for triple in graph)


def _metadata(graph: Graph) -> None:
    links = list(graph.subject_objects(UC.assetLink))
    for subject, link in links:
        assert isinstance(link, BNode)
        assert isinstance(graph.value(link, UC.asset, any=False), URIRef)
        assert isinstance(graph.value(link, UC.category, any=False), URIRef)
        assert isinstance(graph.value(link, UC.assetType, any=False), URIRef)
        if (subject, RDF.type, UC.Page) in graph:
            assert isinstance(graph.value(link, UC.assetScopeId, any=False), Literal)


def _page_types(graph: Graph) -> None:
    for page in graph.subjects(RDF.type, UC.Page):
        values = list(graph.objects(page, UC.pageType))
        assert len(values) == 1 and values[0] in PAGE_TYPES.values()
        if values[0] == UC.ClassPage:
            assert (page, RDF.type, OWL.Class) in graph
        elif values[0] == UC.PropertyPage:
            assert (page, RDF.type, OWL.DatatypeProperty) in graph
        elif values[0] == UC.RelationshipPage:
            assert (page, RDF.type, OWL.ObjectProperty) in graph


def _subject(graph: Graph, label: str) -> URIRef:
    subjects = list(graph.subjects(SKOS.prefLabel, Literal(label)))
    assert len(subjects) == 1 and isinstance(subjects[0], URIRef), label
    return subjects[0]


def _typed_graph(graph: Graph) -> None:
    order = _subject(graph, "Fixture order")
    record = _subject(graph, "Fixture record")
    purchase = _subject(graph, "Fixture purchase")
    legacy = _subject(graph, "Fixture legacy order")
    assert (order, RDF.type, OWL.Class) in graph
    assert (order, RDFS.label, Literal("Fixture order")) in graph
    assert (order, RDFS.comment, Literal("Fixture description for Fixture order")) in graph
    table = list(graph.subjects(UC.fullName, Literal("acme_enterprise.sales.orders")))
    assert len(table) == 1 and isinstance(table[0], URIRef)
    table = table[0]
    relations = [
        (order, UC.mapsTo, table, UC.DataMapping),
        (order, RDFS.subClassOf, record, UC.ChildOf),
        (order, OWL.equivalentClass, purchase, UC.EquivalentTo),
        (order, DCTERMS.replaces, legacy, UC.Replaces),
    ]
    datatypes = {
        "STRING": XSD.string,
        "INT": XSD.integer,
        "DECIMAL": XSD.decimal,
        "FLOAT": XSD.float,
        "BOOLEAN": XSD.boolean,
        "DATE": XSD.date,
        "DATETIME": XSD.dateTime,
        "URI": XSD.anyURI,
    }
    for name, datatype in datatypes.items():
        prop = _subject(graph, f"Fixture {name} property")
        assert (prop, RDF.type, OWL.DatatypeProperty) in graph
        assert (prop, RDFS.domain, order) in graph and (prop, RDFS.range, datatype) in graph
    mapped = _subject(graph, "Fixture mapped customer")
    assert (mapped, UC.mapsTo, table) in graph
    assert (mapped, UC.mapsToColumn, URIRef(str(table) + "/columns/customer_id")) in graph
    unmapped_column = _subject(graph, "Fixture mapped table")
    assert (unmapped_column, UC.mapsTo, table) in graph
    assert not list(graph.objects(unmapped_column, UC.mapsToColumn))
    cardinalities = {
        "MANY_TO_ONE": (UC.ManyToOne, {OWL.FunctionalProperty}),
        "ONE_TO_ONE": (UC.OneToOne, {OWL.FunctionalProperty, OWL.InverseFunctionalProperty}),
        "ONE_TO_MANY": (UC.OneToMany, {OWL.InverseFunctionalProperty}),
        "MANY_TO_MANY": (UC.ManyToMany, set()),
        "unspecified": (None, set()),
    }
    for name, (individual, characteristics) in cardinalities.items():
        relation = _subject(graph, f"Fixture relation {name}")
        assert (relation, RDF.type, OWL.ObjectProperty) in graph
        assert (relation, RDFS.domain, order) in graph and (relation, RDFS.range, record) in graph
        assert set(graph.objects(relation, UC.cardinality)) == (
            {individual} if individual else set()
        )
        assert {
            kind
            for kind in (OWL.FunctionalProperty, OWL.InverseFunctionalProperty)
            if (relation, RDF.type, kind) in graph
        } == characteristics
    many = _subject(graph, "Fixture relation MANY_TO_ONE")
    one = _subject(graph, "Fixture relation ONE_TO_ONE")
    one_many = _subject(graph, "Fixture relation ONE_TO_MANY")
    relations.extend(
        [
            (many, RDFS.subPropertyOf, one, UC.ChildRelationshipOf),
            (many, OWL.equivalentProperty, one_many, UC.EquivalentRelationship),
        ]
    )
    for subject, predicate, target, category in relations:
        assert (subject, predicate, target) in graph
        assert (subject, RDFS.seeAlso, target) not in graph
        assert any(
            (link, UC.asset, target) in graph and (link, UC.category, category) in graph
            for link in graph.objects(subject, UC.assetLink)
        )
    assert (one, UC.axioms, Literal('extra "quoted" axiom\\value\nnext line')) in graph
    assert set(graph.objects(_subject(graph, "Fixture freeform page"), UC.pageType)) == {
        UC.DefaultPage
    }
    assert set(graph.objects(None, UC.pageType)) >= set(PAGE_TYPES.values())


def check_samples(
    demo: list[str], showcase: list[str], typed: list[str], vocabulary: Path = VOCABULARY
) -> None:
    schema = Graph().parse(vocabulary, format="turtle")
    graphs = []
    for pages in (demo, showcase, typed):
        graph, _ = _graphs(pages)
        _defined_terms(graph, schema)
        _metadata(graph)
        _page_types(graph)
        assert not list(graph.subjects(RDF.type, UC.Snippet))
        assert not list(graph.subjects(RDF.type, UC.KnowledgeSource))
        graphs.append(graph)
    assert list(graphs[1].subjects(RDF.type, UC.Page))
    assert list(graphs[1].subjects(UC.assetLink))
    assert list(graphs[2].subjects(UC.assetLink))
    _typed_graph(graphs[2])


@pytest.mark.ontology
def test_check_samples_requires_showcase_and_typed_asset_links(monkeypatch, tmp_path):
    schema = tmp_path / "schema.ttl"
    schema.write_text("", encoding="utf-8")
    demo, showcase, typed = Graph(), Graph(), Graph()
    page = URIRef("urn:page")
    showcase.add((page, RDF.type, UC.Page))
    showcase.add((page, UC.pageType, UC.DefaultPage))
    monkeypatch.setattr(__import__(__name__), "_graphs", lambda pages: (pages, []))
    monkeypatch.setattr(__import__(__name__), "_defined_terms", lambda graph, vocab: None)
    monkeypatch.setattr(__import__(__name__), "_typed_graph", lambda graph: None)
    with pytest.raises(AssertionError):
        check_samples(demo, showcase, typed, schema)

    def add_link(graph, subject):
        link = BNode()
        graph.add((subject, UC.assetLink, link))
        graph.add((link, UC.asset, URIRef("urn:table")))
        graph.add((link, UC.category, UC.RelatedAssets))
        graph.add((link, UC.assetType, UC.UcTable))
        if subject == page:
            graph.add((link, UC.assetScopeId, Literal("scope")))

    add_link(showcase, page)
    with pytest.raises(AssertionError):
        check_samples(demo, showcase, typed, schema)
    add_link(typed, URIRef("urn:typed"))
    check_samples(demo, showcase, typed, schema)


def _seed_typed(client: KnowledgeClient) -> None:
    domain_id = "ontology-fixture"
    domain = "domains/" + domain_id
    table = "acme_enterprise.sales.orders"
    client.create_domain(domain_id, tag_key=domain_id, description="Typed export fixture")

    def page(name: str, page_type: str, **fields) -> str:
        return client.create_page(
            domain,
            name,
            page_type=page_type,
            state="PUBLISHED",
            description=f"Fixture description for {name}",
            **fields,
        )["name"]

    def link(source: str, category: str, target: str) -> None:
        client.create_page_asset_link(
            source, category, "ASSET_TYPE_ACCOUNT_PAGE", target.removeprefix("pages/")
        )

    order = page("Fixture order", "CLASS")
    record = page("Fixture record", "CLASS")
    purchase = page("Fixture purchase", "CLASS")
    legacy = page("Fixture legacy order", "CLASS")
    for category, target in [
        ("CHILD_OF", record),
        ("EQUIVALENT_TO", purchase),
        ("REPLACES", legacy),
    ]:
        link(order, category, target)
    client.create_page_asset_link(order, "DATA_MAPPING", "ASSET_TYPE_UC_TABLE", table)
    for datatype in ["STRING", "INT", "DECIMAL", "FLOAT", "BOOLEAN", "DATE", "DATETIME", "URI"]:
        page(f"Fixture {datatype} property", "PROPERTY", datatype=datatype, applies_to=order)
    page(
        "Fixture mapped customer",
        "PROPERTY",
        datatype="INT",
        applies_to=order,
        data_mapping={"asset_type": "ASSET_TYPE_UC_TABLE", "asset_id": table},
        column="customer_id",
    )
    page(
        "Fixture mapped table",
        "PROPERTY",
        datatype="STRING",
        applies_to=order,
        data_mapping={"asset_type": "ASSET_TYPE_UC_TABLE", "asset_id": table},
    )
    relationships = []
    for cardinality in ["MANY_TO_ONE", "ONE_TO_ONE", "ONE_TO_MANY", "MANY_TO_MANY", None]:
        fields = {"origin": order, "destination": record}
        if cardinality is not None:
            fields["cardinality"] = cardinality
        if cardinality == "ONE_TO_ONE":
            fields["axioms"] = 'extra "quoted" axiom\\value\nnext line'
        relationships.append(
            page(f"Fixture relation {cardinality or 'unspecified'}", "RELATIONSHIP", **fields)
        )
    link(relationships[0], "CHILD_RELATIONSHIP_OF", relationships[1])
    link(relationships[0], "EQUIVALENT_RELATIONSHIP", relationships[2])
    page("Fixture freeform page", "DEFAULT")


@pytest.mark.ontology
def test_live_demo_showcase_and_typed_exports_parse_with_rdflib(tmp_path):
    env = os.environ.copy()
    env.pop("UC_TOKEN", None)
    env.pop("UC_ANALYST_TOKEN", None)
    env.pop("UC_SERVER_KNOWLEDGE_IRI_BASE", None)
    env.update(
        UC_DEMO_DATA_DIR=str(tmp_path / "demo"),
        UC_PORT=str(_free_port()),
        UC_SERVER_KNOWLEDGE_EXPORT_PAGE_SIZE="25",
    )
    uri = "http://localhost:" + env["UC_PORT"]
    try:
        _run(env, "up", "--server-only")
        _run(env, "sync")
        demo = _export(uri)
        _run(env, "showcase")
        client = KnowledgeClient(uri)
        showcase = _export(uri)
        _run(env, "typed-pages-ui")
        _seed_typed(client)
        typed = _export(uri, "ontology-fixture")
        assert len(showcase) > 1
        check_samples(demo, showcase, typed)
    finally:
        subprocess.run([str(RUN), "down"], cwd=DEMO, env=env, capture_output=True, timeout=60)
