"""Tests for the RDF import connector, on small Turtle fixtures and a fake client."""

import json
import re
import subprocess
import sys
from pathlib import Path

import pytest

from unitycatalog.knowledge.connectors.rdf import (
    MissingRdfExtra,
    _is_http_url,
    import_rdf,
    load_graph,
    plan_import,
)
from unitycatalog.knowledge.errors import KnowledgeApiError

_PREFIXES = """
@prefix ex: <https://ontology.example/> .
@prefix cat: <https://catalog.example.com/uc/> .
@prefix owl: <http://www.w3.org/2002/07/owl#> .
@prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .
@prefix skos: <http://www.w3.org/2004/02/skos/core#> .
@prefix dcterms: <http://purl.org/dc/terms/> .
@prefix foaf: <http://xmlns.com/foaf/0.1/> .
@prefix rr: <http://www.w3.org/ns/r2rml#> .
@prefix sh: <http://www.w3.org/ns/shacl#> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .
@prefix uc: <https://unitycatalog.io/ns/knowledge#> .
"""

_TABLES = """
<https://catalog.example.com/uc/tables/t1> a uc:Table ;
  uc:fullName "acme_enterprise.sales.customers" .
<https://catalog.example.com/uc/tables/t2> a uc:Table ;
  uc:fullName "acme_enterprise.sales.orders" .
<https://catalog.example.com/uc/tables/t3> a uc:Table ;
  uc:fullName "acme_enterprise.missing.nowhere" .
"""

TABLE_ROWS = [
    {
        "table_id": "t1",
        "full_name": "acme_enterprise.sales.customers",
        "columns": [
            {"name": "customer_id"},
            {"name": "customer_name"},
            {"name": "segment"},
        ],
    },
    {
        "table_id": "t2",
        "full_name": "acme_enterprise.sales.orders",
        "columns": [{"name": "order_id"}, {"name": "customer_id"}],
    },
]


def local(iri: str) -> str:
    """The local name of an IRI, after the last # or /."""
    return re.split(r"[/#]", iri)[-1]


def write_ontology(tmp_path: Path, body: str, name: str = "ontology.ttl") -> Path:
    path = tmp_path / name
    path.write_text(_PREFIXES + body, encoding="utf-8")
    return path


class FakeClient:
    """In-memory Pages, asset-link and catalog API stand-in."""

    _UPDATE_FIELDS = {
        "display_name",
        "body",
        "synonyms",
        "description",
        "state",
        "owner_ids",
        "datatype",
        "applies_to",
        "data_mapping",
        "column",
        "origin",
        "destination",
        "cardinality",
        "axioms",
    }
    _LINK_OWNER = {
        "DATA_MAPPING": "CLASS",
        "CHILD_OF": "CLASS",
        "EQUIVALENT_TO": "CLASS",
        "REPLACES": "CLASS",
        "CHILD_RELATIONSHIP_OF": "RELATIONSHIP",
        "EQUIVALENT_RELATIONSHIP": "RELATIONSHIP",
    }

    def __init__(self, tables=None, domains=("customers",), domain=None):
        self.tables = {table["full_name"]: table for table in (tables or TABLE_ROWS)}
        self.catalogs = [{"name": "acme_enterprise"}]
        self.schemas = [{"name": "sales"}]
        self.domain_names = list(domains)
        self.domain = domain or f"domains/{domains[0]}"
        self.stored = {}
        self.published = []
        self.page_links = {}
        self.page_writes = []

    def list_domains(self):
        return [{"name": f"domains/{name}"} for name in self.domain_names]

    def get_table(self, full_name):
        table = self.tables.get(full_name) or next(
            (table for name, table in self.tables.items() if name.lower() == full_name.lower()),
            None,
        )
        if table is None:
            raise KnowledgeApiError(404, "NOT_FOUND", f"table {full_name} not found")
        return table

    def list_catalogs(self):
        return list(self.catalogs)

    def list_schemas(self, catalog):
        return list(self.schemas)

    def list_tables(self, catalog, schema):
        return [
            table
            for full_name, table in sorted(self.tables.items())
            if full_name.startswith(f"{catalog}.{schema}.")
        ]

    def list_pages(self, filter=None):
        return [
            {key: value for key, value in record["record"].items() if key != "body"}
            for record in self.stored.values()
        ]

    def get_page(self, name):
        for record in self.stored.values():
            if record["record"]["name"] == name:
                return record["record"]
        raise KnowledgeApiError(404, "NOT_FOUND", f"page {name} not found")

    @staticmethod
    def _invalid(message):
        raise KnowledgeApiError(400, "INVALID_ARGUMENT", message)

    def _check_page(self, page):
        if not page.get("domain"):
            self._invalid("domain is required")
        if page.get("state", "DRAFT") not in {"DRAFT", "PUBLISHED"}:
            self._invalid("invalid state")
        name = page.get("display_name") or ""
        if (
            not name.strip()
            or any(ord(c) < 32 or ord(c) == 127 for c in name)
            or len(name.strip().encode("utf-16-le")) > 400
        ):
            self._invalid("invalid display_name")
        page_type = page.get("page_type") or "DEFAULT"
        if page_type not in {"DEFAULT", "CLASS", "PROPERTY", "RELATIONSHIP"}:
            self._invalid("invalid page_type")
        if page_type == "CLASS" and not (page.get("description") or "").strip():
            self._invalid("CLASS requires description")
        if page_type == "PROPERTY" and (not page.get("datatype") or not page.get("applies_to")):
            self._invalid("PROPERTY requires datatype and applies_to")
        if page_type == "RELATIONSHIP" and (not page.get("origin") or not page.get("destination")):
            self._invalid("RELATIONSHIP requires origin and destination")
        mapping = page.get("data_mapping")
        if (
            page.get("column") is not None
            and (mapping or {}).get("asset_type") != "ASSET_TYPE_UC_TABLE"
        ):
            self._invalid("column requires table data_mapping")
        if mapping and (
            mapping.get("asset_type") != "ASSET_TYPE_UC_TABLE" or not mapping.get("asset_id")
        ):
            self._invalid("data_mapping requires a table")
        if any(
            not value.strip() or len(value.strip().encode("utf-16-le")) > 400
            for value in page.get("synonyms") or []
        ):
            self._invalid("invalid synonym")
        if len(page.get("synonyms") or []) > 50:
            self._invalid("too many synonyms")
        typed = {
            "datatype",
            "applies_to",
            "data_mapping",
            "column",
            "origin",
            "destination",
            "cardinality",
            "axioms",
        }
        allowed = {
            "PROPERTY": {"datatype", "applies_to", "data_mapping", "column"},
            "RELATIONSHIP": {"origin", "destination", "cardinality", "axioms"},
        }.get(page_type, set())
        if any(page.get(field) is not None for field in typed - allowed):
            self._invalid("typed field invalid for page_type")

    def _check_link(self, page, category, asset_type, asset_id, asset_scope_id):
        if not asset_id:
            self._invalid("asset_id is required")
        if asset_scope_id not in (None, "metastore"):
            self._invalid("asset_scope_id must equal metastore ID")
        if category not in {"SOURCE", "RELATED_ASSETS", *self._LINK_OWNER}:
            self._invalid("invalid category")
        if asset_type not in {
            "ASSET_TYPE_UC_TABLE",
            "ASSET_TYPE_ACCOUNT_PAGE",
            "ASSET_TYPE_EXTERNAL_URL",
        }:
            self._invalid("invalid asset_type")
        required = self._LINK_OWNER.get(category)
        if required and page.get("page_type", "DEFAULT") != required:
            self._invalid("category requires " + required)
        if category == "DATA_MAPPING" and asset_type != "ASSET_TYPE_UC_TABLE":
            self._invalid("DATA_MAPPING requires a table")
        if required and category != "DATA_MAPPING" and asset_type != "ASSET_TYPE_ACCOUNT_PAGE":
            self._invalid("typed relationship requires a page")
        if asset_type == "ASSET_TYPE_EXTERNAL_URL" and (
            not _is_http_url(asset_id) or len(asset_id) > 2048
        ):
            self._invalid("invalid external URL")
        if asset_type == "ASSET_TYPE_ACCOUNT_PAGE":
            target = self.get_page(
                asset_id if asset_id.startswith("pages/") else "pages/" + asset_id
            )
            if target["name"] == page["name"]:
                self._invalid("page cannot link itself")
            if required and target.get("page_type", "DEFAULT") != required:
                self._invalid("typed relationship target has wrong page_type")

    @staticmethod
    def _normalize(page):
        page["display_name"] = page["display_name"].strip()
        if "synonyms" in page:
            page["synonyms"] = sorted({v.strip() for v in (page["synonyms"] or []) if v.strip()})

    def update_page(self, name, fields):
        if not fields or not set(fields) <= self._UPDATE_FIELDS:
            self._invalid("invalid update mask")
        record = self.get_page(name)
        updated = {**record, **fields}
        self._check_page(updated)
        self._normalize(updated)
        record.update(updated)
        self.page_writes.append(("update", {"name": name, **fields}))
        if fields.get("state") == "PUBLISHED":
            self.published.append(name)
        return record

    def create_page(self, domain, display_name, **fields):
        name = f"pages/{len(self.stored) + 1:04d}"
        record = {
            "name": name,
            "domain": domain,
            "display_name": display_name,
            "state": fields.pop("state", "DRAFT"),
            "page_type": fields.pop("page_type", "DEFAULT"),
            **fields,
        }
        self._check_page(record)
        self._normalize(record)
        self.stored[name] = {"type": "page", "name": name, "record": record}
        self.page_writes.append(("create", record.copy()))
        return record

    def list_page_asset_links(self, page, category):
        return list(self.page_links.get((page, category), []))

    def create_page_asset_link(self, page, category, asset_type, asset_id, *, asset_scope_id=None):
        self._check_link(self.get_page(page), category, asset_type, asset_id, asset_scope_id)
        link = {
            "asset_type": asset_type,
            "asset_id": asset_id,
            "asset_scope_id": asset_scope_id or "metastore",
        }
        existing = self.page_links.setdefault((page, category), [])
        if link not in existing:
            existing.append(link)
            self.page_writes.append(("link", link.copy()))
        return link


def run_import(tmp_path, body, client, **kwargs):
    path = write_ontology(tmp_path, body)
    return import_rdf(path, client=client, domain=client.domain, **kwargs)


def plans(tmp_path, body, client=None, **kwargs):
    path = write_ontology(tmp_path, body)
    graph = load_graph(path)
    if client is not None:
        kwargs.setdefault("domain", client.domain)
    return plan_import(graph, client=client, **kwargs)


def page_by_prefix(report, local):
    for page in report.pages:
        if page.external_id.endswith(f"#{local}") or page.external_id.endswith(f"/{local}"):
            return page
    raise AssertionError(f"no page for {local}: {[p.external_id for p in report.pages]}")


# The core package must import, and the connector must fail clearly, without rdflib.


def test_core_package_imports_without_rdflib():
    code = (
        "import sys; import unitycatalog.knowledge.connectors.markdown_folder; "
        "assert 'rdflib' not in sys.modules, 'rdflib leaked into the core import'"
    )
    subprocess.run([sys.executable, "-I", "-c", code], check=True)


def test_missing_rdflib_gives_a_clear_error(monkeypatch):
    import builtins

    import unitycatalog.knowledge.connectors.rdf as rdf

    monkeypatch.setattr(rdf, "rdflib", None)
    real_import = builtins.__import__

    def broken_import(name, *args, **kwargs):
        if name == "rdflib":
            raise ImportError("no rdflib here")
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", broken_import)
    with pytest.raises(MissingRdfExtra, match="rdf extra"):
        rdf._require_rdflib()


# Page types and metadata.


def test_class_property_relationship_and_concept_types(tmp_path):
    body = """
ex:Customer a owl:Class ; rdfs:label "Customer" ;
  skos:definition "A person or company that buys goods" .
ex:accountTier a owl:DatatypeProperty ;
  rdfs:label "Account tier" ; rdfs:domain ex:Customer ; rdfs:range xsd:string .
ex:placedBy a owl:ObjectProperty ;
  rdfs:label "placed by" ; rdfs:domain ex:Order ; rdfs:range ex:Customer .
ex:Order a owl:Class ; rdfs:label "Order" ; skos:definition "A customer order." .
ex:churn a skos:Concept ; skos:prefLabel "Churn" .
"""
    report = plans(tmp_path, body)
    types = {page.content.get("page_type", "DEFAULT") for page in report.pages}
    assert types == {"CLASS", "PROPERTY", "RELATIONSHIP", "DEFAULT"}
    customer = page_by_prefix(report, "Customer")
    assert customer.content["display_name"] == "Customer"
    assert customer.content["description"] == "A person or company that buys goods"
    assert "body" not in customer.content


def test_synonyms_description_and_body_sources(tmp_path):
    body = """
ex:churn a skos:Concept ;
  skos:prefLabel "Churn" ;
  skos:altLabel "attrition", "logo loss" ;
  skos:definition "Customers who stopped buying" ;
  skos:scopeNote "Measured over 90 days." .
"""
    report = plans(tmp_path, body)
    (churn,) = report.pages
    assert churn.content["synonyms"] == ["attrition", "logo loss"]
    assert churn.content["description"] == "Customers who stopped buying"
    assert churn.content["body"] == "Measured over 90 days."


def test_domain_from_in_scheme_and_fallback_to_flag(tmp_path):
    body = """
ex:Customer a owl:Class ; rdfs:label "Customer" ; skos:definition "d" ;
  skos:inScheme <https://ontology.example/domains/customers> .
ex:Order a owl:Class ; rdfs:label "Order" ; skos:definition "d" .
"""
    client = FakeClient()
    report = plans(tmp_path, body, client=client)
    assert {p.external_id.rsplit("/", 1)[-1] for p in report.pages} == {"Customer", "Order"}

    # An inScheme that names no existing domain falls back to --domain; with neither,
    # and no source domain, the page is reported and dropped.
    lone = write_ontology(
        tmp_path,
        'ex:Lone a owl:Class ; rdfs:label "Lone" ; skos:definition "d" .\n',
        name="lone.ttl",
    )
    graph = load_graph(lone)
    report = plan_import(graph, client=client)
    assert report.pages == []
    assert [p.kind for p in report.problems] == ["no_domain"]
    graph = load_graph(lone)
    report = plan_import(graph, domain="customers", client=client)
    assert len(report.pages) == 1


def test_domain_mismatch_with_the_requested_domain_is_reported(tmp_path):
    body = 'ex:Customer a owl:Class ; rdfs:label "Customer" ; skos:definition "d" ; skos:inScheme <https://example.org/domains/revenue> .\n'
    client = FakeClient(domains=("customers", "revenue"))
    report = plans(tmp_path, body, client=client, domain="customers")
    assert report.pages == []
    assert report.problems[0].kind == "wrong_domain"


# Property fields.


def test_property_datatype_applies_to_and_column(tmp_path):
    body = """
ex:Customer a owl:Class ; rdfs:label "Customer" ; skos:definition "d" ;
  uc:mapsTo <https://catalog.example.com/uc/tables/t1> .
ex:accountTier a owl:DatatypeProperty ;
  rdfs:label "Account tier" ; rdfs:domain ex:Customer ; rdfs:range xsd:integer ;
  uc:mapsTo <https://catalog.example.com/uc/tables/t1> ;
  uc:mapsToColumn "segment" .
"""
    client = FakeClient()
    report = plans(tmp_path, body, client=client)
    (prop,) = [p for p in report.pages if p.content["page_type"] == "PROPERTY"]
    assert prop.content["applies_to"] == "external_ids/https://ontology.example/Customer"
    assert prop.content["datatype"] == "INT"
    assert prop.content["data_mapping"] == {
        "asset_type": "ASSET_TYPE_UC_TABLE",
        "asset_id": "acme_enterprise.sales.customers",
    }
    assert prop.content["column"] == "segment"
    # DATA_MAPPING is a CLASS-only link category: the property carries its
    # grounding as the data_mapping field, never as an asset link.
    assert "asset_links" not in prop.content


def test_property_data_mapping_outside_its_class_is_reported(tmp_path):
    body = """
ex:Customer a owl:Class ; rdfs:label "Customer" ; skos:definition "d" ;
  uc:mapsTo <https://catalog.example.com/uc/tables/t1> .
ex:Order a owl:Class ; rdfs:label "Order" ; skos:definition "d" ;
  uc:mapsTo <https://catalog.example.com/uc/tables/t2> .
ex:stray a owl:DatatypeProperty ; rdfs:label "stray" ;
  rdfs:domain ex:Order ; rdfs:range xsd:string ;
  uc:mapsTo <https://catalog.example.com/uc/tables/t1> ;
  uc:mapsToColumn "segment" .
"""
    client = FakeClient()
    report = plans(tmp_path, body, client=client)
    stray = page_by_prefix(report, "stray")
    assert "data_mapping" not in stray.content
    assert "column" not in stray.content
    assert any(
        problem.kind == "unresolved_table" and "does not map" in problem.detail
        for problem in report.problems
    )


@pytest.mark.parametrize(
    "xsd,datatype",
    [
        ("xsd:string", "STRING"),
        ("xsd:decimal", "DECIMAL"),
        ("xsd:double", "FLOAT"),
        ("xsd:boolean", "BOOLEAN"),
        ("xsd:date", "DATE"),
        ("xsd:dateTime", "DATETIME"),
        ("xsd:anyURI", "URI"),
    ],
)
def test_datatype_range_mapping(tmp_path, xsd, datatype):
    body = f"""
ex:Customer a owl:Class ; rdfs:label "Customer" ; skos:definition "d" .
ex:p a owl:DatatypeProperty ; rdfs:label "p" ; rdfs:domain ex:Customer ; rdfs:range {xsd} .
"""
    report = plans(tmp_path, body)
    (prop,) = [p for p in report.pages if p.content["page_type"] == "PROPERTY"]
    assert prop.content["datatype"] == datatype


def test_property_with_unknown_class_or_bad_column_is_dropped(tmp_path):
    body = """
ex:Customer a owl:Class ; rdfs:label "Customer" ; skos:definition "d" ;
  uc:mapsTo <https://catalog.example.com/uc/tables/t1> .
ex:ghost a owl:DatatypeProperty ; rdfs:label "ghost" ;
  rdfs:domain ex:Missing ; rdfs:range xsd:string .
ex:badColumn a owl:DatatypeProperty ; rdfs:label "bad column" ;
  rdfs:domain ex:Customer ; rdfs:range xsd:string ;
  uc:mapsTo <https://catalog.example.com/uc/tables/t1> ; uc:mapsToColumn "nope" .
"""
    client = FakeClient()
    report = plans(tmp_path, body, client=client)
    # A property whose class is missing is dropped; a property with a column the
    # table doesn't have is written without the column, and both are reported.
    assert {p.content.get("page_type") for p in report.pages} == {"CLASS", "PROPERTY"}
    kinds = sorted(problem.kind for problem in report.problems)
    assert kinds == ["missing_class", "unresolved_column"]
    assert (
        "does not exist" in [p.detail for p in report.problems if p.kind == "unresolved_column"][0]
    )


# Relationships.


def test_relationship_origin_destination_and_cardinality(tmp_path):
    body = """
ex:Customer a owl:Class ; rdfs:label "Customer" ; skos:definition "d" .
ex:Order a owl:Class ; rdfs:label "Order" ; skos:definition "d" .
ex:Invoice a owl:Class ; rdfs:label "Invoice" ; skos:definition "d" .
ex:placedBy a owl:ObjectProperty, owl:FunctionalProperty ;
  rdfs:label "placed by" ; rdfs:domain ex:Order ; rdfs:range ex:Customer .
ex:hasLine a owl:ObjectProperty, owl:FunctionalProperty, owl:InverseFunctionalProperty ;
  rdfs:label "has line" ; rdfs:domain ex:Order ; rdfs:range ex:Invoice .
ex:shaped a owl:ObjectProperty ;
  rdfs:label "shaped" ; rdfs:domain ex:Order ; rdfs:range ex:Invoice ;
  sh:maxCount 1 .
ex:loose a owl:ObjectProperty ;
  rdfs:label "loose" ; rdfs:domain ex:Order ; rdfs:range ex:Invoice .
"""
    report = plans(tmp_path, body)
    cardinalities = {
        local(page.external_id): page.content.get("cardinality")
        for page in report.pages
        if page.content["page_type"] == "RELATIONSHIP"
    }
    assert cardinalities == {
        "placedBy": "MANY_TO_ONE",
        "hasLine": "ONE_TO_ONE",
        "shaped": "MANY_TO_ONE",
        "loose": None,
    }


def test_relationship_axioms_carry_the_remaining_statements(tmp_path):
    body = """
ex:Customer a owl:Class ; rdfs:label "Customer" ; skos:definition "d" .
ex:Order a owl:Class ; rdfs:label "Order" ; skos:definition "d" .
ex:placedBy a owl:ObjectProperty ;
  rdfs:label "placed by" ; rdfs:domain ex:Order ; rdfs:range ex:Customer ;
  owl:inverseOf ex:placed .
"""
    report = plans(tmp_path, body)
    (rel,) = [p for p in report.pages if p.content["page_type"] == "RELATIONSHIP"]
    assert "inverseOf" in rel.content["axioms"]
    assert "label" not in rel.content["axioms"]


def test_relationship_without_endpoints_is_reported(tmp_path):
    body = """
ex:Customer a owl:Class ; rdfs:label "Customer" ; skos:definition "d" .
ex:orphan a owl:ObjectProperty ; rdfs:label "orphan" ; rdfs:domain ex:Customer .
"""
    report = plans(tmp_path, body)
    assert {p.content.get("page_type") for p in report.pages} == {"CLASS"}
    assert [p.kind for p in report.problems] == ["missing_endpoint"]


# Relations and links.


def test_class_relations_become_page_links(tmp_path):
    body = """
ex:Customer a owl:Class ; rdfs:label "Customer" ; skos:definition "d" .
ex:RetailCustomer a owl:Class ; rdfs:label "Retail customer" ; skos:definition "d" ;
  rdfs:subClassOf ex:Customer .
ex:Party a owl:Class ; rdfs:label "Party" ; skos:definition "d" .
ex:Customer owl:equivalentClass ex:Party .
ex:OldCustomer a owl:Class ; rdfs:label "Old customer" ; skos:definition "d" .
ex:Customer dcterms:replaces ex:OldCustomer .
"""
    report = plans(tmp_path, body)
    retail = page_by_prefix(report, "RetailCustomer")
    customer = page_by_prefix(report, "Customer")
    retail_links = {
        (link["category"], local(link["asset_id"])) for link in retail.content["asset_links"]
    }
    customer_links = {
        (link["category"], local(link["asset_id"])) for link in customer.content["asset_links"]
    }
    assert retail_links == {("CHILD_OF", "Customer")}
    assert customer_links == {("EQUIVALENT_TO", "Party"), ("REPLACES", "OldCustomer")}


def test_relationship_relations_become_page_links(tmp_path):
    body = """
ex:Customer a owl:Class ; rdfs:label "Customer" ; skos:definition "d" .
ex:Order a owl:Class ; rdfs:label "Order" ; skos:definition "d" .
ex:placedBy a owl:ObjectProperty ; rdfs:label "placed by" ;
  rdfs:domain ex:Order ; rdfs:range ex:Customer .
ex:orderedBy a owl:ObjectProperty ; rdfs:label "ordered by" ;
  rdfs:domain ex:Order ; rdfs:range ex:Customer ;
  rdfs:subPropertyOf ex:placedBy .
ex:boughtBy a owl:ObjectProperty ; rdfs:label "bought by" ;
  rdfs:domain ex:Order ; rdfs:range ex:Customer ;
  owl:equivalentProperty ex:placedBy .
"""
    report = plans(tmp_path, body)
    ordered = page_by_prefix(report, "orderedBy")
    bought = page_by_prefix(report, "boughtBy")
    assert any(
        link["category"] == "CHILD_RELATIONSHIP_OF" for link in ordered.content["asset_links"]
    )
    assert any(
        link["category"] == "EQUIVALENT_RELATIONSHIP" for link in bought.content["asset_links"]
    )


def test_see_also_and_source_become_links(tmp_path):
    body = """
ex:Customer a owl:Class ; rdfs:label "Customer" ; skos:definition "d" ;
  rdfs:seeAlso <https://docs.example/customers> ;
  skos:related ex:Order ;
  dcterms:source <https://wiki.example.com/crm> .
ex:Order a owl:Class ; rdfs:label "Order" ; skos:definition "d" .
"""
    client = FakeClient()
    report = plans(tmp_path, body, client=client)
    customer = page_by_prefix(report, "Customer")
    links = {(link["category"], link["asset_id"]) for link in customer.content["asset_links"]}
    assert links == {
        ("RELATED_ASSETS", "https://docs.example/customers"),
        ("RELATED_ASSETS", "external_ids/https://ontology.example/Order"),
        ("SOURCE", "https://wiki.example.com/crm"),
    }


# Table and column grounding.


def test_table_grounding_by_full_name_iri_and_label(tmp_path):
    body = """
ex:Customer a owl:Class ; rdfs:label "Customer" ; skos:definition "d" ;
  uc:mapsTo <https://catalog.example.com/uc/tables/t1> .
<https://catalog.example.com/uc/tables/t4> a uc:Table ; rdfs:label "acme_enterprise.sales.orders" .
ex:Order a owl:Class ; rdfs:label "Order" ; skos:definition "d" ;
  uc:tableSemanticAssignment <https://catalog.example.com/uc/tables/t4> .
ex:Invoice a owl:Class ; rdfs:label "Invoice" ; skos:definition "d" ;
  uc:mapsTo <https://catalog.example.com/uc/tables/t2> .
<https://catalog.example.com/uc/tables/t2> uc:fullName "acme_enterprise.finance.invoices" .
"""
    client = FakeClient(
        tables=TABLE_ROWS
        + [
            {
                "table_id": "t9",
                "full_name": "acme_enterprise.finance.invoices",
                "columns": [],
            }
        ]
    )
    report = plans(tmp_path, body, client=client)
    mappings = {
        local(page.external_id): sorted(
            link["asset_id"] for link in page.content.get("asset_links", [])
        )
        for page in report.pages
    }
    assert mappings == {
        "Customer": ["acme_enterprise.sales.customers"],
        "Order": ["acme_enterprise.sales.orders"],
        "Invoice": ["acme_enterprise.finance.invoices"],
    }


def test_table_iri_without_a_node_resolves_by_metastore_scan(tmp_path):
    body = """
ex:Customer a owl:Class ; rdfs:label "Customer" ; skos:definition "d" ;
  uc:mapsTo <https://catalog.example.com/uc/tables/t2> .
"""
    client = FakeClient()
    report = plans(tmp_path, body, client=client)
    customer = page_by_prefix(report, "Customer")
    assert customer.content["asset_links"][0]["asset_id"] == "acme_enterprise.sales.orders"


def test_workspace_objects_and_unknown_tables_are_reported(tmp_path):
    body = """
ex:Customer a owl:Class ; rdfs:label "Customer" ; skos:definition "d" ;
  uc:mapsTo <https://catalog.example.com/dashboards/42> ;
  uc:mapsTo <https://catalog.example.com/uc/tables/ghost> .
"""
    client = FakeClient()
    report = plans(tmp_path, body, client=client)
    kinds = sorted(problem.kind for problem in report.problems)
    assert kinds == ["unresolved_table", "workspace_object"]


def test_rr_grounding_terms(tmp_path):
    body = """
ex:Customer a owl:Class ; rdfs:label "Customer" ; skos:definition "d" ;
  rr:logicalTable [ rr:tableName "acme_enterprise.sales.customers" ] .
ex:tier a owl:DatatypeProperty ; rdfs:label "tier" ;
  rdfs:domain ex:Customer ; rdfs:range xsd:string ;
  rr:logicalTable [ rr:tableName "acme_enterprise.sales.customers" ] ;
  rr:column "segment" .
"""
    client = FakeClient()
    report = plans(tmp_path, body, client=client)
    customer = page_by_prefix(report, "Customer")
    assert customer.content["asset_links"][0]["asset_id"] == "acme_enterprise.sales.customers"
    (prop,) = [p for p in report.pages if p.content["page_type"] == "PROPERTY"]
    assert prop.content["column"] == "segment"


# Unsupported constructs.


def test_unsupported_constructs_are_reported_and_skipped(tmp_path):
    body = """
ex:Customer a owl:Class ; rdfs:label "Customer" ; skos:definition "d" ;
  rdfs:subClassOf [
    a owl:Restriction ;
    owl:onProperty ex:tier ;
    owl:someValuesFrom xsd:string
  ] .
<https://ontology.example> owl:imports <https://other.example/ontology> .
ex:Widget a owl:Class ; rdfs:label "Widget" ; skos:definition "d" ;
  foaf:age "old" .
"""
    report = plans(tmp_path, body)
    kinds = sorted(problem.kind for problem in report.problems)
    assert "unsupported" in kinds
    details = [problem.detail for problem in report.problems if problem.kind == "unsupported"]
    assert any("owl:Restriction" in detail for detail in details)
    assert any("owl:imports" in detail for detail in details)
    assert any("foaf" in detail for detail in details)
    assert {local(page.external_id) for page in report.pages} == {"Customer", "Widget"}


# Snippets: the export round trip.


# The full run: writing, dry run, publishing, idempotency.


def test_reimport_of_the_same_file_is_all_unchanged(tmp_path):
    body = (
        """
ex:Customer a owl:Class ; rdfs:label "Customer" ; skos:definition "d" ;
  uc:mapsTo <https://catalog.example.com/uc/tables/t1> .
ex:Order a owl:Class ; rdfs:label "Order" ; skos:definition "d" ;
  uc:mapsTo <https://catalog.example.com/uc/tables/t2> .
ex:placedBy a owl:ObjectProperty, owl:FunctionalProperty ;
  rdfs:label "placed by" ; rdfs:domain ex:Order ; rdfs:range ex:Customer ;
  owl:inverseOf ex:placed .
ex:tier a owl:DatatypeProperty ; rdfs:label "tier" ;
  rdfs:domain ex:Customer ; rdfs:range xsd:string ;
  uc:mapsTo <https://catalog.example.com/uc/tables/t1> ; uc:mapsToColumn "segment" .
ex:churn a skos:Concept ; skos:prefLabel "Churn" .
<https://catalog.example.com/uc/snippets/s1> a uc:Snippet ;
  uc:kind uc:MetricDefinition ;
  skos:prefLabel "Net revenue" ;
  dcterms:subject <https://catalog.example.com/uc/tables/t1> ;
  dcterms:source <https://wiki.example.com/metrics> ;
  uc:sql [ uc:expression "SUM(a - r)" ] .
"""
        + _TABLES
    )
    client = FakeClient()
    first = run_import(tmp_path, body, client)
    assert first.counts == {"CREATED": 5, "UPDATED": 0, "UNCHANGED": 0, "DROPPED": 1}
    second = run_import(tmp_path, body, client)
    assert second.counts == {"CREATED": 0, "UPDATED": 0, "UNCHANGED": 5, "DROPPED": 1}


def test_publish_updates_page_state_after_the_run(tmp_path):
    body = 'ex:Customer a owl:Class ; rdfs:label "Customer" ; skos:definition "d" .\n'
    client = FakeClient()
    report = run_import(tmp_path, body, client, publish=True)
    assert report.published == 1
    assert all(record["record"]["state"] == "PUBLISHED" for record in client.stored.values())


def test_dry_run_writes_nothing_and_reports_changes(tmp_path):
    body = (
        """
ex:Customer a owl:Class ; rdfs:label "Customer" ; skos:definition "d" ;
  uc:mapsTo <https://catalog.example.com/uc/tables/ghost> .
ex:tier a owl:DatatypeProperty ; rdfs:label "tier" ;
  rdfs:domain ex:Customer ; rdfs:range xsd:string .
"""
        + _TABLES
    )
    client = FakeClient()
    report = run_import(tmp_path, body, client, dry_run=True)
    assert client.page_writes == []
    assert report.created == ["page Customer", "page tier"]
    assert report.updated == []
    assert "unresolved_table" in [problem.kind for problem in report.problems]
    assert any("not in this metastore" in reason for reason in report.dropped)

    # A second dry run also makes no page writes.
    client2 = FakeClient()
    run_import(tmp_path, body, client2)
    client2.page_writes.clear()
    report2 = run_import(tmp_path, body, client2, dry_run=True)
    assert client2.page_writes == []
    assert report2.created == []
    # The stored pages match on the fields the API exposes.
    assert len(report2.unchanged) == 2
    assert report2.updated == []
    assert len(report2.dropped) == 1 and "not in this metastore" in report2.dropped[0]


def test_custom_uc_namespace_is_honoured(tmp_path):
    ns = "https://example.com/vocab#"
    path = tmp_path / "custom.ttl"
    path.write_text(
        f"""
@prefix ex: <https://ontology.example/> .
@prefix owl: <http://www.w3.org/2002/07/owl#> .
@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .
@prefix v: <{ns}> .
@prefix rr: <http://www.w3.org/ns/r2rml#> .
@prefix skos: <http://www.w3.org/2004/02/skos/core#> .
ex:Customer a owl:Class ; rdfs:label "Customer" ; skos:definition "d" ;
  v:mapsTo [ v:fullName "acme_enterprise.sales.customers" ] .
ex:tier a owl:DatatypeProperty ; rdfs:label "tier" ;
  rdfs:domain ex:Customer ; rdfs:range <http://www.w3.org/2001/XMLSchema#string> ;
  v:mapsTo [ v:fullName "acme_enterprise.sales.customers" ] ;
  rr:column "segment" .
""",
        encoding="utf-8",
    )
    client = FakeClient()
    report = import_rdf(path, domain=client.domain, client=client, uc_namespace=ns)
    assert report.counts == {"CREATED": 2, "UPDATED": 0, "UNCHANGED": 0, "DROPPED": 0}
    (prop,) = [p for p in report.pages if p.content.get("page_type") == "PROPERTY"]
    assert prop.content["data_mapping"] == {
        "asset_type": "ASSET_TYPE_UC_TABLE",
        "asset_id": "acme_enterprise.sales.customers",
    }
    assert prop.content["column"] == "segment"


def test_export_round_trip_of_typed_pages(tmp_path):
    """A typed-page fixture in the Turtle export's shape maps back with types and fields."""
    body = """
<https://catalog.example.com/uc/domains/customers> a skos:ConceptScheme, uc:Domain ;
  skos:prefLabel "customers" .
<https://catalog.example.com/uc/tables/t1> a uc:Table ;
  uc:fullName "acme_enterprise.sales.customers" .
<https://catalog.example.com/uc/pages/p1> a skos:Concept, uc:Page, owl:Class ;
  skos:inScheme <https://catalog.example.com/uc/domains/customers> ;
  skos:prefLabel "Customer" ;
  skos:altLabel "Client" ;
  skos:definition "A person or company that buys goods." ;
  skos:scopeNote "Segmented by revenue band." ;
  uc:mapsTo <https://catalog.example.com/uc/tables/t1> ;
  uc:state uc:Draft ;
  dcterms:created "2026-12-01T08:00:00Z"^^xsd:dateTime .
<https://catalog.example.com/uc/pages/p2> a skos:Concept, uc:Page, owl:DatatypeProperty ;
  skos:inScheme <https://catalog.example.com/uc/domains/customers> ;
  skos:prefLabel "Account tier" ;
  skos:definition "The customer's revenue band." ;
  rdfs:domain <https://catalog.example.com/uc/pages/p1> ;
  rdfs:range xsd:string ;
  uc:mapsTo <https://catalog.example.com/uc/tables/t1> ;
  uc:mapsToColumn "segment" ;
  uc:state uc:Draft .
<https://catalog.example.com/uc/pages/p3> a skos:Concept, uc:Page, owl:ObjectProperty, owl:FunctionalProperty ;
  skos:inScheme <https://catalog.example.com/uc/domains/customers> ;
  skos:prefLabel "placed by" ;
  rdfs:domain <https://catalog.example.com/uc/pages/p4> ;
  rdfs:range <https://catalog.example.com/uc/pages/p1> ;
  uc:axioms "<https://catalog.example.com/uc/pages/p3> owl:inverseOf <https://ontology.example/placed> ." ;
  uc:state uc:Draft .
<https://catalog.example.com/uc/pages/p4> a skos:Concept, uc:Page, owl:Class ;
  skos:inScheme <https://catalog.example.com/uc/domains/customers> ;
  skos:prefLabel "Order" ;
  skos:definition "A customer order." .
"""
    client = FakeClient()
    report = plans(tmp_path, body, client=client)
    assert [problem.kind for problem in report.problems if problem.kind != "unsupported"] == []
    by_name = {page.content["display_name"]: page for page in report.pages}
    customer = by_name["Customer"]
    assert customer.external_id == "https://catalog.example.com/uc/pages/p1"
    assert customer.content["page_type"] == "CLASS"
    assert customer.content["synonyms"] == ["Client"]
    assert customer.content["body"] == "Segmented by revenue band."
    assert customer.content["asset_links"] == [
        {
            "category": "DATA_MAPPING",
            "asset_type": "ASSET_TYPE_UC_TABLE",
            "asset_id": "acme_enterprise.sales.customers",
        }
    ]
    tier = by_name["Account tier"]
    assert tier.content["page_type"] == "PROPERTY"
    assert tier.content["applies_to"] == "external_ids/https://catalog.example.com/uc/pages/p1"
    assert tier.content["datatype"] == "STRING"
    assert tier.content["column"] == "segment"
    placed = by_name["placed by"]
    assert placed.content["page_type"] == "RELATIONSHIP"
    assert placed.content["origin"] == "external_ids/https://catalog.example.com/uc/pages/p4"
    assert placed.content["destination"] == "external_ids/https://catalog.example.com/uc/pages/p1"
    assert placed.content["cardinality"] == "MANY_TO_ONE"
    assert "owl:inverseOf" in placed.content["axioms"]

    # And writing it lands typed pages, idempotently.
    client2 = FakeClient()
    first = import_rdf(write_ontology(tmp_path, body), domain=client2.domain, client=client2)
    assert first.counts == {"CREATED": 4, "UPDATED": 0, "UNCHANGED": 0, "DROPPED": 0}
    second = import_rdf(write_ontology(tmp_path, body), domain=client2.domain, client=client2)
    assert second.counts == {"CREATED": 0, "UPDATED": 0, "UNCHANGED": 4, "DROPPED": 0}


def test_axioms_text_is_stable_across_parses(tmp_path):
    body = """
ex:Customer a owl:Class ; rdfs:label "Customer" ; skos:definition "d" .
ex:Order a owl:Class ; rdfs:label "Order" ; skos:definition "d" .
ex:placedBy a owl:ObjectProperty ;
  rdfs:label "placed by" ; rdfs:domain ex:Order ; rdfs:range ex:Customer ;
  owl:inverseOf ex:placed .
"""
    first = plans(tmp_path, body)
    second = plans(tmp_path, body)
    (a,) = [p for p in first.pages if p.content["page_type"] == "RELATIONSHIP"]
    (b,) = [p for p in second.pages if p.content["page_type"] == "RELATIONSHIP"]
    assert a.content["axioms"] == b.content["axioms"]
    assert a.content["axioms"].count(" .") == 1


# The Turtle export's uc:assetLink nodes: preferred over the direct
# predicates, which stay the fallback for files from other tools.


def test_asset_link_nodes_and_direct_predicates_mix_per_link(tmp_path):
    """A file where some links have uc:assetLink nodes and others only direct
    triples keeps both: each direct triple without a node is still a link."""
    body = """
ex:Customer a owl:Class ; rdfs:label "Customer" ; skos:definition "d" ;
  uc:mapsTo <https://catalog.example.com/uc/tables/t1> ;
  rdfs:seeAlso <https://docs.example/customers> ;
  dcterms:source <https://wiki.example.com/crm> ;
  uc:assetLink [ uc:asset <https://catalog.example.com/uc/tables/t2> ;
                 uc:category uc:DataMapping ; uc:assetType uc:UcTable ] ;
  uc:assetLink [ uc:asset <https://docs.example/customers> ;
                 uc:category uc:RelatedAssets ; uc:assetType uc:ExternalUrl ] ;
  uc:assetLink [ uc:asset <https://wiki.example.com/crm> ; uc:category "SOURCE" ] .
"""
    client = FakeClient()
    report = plans(tmp_path, body, client=client)
    customer = page_by_prefix(report, "Customer")
    assert customer.content["asset_links"] == [
        {
            "category": "DATA_MAPPING",
            "asset_type": "ASSET_TYPE_UC_TABLE",
            "asset_id": "acme_enterprise.sales.customers",
        },
        {
            "category": "DATA_MAPPING",
            "asset_type": "ASSET_TYPE_UC_TABLE",
            "asset_id": "acme_enterprise.sales.orders",
        },
        {
            "category": "RELATED_ASSETS",
            "asset_type": "ASSET_TYPE_EXTERNAL_URL",
            "asset_id": "https://docs.example/customers",
        },
        {
            "category": "SOURCE",
            "asset_type": "ASSET_TYPE_EXTERNAL_URL",
            "asset_id": "https://wiki.example.com/crm",
        },
    ]


def test_matching_direct_triples_are_not_duplicated(tmp_path):
    """A direct triple whose asset an uc:assetLink node covers adds nothing."""
    body = """
ex:Customer a owl:Class ; rdfs:label "Customer" ; skos:definition "d" ;
  uc:mapsTo <https://catalog.example.com/uc/tables/t1> ;
  uc:assetLink [ uc:asset <https://catalog.example.com/uc/tables/t1> ;
                 uc:category uc:DataMapping ; uc:assetType uc:UcTable ] ;
  rdfs:seeAlso <https://docs.example/customers> ;
  uc:assetLink [ uc:asset <https://docs.example/customers> ;
                 uc:category uc:RelatedAssets ; uc:assetType uc:ExternalUrl ] .
"""
    client = FakeClient()
    report = plans(tmp_path, body, client=client)
    customer = page_by_prefix(report, "Customer")
    assert customer.content["asset_links"] == [
        {
            "category": "DATA_MAPPING",
            "asset_type": "ASSET_TYPE_UC_TABLE",
            "asset_id": "acme_enterprise.sales.customers",
        },
        {
            "category": "RELATED_ASSETS",
            "asset_type": "ASSET_TYPE_EXTERNAL_URL",
            "asset_id": "https://docs.example/customers",
        },
    ]


def test_asset_link_relations_reference_pages_by_external_id(tmp_path):
    body = """
ex:Customer a owl:Class ; rdfs:label "Customer" ; skos:definition "d" .
ex:Order a owl:Class ; rdfs:label "Order" ; skos:definition "d" .
ex:placedBy a owl:ObjectProperty ; rdfs:label "placed by" ;
  rdfs:domain ex:Order ; rdfs:range ex:Customer ;
  uc:assetLink [ uc:asset ex:orderedBy ; uc:category uc:ChildRelationshipOf ;
                 uc:assetType uc:Page ] .
ex:orderedBy a owl:ObjectProperty ; rdfs:label "ordered by" ;
  rdfs:domain ex:Order ; rdfs:range ex:Customer .
"""
    report = plans(tmp_path, body)
    placed = page_by_prefix(report, "placedBy")
    assert placed.content["asset_links"] == [
        {
            "category": "CHILD_RELATIONSHIP_OF",
            "asset_type": "ASSET_TYPE_ACCOUNT_PAGE",
            "asset_id": "external_ids/https://ontology.example/orderedBy",
        }
    ]


def test_source_link_to_a_table_keeps_its_asset_type(tmp_path):
    """A SOURCE link to a table is not flattened to an external URL, from an
    uc:assetType or, on the direct-predicate fallback, from the IRI's shape."""
    body = (
        _TABLES
        + """
ex:Customer a owl:Class ; rdfs:label "Customer" ; skos:definition "d" ;
  dcterms:source <https://catalog.example.com/uc/tables/t1> ;
  uc:assetLink [ uc:asset <https://catalog.example.com/uc/tables/t2> ;
                 uc:category "SOURCE" ; uc:assetType "ASSET_TYPE_UC_TABLE" ] .
"""
    )
    client = FakeClient()
    report = plans(tmp_path, body, client=client)
    customer = page_by_prefix(report, "Customer")
    assert customer.content["asset_links"] == [
        {
            "category": "SOURCE",
            "asset_type": "ASSET_TYPE_UC_TABLE",
            "asset_id": "acme_enterprise.sales.customers",
        },
        {
            "category": "SOURCE",
            "asset_type": "ASSET_TYPE_UC_TABLE",
            "asset_id": "acme_enterprise.sales.orders",
        },
    ]


def test_external_urls_follow_the_server_rules(tmp_path):
    """D2: an external URL must be an absolute http(s) URL of at most 2048
    characters, and a snippet takes one only as SOURCE. Anything else is
    reported and left out, so the record itself still merges."""
    long_url = "https://wiki.example.com/" + "x" * 2048
    body = f"""
ex:Customer a owl:Class ; rdfs:label "Customer" ; skos:definition "d" ;
  dcterms:source <urn:isbn:0451450523> ;
  rdfs:seeAlso <mailto:team@example.com> , <{long_url}> , <https://wiki.example.com/customers> .
<https://catalog.example.com/uc/snippets/s1> a uc:Snippet ;
  uc:kind uc:BusinessTerm ;
  skos:prefLabel "Customers" ;
  dcterms:subject <https://catalog.example.com/uc/tables/t1> ;
  uc:assetLink [ uc:asset <https://wiki.example.com/related> ;
                 uc:category uc:RelatedAssets ; uc:assetType uc:ExternalUrl ] ;
  dcterms:source <https://wiki.example.com/source> .
"""
    report = plans(tmp_path, _TABLES + body, client=FakeClient())
    customer = page_by_prefix(report, "Customer")
    assert [link["asset_id"] for link in customer.content["asset_links"]] == [
        "https://wiki.example.com/customers"
    ]
    assert len(report.dropped) == 4 and "snippet" in report.dropped[0]
    messages = sorted(p.detail for p in report.problems if p.kind == "unsupported_link")
    assert len(messages) == 3
    assert any("urn:isbn" in m for m in messages)
    assert any("mailto:" in m for m in messages)
    assert any("longer than 2048" in m for m in messages)


def test_an_unplanned_page_iri_is_not_sent_as_a_url(tmp_path):
    """D2: a direct rdfs:seeAlso to an export's page IRI that isn't in the file
    would fall through to a urn: URL; it's reported and left out."""
    body = """
ex:Customer a owl:Class ; rdfs:label "Customer" ; skos:definition "d" ;
  rdfs:seeAlso <urn:unitycatalog:00000000-0000-4000-8000-000000000001:pages/missing> .
"""
    report = plans(tmp_path, body, client=FakeClient())
    assert "asset_links" not in page_by_prefix(report, "Customer").content
    assert [p.kind for p in report.problems] == ["unsupported_link"]


def test_enum_values_accept_the_published_named_individuals(tmp_path):
    """Published asset individuals and literal API enums normalize."""
    from unitycatalog.knowledge.connectors.rdf import _enum_value

    assert _enum_value("https://unitycatalog.io/ns/knowledge#UcTable") == "ASSET_TYPE_UC_TABLE"
    assert (
        _enum_value("https://unitycatalog.io/ns/knowledge#AccountPage") == "ASSET_TYPE_ACCOUNT_PAGE"
    )
    assert (
        _enum_value("https://unitycatalog.io/ns/knowledge#PageAsset") == "ASSET_TYPE_ACCOUNT_PAGE"
    )
    assert (
        _enum_value("https://unitycatalog.io/ns/knowledge#ExternalUrl") == "ASSET_TYPE_EXTERNAL_URL"
    )
    assert _enum_value("https://unitycatalog.io/ns/knowledge#ChildOf") == "CHILD_OF"
    assert _enum_value("ASSET_TYPE_UC_TABLE") == "ASSET_TYPE_UC_TABLE"
    assert _enum_value("CHILD_RELATIONSHIP_OF") == "CHILD_RELATIONSHIP_OF"


# The other input formats parse through the same mapping.


def test_nt_format(tmp_path):
    path = tmp_path / "ontology.nt"
    path.write_text(
        "<https://ontology.example/Customer> "
        "<http://www.w3.org/1999/02/22-rdf-syntax-ns#type> "
        "<http://www.w3.org/2002/07/owl#Class> .\n"
        "<https://ontology.example/Customer> "
        '<http://www.w3.org/2000/01/rdf-schema#label> "Customer" .\n',
        encoding="utf-8",
    )
    client = FakeClient()
    report = import_rdf(path, domain=client.domain, client=client)
    assert report.pages == []  # a CLASS without a description is dropped
    assert any(problem.kind == "no_description" for problem in report.problems)


def test_xml_and_json_ld_formats(tmp_path):
    from unitycatalog.knowledge.connectors.rdf import load_graph

    xml = tmp_path / "ontology.rdf"
    xml.write_text(
        """<?xml version="1.0"?>
<rdf:RDF xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#"
         xmlns:skos="http://www.w3.org/2004/02/skos/core#">
  <skos:Concept rdf:about="https://ontology.example/Churn">
    <skos:prefLabel>Churn</skos:prefLabel>
  </skos:Concept>
</rdf:RDF>
""",
        encoding="utf-8",
    )
    assert len(load_graph(xml)) == 2
    jsonld = tmp_path / "ontology.jsonld"
    jsonld.write_text(
        '{"@context": {"skos": "http://www.w3.org/2004/02/skos/core#"},'
        '"@id": "https://ontology.example/Churn",'
        '"@type": "skos:Concept",'
        '"skos:prefLabel": "Churn"}',
        encoding="utf-8",
    )
    assert len(load_graph(jsonld)) == 2


def test_unknown_format_and_bad_syntax_are_clean_errors(tmp_path):
    import subprocess
    import sys

    bad = tmp_path / "broken.ttl"
    bad.write_text("not turtle @ @@ !!!", encoding="utf-8")
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            "import sys; sys.path.insert(0, 'src'); "
            "from unitycatalog.knowledge.connectors.rdf import load_graph; "
            f"load_graph({str(bad)!r})",
        ],
        capture_output=True,
        text=True,
        cwd=".",
    )
    assert result.returncode != 0
    mystery = tmp_path / "ontology.n3"
    mystery.write_text('<https://a/> <https://b/> "c" .', encoding="utf-8")
    from unitycatalog.knowledge.connectors.rdf import _FORMATS

    assert "n3" not in _FORMATS
    with pytest.raises(ValueError, match="cannot determine the RDF format"):
        load_graph(mystery)


# The typed-page fixture, a hand-written sample export copied verbatim to
# tests/fixtures/typed-page-fixture.ttl: the published typed-page shape and
# mapping in the export vocabulary, with uc:cardinality on the relationships;
# invented UUIDs and names only.


FIXTURE = Path(__file__).parent / "fixtures" / "typed-page-fixture.ttl"


@pytest.fixture
def fixture_client():
    client = FakeClient(
        tables=[
            {
                "table_id": "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
                "full_name": "acme_enterprise.sales.orders",
                "columns": [{"name": "customer_id"}, {"name": "order_ts"}],
            }
        ],
        domains=("operations",),
        domain="domains/operations",
    )
    return client


def test_sample_export_maps_typed_pages(fixture_client):
    report = import_rdf(FIXTURE, domain=fixture_client.domain, client=fixture_client)
    assert [p.kind for p in report.problems if p.kind != "unsupported"] == []
    by_name = {page.content["display_name"]: page for page in report.pages}
    assert len(report.pages) == 11  # 5 classes, 1 property, 5 relationships
    order = by_name["Order"]
    assert order.content["page_type"] == "CLASS"
    links = {(link["category"], link["asset_id"]) for link in order.content["asset_links"]}
    assert links == {
        ("DATA_MAPPING", "acme_enterprise.sales.orders"),
        (
            "CHILD_OF",
            "external_ids/urn:unitycatalog:00000000-0000-4000-8000-000000000001:pages/22222222-2222-4222-8222-222222222222",
        ),
        (
            "EQUIVALENT_TO",
            "external_ids/urn:unitycatalog:00000000-0000-4000-8000-000000000001:pages/bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb",
        ),
        (
            "REPLACES",
            "external_ids/urn:unitycatalog:00000000-0000-4000-8000-000000000001:pages/cccccccc-cccc-4ccc-8ccc-cccccccccccc",
        ),
    }
    customer_id = by_name["Customer ID"]
    assert customer_id.content["page_type"] == "PROPERTY"
    assert customer_id.content["datatype"] == "INT"
    assert customer_id.content["column"] == "customer_id"
    assert customer_id.content["data_mapping"] == {
        "asset_type": "ASSET_TYPE_UC_TABLE",
        "asset_id": "acme_enterprise.sales.orders",
    }
    assert "asset_links" not in customer_id.content
    cardinalities = {
        page.content["display_name"]: page.content.get("cardinality")
        for page in report.pages
        if page.content["page_type"] == "RELATIONSHIP"
    }
    assert cardinalities == {
        "Placed by": "MANY_TO_ONE",
        "Places": "ONE_TO_MANY",
        "Primary order": "ONE_TO_ONE",
        "Associated with": "MANY_TO_MANY",
        "Order owner": None,
    }
    placed = by_name["Placed by"]
    assert (
        placed.content["axioms"]
        == "<urn:unitycatalog:00000000-0000-4000-8000-000000000001:pages/55555555-5555-4555-8555-555555555555> a <http://www.w3.org/2002/07/owl#TransitiveProperty> ."
    )
    relations = {(link["category"], link["asset_id"]) for link in placed.content["asset_links"]}
    assert relations == {
        (
            "CHILD_RELATIONSHIP_OF",
            "external_ids/urn:unitycatalog:00000000-0000-4000-8000-000000000001:pages/99999999-9999-4999-8999-999999999999",
        ),
        (
            "EQUIVALENT_RELATIONSHIP",
            "external_ids/urn:unitycatalog:00000000-0000-4000-8000-000000000001:pages/99999999-9999-4999-8999-999999999999",
        ),
    }


def test_sample_export_reimport_is_all_unchanged(fixture_client):
    first = import_rdf(FIXTURE, domain=fixture_client.domain, client=fixture_client)
    assert first.counts == {"CREATED": 11, "UPDATED": 0, "UNCHANGED": 0, "DROPPED": 0}
    second = import_rdf(FIXTURE, domain=fixture_client.domain, client=fixture_client)
    assert second.counts == {"CREATED": 0, "UPDATED": 0, "UNCHANGED": 11, "DROPPED": 0}


# The export's uc:cardinality named individual is read first; the OWL
# characteristics and sh:maxCount are the fallback for files from other tools.


def test_declared_cardinality_alone(tmp_path):
    body = """
ex:Customer a owl:Class ; rdfs:label "Customer" ; skos:definition "d" .
ex:Order a owl:Class ; rdfs:label "Order" ; skos:definition "d" .
ex:manyToOne a owl:ObjectProperty ; rdfs:label "m1" ;
  rdfs:domain ex:Order ; rdfs:range ex:Customer ; uc:cardinality uc:ManyToOne .
ex:oneToOne a owl:ObjectProperty ; rdfs:label "11" ;
  rdfs:domain ex:Order ; rdfs:range ex:Customer ; uc:cardinality uc:OneToOne .
ex:oneToMany a owl:ObjectProperty ; rdfs:label "1n" ;
  rdfs:domain ex:Order ; rdfs:range ex:Customer ; uc:cardinality uc:OneToMany .
ex:manyToMany a owl:ObjectProperty ; rdfs:label "mn" ;
  rdfs:domain ex:Order ; rdfs:range ex:Customer ; uc:cardinality uc:ManyToMany .
"""
    report = plans(tmp_path, body)
    cardinalities = {
        page.content["display_name"]: page.content.get("cardinality")
        for page in report.pages
        if page.content["page_type"] == "RELATIONSHIP"
    }
    assert cardinalities == {
        "m1": "MANY_TO_ONE",
        "11": "ONE_TO_ONE",
        "1n": "ONE_TO_MANY",
        "mn": "MANY_TO_MANY",
    }
    assert report.problems == []


def test_declared_cardinality_with_the_owl_characteristics(tmp_path):
    """The characteristics agreeing with uc:cardinality add nothing: no
    duplicate cardinality, no stray axioms, no problems."""
    body = """
ex:Customer a owl:Class ; rdfs:label "Customer" ; skos:definition "d" .
ex:Order a owl:Class ; rdfs:label "Order" ; skos:definition "d" .
ex:placedBy a owl:ObjectProperty, owl:FunctionalProperty ;
  rdfs:label "placed by" ; rdfs:domain ex:Order ; rdfs:range ex:Customer ;
  uc:cardinality uc:ManyToOne .
"""
    report = plans(tmp_path, body)
    (rel,) = [p for p in report.pages if p.content["page_type"] == "RELATIONSHIP"]
    assert rel.content["cardinality"] == "MANY_TO_ONE"
    assert "axioms" not in rel.content
    assert report.problems == []


def test_cardinality_conflict_is_reported_and_declared_wins(tmp_path):
    body = """
ex:Customer a owl:Class ; rdfs:label "Customer" ; skos:definition "d" .
ex:Order a owl:Class ; rdfs:label "Order" ; skos:definition "d" .
ex:odd a owl:ObjectProperty, owl:FunctionalProperty ;
  rdfs:label "odd" ; rdfs:domain ex:Order ; rdfs:range ex:Customer ;
  uc:cardinality uc:ManyToMany .
"""
    report = plans(tmp_path, body)
    (rel,) = [p for p in report.pages if p.content["page_type"] == "RELATIONSHIP"]
    assert rel.content["cardinality"] == "MANY_TO_MANY"
    assert any(
        problem.kind == "unsupported" and "uc:cardinality wins" in problem.detail
        for problem in report.problems
    )


def test_owl_characteristics_remain_the_fallback(tmp_path):
    body = """
ex:Customer a owl:Class ; rdfs:label "Customer" ; skos:definition "d" .
ex:Order a owl:Class ; rdfs:label "Order" ; skos:definition "d" .
ex:placedBy a owl:ObjectProperty, owl:FunctionalProperty ;
  rdfs:label "placed by" ; rdfs:domain ex:Order ; rdfs:range ex:Customer .
ex:shaped a owl:ObjectProperty ;
  rdfs:label "shaped" ; rdfs:domain ex:Order ; rdfs:range ex:Customer ;
  sh:maxCount 1 .
ex:loose a owl:ObjectProperty ;
  rdfs:label "loose" ; rdfs:domain ex:Order ; rdfs:range ex:Customer .
"""
    report = plans(tmp_path, body)
    cardinalities = {
        page.content["display_name"]: page.content.get("cardinality")
        for page in report.pages
        if page.content["page_type"] == "RELATIONSHIP"
    }
    assert cardinalities == {"placed by": "MANY_TO_ONE", "shaped": "MANY_TO_ONE", "loose": None}


def test_unknown_declared_cardinality_is_reported(tmp_path):
    body = """
ex:Customer a owl:Class ; rdfs:label "Customer" ; skos:definition "d" .
ex:Order a owl:Class ; rdfs:label "Order" ; skos:definition "d" .
ex:odd a owl:ObjectProperty ; rdfs:label "odd" ;
  rdfs:domain ex:Order ; rdfs:range ex:Customer ; uc:cardinality uc:Sporadic .
"""
    report = plans(tmp_path, body)
    (rel,) = [p for p in report.pages if p.content["page_type"] == "RELATIONSHIP"]
    assert "cardinality" not in rel.content
    assert any("uc:cardinality" in problem.detail for problem in report.problems)


def test_many_to_many_round_trips_through_the_declared_cardinality(tmp_path):
    body = """
ex:Customer a owl:Class ; rdfs:label "Customer" ; skos:definition "d" .
ex:Order a owl:Class ; rdfs:label "Order" ; skos:definition "d" .
ex:peers a owl:ObjectProperty ; rdfs:label "peers" ;
  rdfs:domain ex:Order ; rdfs:range ex:Customer ; uc:cardinality uc:ManyToMany .
"""
    client = FakeClient()
    first = run_import(tmp_path, body, client)
    assert first.counts == {"CREATED": 3, "UPDATED": 0, "UNCHANGED": 0, "DROPPED": 0}
    second = run_import(tmp_path, body, client)
    assert second.counts == {"CREATED": 0, "UPDATED": 0, "UNCHANGED": 3, "DROPPED": 0}


# Every VOCAB.md row maps from its named individual and its literal.


@pytest.mark.parametrize(
    "iri,expected",
    [
        ("uc:BusinessTerm", "BUSINESS_TERM"),
        ("uc:TableSemantics", "TABLE_SEMANTICS"),
        ("uc:MetricDefinition", "METRIC_DEFINITION"),
        ("uc:Dimension", "DIMENSION"),
        ("uc:Filter", "FILTER"),
        ("uc:JoinHint", "JOIN_HINT"),
        ("uc:DataQuality", "DATA_QUALITY"),
        ("uc:ExampleQuery", "EXAMPLE_QUERY"),
        ("uc:Other", "OTHER"),
        ("uc:Imported", "IMPORTED"),
        ("uc:Learned", "LEARNED"),
        ("uc:DraftState", "DRAFT"),
        ("uc:Published", "PUBLISHED"),
        ("uc:SourceLink", "SOURCE"),
        ("uc:RelatedAssets", "RELATED_ASSETS"),
        ("uc:DataMapping", "DATA_MAPPING"),
        ("uc:ChildOf", "CHILD_OF"),
        ("uc:EquivalentTo", "EQUIVALENT_TO"),
        ("uc:Replaces", "REPLACES"),
        ("uc:ChildRelationshipOf", "CHILD_RELATIONSHIP_OF"),
        ("uc:EquivalentRelationship", "EQUIVALENT_RELATIONSHIP"),
        ("uc:UcTable", "ASSET_TYPE_UC_TABLE"),
        ("uc:UcFunction", "FUNCTION"),  # recognised only so the link can be dropped
        ("uc:AccountPage", "ASSET_TYPE_ACCOUNT_PAGE"),
        ("uc:PageAsset", "ASSET_TYPE_ACCOUNT_PAGE"),
        ("uc:ExternalUrl", "ASSET_TYPE_EXTERNAL_URL"),
        ("uc:ManyToOne", "MANY_TO_ONE"),
        ("uc:OneToOne", "ONE_TO_ONE"),
        ("uc:OneToMany", "ONE_TO_MANY"),
        ("uc:ManyToMany", "MANY_TO_MANY"),
    ],
)
def test_vocabulary_rows_from_iri_and_literal(iri, expected):
    from unitycatalog.knowledge.connectors.rdf import _enum_value

    namespace = "https://unitycatalog.io/ns/knowledge#"
    assert _enum_value(namespace + iri.split(":")[1]) == expected
    assert _enum_value(expected) == expected  # the literal API string


def test_all_caps_literals_are_not_mangled(tmp_path):
    body = (
        _TABLES
        + """
<https://catalog.example.com/uc/snippets/s1> a uc:Snippet ;
  uc:kind "METRIC_DEFINITION" ;
  skos:prefLabel "Net revenue" ;
  dcterms:subject <https://catalog.example.com/uc/tables/t1> ;
  dcterms:source <https://wiki.example.com/metrics> ;
  uc:join [ uc:left "acme_enterprise.sales.customers" ; uc:right "acme_enterprise.sales.orders" ;
            uc:cardinality "ONE_TO_MANY" ] .
ex:Customer a owl:Class ; rdfs:label "Customer" ; skos:definition "d" .
ex:Order a owl:Class ; rdfs:label "Order" ; skos:definition "d" .
ex:placedBy a owl:ObjectProperty ; rdfs:label "placed by" ;
  rdfs:domain ex:Order ; rdfs:range ex:Customer ; uc:cardinality "MANY_TO_ONE" .
"""
    )
    client = FakeClient()
    report = plans(tmp_path, body, client=client)
    assert len(report.dropped) == 1 and "snippet" in report.dropped[0]
    (rel,) = [p for p in report.pages if p.content["page_type"] == "RELATIONSHIP"]
    assert rel.content["cardinality"] == "MANY_TO_ONE"


def test_unlabelled_typed_page_is_dropped_and_cascades(tmp_path):
    body = """
ex:Ghost a owl:Class ; skos:definition "d" .
ex:tier a owl:DatatypeProperty ; rdfs:label "tier" ;
  rdfs:domain ex:Ghost ; rdfs:range xsd:string .
ex:Customer a owl:Class ; rdfs:label "Customer" ; skos:definition "d" .
"""
    client = FakeClient()
    report = plans(tmp_path, body, client=client)
    assert {page.content.get("page_type") for page in report.pages} == {"CLASS"}
    assert any("no label" in problem.detail for problem in report.problems)
    assert sorted(problem.kind for problem in report.problems) == [
        "missing_class",
        "unsupported",
    ]


def test_column_iri_alone_grounds_the_data_mapping(tmp_path):
    """A column IRI names its table: the data mapping comes from it, and the
    class-mapping check still applies."""
    body = """
ex:Customer a owl:Class ; rdfs:label "Customer" ; skos:definition "d" ;
  uc:mapsTo <https://catalog.example.com/uc/tables/t1> .
ex:tier a owl:DatatypeProperty ; rdfs:label "tier" ;
  rdfs:domain ex:Customer ; rdfs:range xsd:string ;
  uc:mapsToColumn <https://catalog.example.com/uc/tables/t1/columns/segment> .
"""
    client = FakeClient()
    report = plans(tmp_path, body, client=client)
    (prop,) = [p for p in report.pages if p.content["page_type"] == "PROPERTY"]
    assert prop.content["column"] == "segment"
    assert prop.content["data_mapping"] == {
        "asset_type": "ASSET_TYPE_UC_TABLE",
        "asset_id": "acme_enterprise.sales.customers",
    }


# The CLI's exit codes, exercised through main() with a fake client.


class _UnreachableClient(FakeClient):
    def list_domains(self):
        import httpx

        raise httpx.ConnectError("connection refused")


def test_cli_exit_codes(tmp_path, monkeypatch, capsys):
    import unitycatalog.knowledge.connectors.rdf as rdf

    ontology = tmp_path / "ok.ttl"
    ontology.write_text(
        _PREFIXES
        + _TABLES
        + """
ex:Customer a owl:Class ; rdfs:label "Customer" ; skos:definition "d" ;
  uc:mapsTo <https://catalog.example.com/uc/tables/t1> .
""",
        encoding="utf-8",
    )
    broken = tmp_path / "broken.ttl"
    broken.write_text("not turtle @ @@", encoding="utf-8")
    mystery = tmp_path / "mystery.n3"
    mystery.write_text('<https://a/> <https://b/> "c" .', encoding="utf-8")

    # A dry run and a real run succeed; a bad format, bad syntax and an
    # unreachable server each exit 1 with a message, not a traceback.
    for argv, code, message in [
        (["--domain", "customers", "--file", str(ontology), "--dry-run"], 0, None),
        (["--domain", "customers", "--file", str(ontology)], 0, None),
        (["--domain", "customers", "--file", str(mystery)], 1, "cannot determine the RDF format"),
        (["--domain", "customers", "--file", str(broken)], 1, "error:"),
    ]:
        monkeypatch.setattr(rdf, "KnowledgeClient", lambda *a, **k: FakeClient())
        assert rdf.main(argv) == code
        if message:
            assert message in capsys.readouterr().err
    monkeypatch.setattr(rdf, "KnowledgeClient", lambda *a, **k: _UnreachableClient())
    assert rdf.main(["--domain", "customers", "--file", str(ontology)]) == 1
    assert "error:" in capsys.readouterr().err


def test_second_dry_run_of_read_shaped_records_keeps_everything(tmp_path):
    """R1: the stored records are the server's read form — pages/{page_id}
    references and an explicit DEFAULT page_type — and a second dry run of an
    unchanged file still reads as keep for every page."""
    body = """
ex:Customer a owl:Class ; rdfs:label "Customer" ; skos:definition "d" ;
  uc:mapsTo <https://catalog.example.com/uc/tables/t1> .
ex:Order a owl:Class ; rdfs:label "Order" ; skos:definition "d" .
ex:tier a owl:DatatypeProperty ; rdfs:label "tier" ;
  rdfs:domain ex:Customer ; rdfs:range xsd:string ;
  uc:mapsTo <https://catalog.example.com/uc/tables/t1> ; uc:mapsToColumn "segment" .
ex:placedBy a owl:ObjectProperty, owl:FunctionalProperty ;
  rdfs:label "placed by" ; rdfs:domain ex:Order ; rdfs:range ex:Customer .
ex:churn a skos:Concept ; skos:prefLabel "Churn" .
"""
    client = FakeClient()
    first = run_import(tmp_path, body, client)
    assert first.counts == {"CREATED": 5, "UPDATED": 0, "UNCHANGED": 0, "DROPPED": 0}
    # The stored records really are in the read form.
    stored = next(record for record in client.stored.values() if record["type"] == "page")
    assert stored["record"]["page_type"] in ("DEFAULT", "CLASS")
    report = run_import(tmp_path, body, client, dry_run=True)
    assert report.created == []
    assert report.updated == []
    assert report.dropped == []
    assert len(report.unchanged) == 5


def test_case_different_full_name_resolves(tmp_path):
    body = """
ex:Customer a owl:Class ; rdfs:label "Customer" ; skos:definition "d" ;
  uc:mapsTo <https://catalog.example.com/uc/tables/t1> .
<https://catalog.example.com/uc/tables/t1> uc:fullName "ACME_ENTERPRISE.sales.customers" .
"""
    client = FakeClient(
        tables=[
            {
                "table_id": "t1",
                "full_name": "acme_enterprise.sales.customers",
                "columns": [],
            }
        ]
    )
    report = plans(tmp_path, body, client=client)
    customer = page_by_prefix(report, "Customer")
    assert customer.content["asset_links"] == [
        {
            "category": "DATA_MAPPING",
            "asset_type": "ASSET_TYPE_UC_TABLE",
            "asset_id": "acme_enterprise.sales.customers",
        }
    ]


def test_same_table_through_two_predicates_yields_one_link(tmp_path):
    body = """
ex:Customer a owl:Class ; rdfs:label "Customer" ; skos:definition "d" ;
  uc:mapsTo "acme_enterprise.sales.customers" ;
  uc:tableSemanticAssignment <https://catalog.example.com/uc/tables/t1> .
<https://catalog.example.com/uc/tables/t1> uc:fullName "acme_enterprise.sales.customers" .
"""
    client = FakeClient()
    report = plans(tmp_path, body, client=client)
    customer = page_by_prefix(report, "Customer")
    assert customer.content["asset_links"] == [
        {
            "category": "DATA_MAPPING",
            "asset_type": "ASSET_TYPE_UC_TABLE",
            "asset_id": "acme_enterprise.sales.customers",
        }
    ]


def test_same_page_through_two_predicates_yields_one_link(tmp_path):
    body = """
ex:Customer a owl:Class ; rdfs:label "Customer" ; skos:definition "d" .
ex:Order a owl:Class ; rdfs:label "Order" ; skos:definition "d" ;
  rdfs:seeAlso ex:Customer ;
  skos:related ex:Customer .
"""
    report = plans(tmp_path, body)
    order = page_by_prefix(report, "Order")
    assert order.content["asset_links"] == [
        {
            "category": "RELATED_ASSETS",
            "asset_type": "ASSET_TYPE_ACCOUNT_PAGE",
            "asset_id": "external_ids/https://ontology.example/Customer",
        }
    ]


# Ordered RDF lists for a link's columns and a join hint's keys.

_ORDERED = (
    _TABLES
    + """
<https://catalog.example.com/uc/snippets/ordered> a uc:Snippet ;
  uc:kind uc:JoinHint ;
  skos:prefLabel "Ordered keys and a duplicate column" ;
  dcterms:subject <https://catalog.example.com/uc/tables/t2> ;
  uc:column <https://catalog.example.com/uc/tables/t2/columns/customer_id> ;
  uc:column <https://catalog.example.com/uc/tables/t2/columns/order_id> ;
  uc:assetLink [ uc:asset <https://catalog.example.com/uc/tables/t2> ;
                 uc:category uc:RelatedAssets ; uc:assetType uc:UcTable ;
                 uc:column <https://catalog.example.com/uc/tables/t2/columns/customer_id> ;
                 uc:column <https://catalog.example.com/uc/tables/t2/columns/order_id> ;
                 uc:columns ( <https://catalog.example.com/uc/tables/t2/columns/order_id>
                              <https://catalog.example.com/uc/tables/t2/columns/customer_id>
                              <https://catalog.example.com/uc/tables/t2/columns/order_id> ) ] ;
  uc:join [ uc:left <https://catalog.example.com/uc/tables/t2> ;
            uc:right <https://catalog.example.com/uc/tables/t1> ;
            uc:key _:k0 , _:k1 ;
            uc:keys ( _:k0 _:k1 ) ;
            uc:cardinality uc:ManyToOne ] .
_:k0 uc:leftColumn "segment" ; uc:rightColumn "segment" .
_:k1 uc:leftColumn "customer_id" ; uc:rightColumn "customer_id" .
"""
)


def test_percent_encoded_column_iri_decodes():
    import rdflib

    from unitycatalog.knowledge.connectors.rdf import _column_text

    assert _column_text(rdflib.URIRef("urn:x:tables/t1/columns/order%20date")) == "order date"
    assert _column_text(rdflib.Literal("email")) == "email"


# A real server export of the standard demo stack, copied verbatim to
# tests/fixtures/demo-stack.ttl (generated from UC commit f09435fd). The
# test reads it with the fake client only; nothing is written to the acme
# catalog.

DEMO_STACK = Path(__file__).parent / "fixtures" / "demo-stack.ttl"

_DEMO_TABLES = [
    {
        "table_id": "86422ca0-e686-4f05-823c-c96ce07df366",
        "full_name": "acme.sales.refunds",
        "columns": [{"name": "order_id"}, {"name": "amount"}],
    },
    {
        "table_id": "93e3f80a-c1ef-4488-96b9-172feb99b428",
        "full_name": "acme.sales.customers",
        "columns": [{"name": "customer_id"}, {"name": "email"}],
    },
    {
        "table_id": "e9534b99-1200-4825-839e-dce7c6e2359a",
        "full_name": "acme.sales.orders",
        "columns": [{"name": "order_id"}, {"name": "customer_id"}],
    },
]


def _demo_client():
    client = FakeClient(
        tables=_DEMO_TABLES, domains=("finance", "marketing"), domain="domains/finance"
    )
    client.catalogs = [{"name": "acme"}]
    return client


def test_the_demo_stack_export_is_refused_its_acme_groundings(tmp_path):
    """A real export of the standard demo grounds everything to
    the eval's acme catalog, which the importer refuses, as the generator does.
    No acme table is linked: its 14 snippets are reported and left out, and only
    the one page that grounds nothing is imported."""
    client = _demo_client()
    report = import_rdf(DEMO_STACK, domain=client.domain, client=client)
    assert len(report.dropped) == 14
    content = json.dumps(client.page_writes)
    assert "acme.sales" not in content and "urn:unitycatalog:" not in content
    assert [page.content["display_name"] for page in report.pages] == ["Travel policy"]


def test_a_grounding_to_the_acme_catalog_is_refused(tmp_path):
    body = """
ex:Customer a owl:Class ; rdfs:label "Customer" ; skos:definition "d" ;
  uc:mapsTo "acme.sales.customers" , "acme_enterprise.sales.customers" .
ex:tier a owl:DatatypeProperty ; rdfs:label "tier" ; rdfs:domain ex:Customer ;
  rdfs:range xsd:string ; uc:mapsTo "ACME.sales.customers" ; uc:mapsToColumn "segment" .
"""
    client = FakeClient(
        tables=[*TABLE_ROWS, {"table_id": "a1", "full_name": "acme.sales.customers", "columns": []}]
    )
    report = plans(tmp_path, body, client=client)
    customer = page_by_prefix(report, "Customer")
    assert [link["asset_id"] for link in customer.content["asset_links"]] == [
        "acme_enterprise.sales.customers"
    ]
    assert "data_mapping" not in page_by_prefix(report, "tier").content
    refused = [p.detail for p in report.problems if p.kind == "refused_catalog"]
    assert len(refused) == 2 and all("which the importer refuses" in d for d in refused)


@pytest.mark.parametrize("status, code", [(401, "UNAUTHENTICATED"), (500, "INTERNAL")])
def test_an_api_error_while_resolving_fails_the_import(tmp_path, status, code):
    """Only a 404 (absent) or 403 (unreadable) reads as an unresolved
    table; any other API error fails the run instead of dropping the grounding."""
    client = FakeClient()

    def get_table(full_name):
        raise KnowledgeApiError(status, code, "boom")

    client.get_table = get_table
    body = """
ex:Customer a owl:Class ; rdfs:label "Customer" ; skos:definition "d" ;
  uc:mapsTo "acme_enterprise.sales.other" .
"""
    with pytest.raises(KnowledgeApiError):
        plans(tmp_path, body, client=client)


def test_a_forbidden_table_reads_as_unresolved(tmp_path):
    client = FakeClient()

    def get_table(full_name):
        raise KnowledgeApiError(403, "PERMISSION_DENIED", "no")

    client.get_table = get_table
    body = """
ex:Customer a owl:Class ; rdfs:label "Customer" ; skos:definition "d" ;
  uc:mapsTo "acme_enterprise.sales.other" .
"""
    report = plans(tmp_path, body, client=client)
    assert [p.kind for p in report.problems] == ["unresolved_table"]


_MAX_COUNT = """
ex:Order a owl:Class ; rdfs:label "Order" ; skos:definition "d" .
ex:Invoice a owl:Class ; rdfs:label "Invoice" ; skos:definition "d" .
ex:one a owl:ObjectProperty ;
  rdfs:label "one" ; rdfs:domain ex:Order ; rdfs:range ex:Invoice ; sh:maxCount 1 .
ex:declared a owl:ObjectProperty ;
  rdfs:label "declared" ; rdfs:domain ex:Order ; rdfs:range ex:Invoice ;
  uc:cardinality uc:ManyToOne ; sh:maxCount 1 .
ex:two a owl:ObjectProperty ;
  rdfs:label "two" ; rdfs:domain ex:Order ; rdfs:range ex:Invoice ; sh:maxCount 2 .
"""


def test_max_count_one_is_consumed_and_other_values_stay_in_the_axioms(tmp_path):
    """R2: sh:maxCount 1 becomes the cardinality and never reaches the axioms,
    with or without uc:cardinality; sh:maxCount 2 is kept as an axiom."""
    report = plans(tmp_path, _MAX_COUNT)
    pages = {local(page.external_id): page.content for page in report.pages}
    assert pages["one"]["cardinality"] == "MANY_TO_ONE"
    assert "maxCount" not in pages["one"].get("axioms", "")
    assert pages["declared"]["cardinality"] == "MANY_TO_ONE"
    assert "maxCount" not in pages["declared"].get("axioms", "")
    assert pages["two"].get("cardinality") is None
    assert '<http://www.w3.org/ns/shacl#maxCount> "2"' in pages["two"]["axioms"]


_CYCLIC = """
<https://ontology.example/Order> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <http://www.w3.org/2002/07/owl#Class> .
<https://ontology.example/Order> <http://www.w3.org/2000/01/rdf-schema#label> "Order" .
<https://ontology.example/Order> <http://www.w3.org/2004/02/skos/core#definition> "d" .
<https://ontology.example/r> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <http://www.w3.org/2002/07/owl#ObjectProperty> .
<https://ontology.example/r> <http://www.w3.org/2000/01/rdf-schema#label> "r" .
<https://ontology.example/r> <http://www.w3.org/2000/01/rdf-schema#domain> <https://ontology.example/Order> .
<https://ontology.example/r> <http://www.w3.org/2000/01/rdf-schema#range> <https://ontology.example/Order> .
<https://ontology.example/r> <https://ontology.example/note> _:a .
_:a <https://ontology.example/next> _:b .
_:b <https://ontology.example/next> _:a .
_:b <https://ontology.example/also> _:c .
_:c <https://ontology.example/next> _:a .
"""


def test_axioms_of_cyclic_blank_nodes_are_deterministic(tmp_path):
    """R5: shared and cyclic blank nodes get canonical labels, so two parses of
    the same file give the same axioms and a re-import is UNCHANGED."""
    path = tmp_path / "cyclic.nt"
    path.write_text(_CYCLIC.strip() + "\n", encoding="utf-8")
    texts = set()
    for _ in range(3):
        report = plan_import(load_graph(path))
        (relationship,) = [p for p in report.pages if p.content["page_type"] == "RELATIONSHIP"]
        texts.add(relationship.content["axioms"])
    assert len(texts) == 1
    (text,) = texts
    assert "_:b0" in text and "_:N" not in text
    client = FakeClient(domains=("customers",))
    import_rdf(path, domain=client.domain, client=client)
    assert import_rdf(path, domain=client.domain, client=client).counts == {
        "CREATED": 0,
        "UPDATED": 0,
        "UNCHANGED": 2,
        "DROPPED": 0,
    }


def test_a_record_listing_several_domains_imports_into_any_of_them(tmp_path):
    """D1: a record whose skos:inScheme lists the source's domain second is
    still accepted; one listing only other domains is reported wrong_domain."""
    body = """
<urn:x:domains/customers> a skos:ConceptScheme .
<urn:x:domains/revenue> a skos:ConceptScheme .
ex:Both a skos:Concept ; skos:prefLabel "Both" ;
  skos:inScheme <urn:x:domains/customers> , <urn:x:domains/revenue> .
ex:Other a skos:Concept ; skos:prefLabel "Other" ; skos:inScheme <urn:x:domains/customers> .
"""
    client = FakeClient(domains=("customers", "revenue"), domain="domains/revenue")
    report = plans(tmp_path, body, client=client)
    assert [local(page.external_id) for page in report.pages] == ["Both"]
    assert [p.kind for p in report.problems] == ["wrong_domain"]
    assert "Other" in report.problems[0].detail


@pytest.mark.parametrize(
    "url, accepted",
    [
        ("https://wiki.example.com/customers", True),
        ("http://wiki.example.com:8080/a?b=c#d", True),
        ("https://a.example/%20ok", True),
        ("http://[::1]/x", True),
        ("http://bad_host.example/x", False),
        ("http://?q", False),
        ("https://a.example/%zz", False),
        ("https:///path", False),
        ("ftp://a.example/x", False),
        ("https://a.example/with space", False),
    ],
)
def test_url_check_matches_the_server(url, accepted):
    """The server parses with java.net.URI and needs a host, so an
    underscore host, a missing host or a bad escape fails there."""
    assert _is_http_url(url) is accepted


def test_second_dry_run_reads_the_body_of_listed_pages(tmp_path):
    """Page list items carry no body, so the dry run reads a
    matched page in full; an unchanged body is keep, a changed one update."""
    body = """
ex:churn a skos:Concept ; skos:prefLabel "Churn" ;
  skos:definition "Customers who stopped buying." ;
  skos:scopeNote "Counted monthly, from the last completed order." .
"""
    client = FakeClient()
    run_import(tmp_path, body, client)
    assert all("body" not in record for record in client.list_pages())
    assert run_import(tmp_path, body, client, dry_run=True).unchanged == ["page Churn"]
    changed = body.replace("Counted monthly", "Counted weekly")
    assert run_import(tmp_path, changed, client, dry_run=True).updated == ["page Churn"]


# Merge semantics: publishing a colliding display name fails the item.

_ORDERED_TYPES = """
ex:tier a owl:DatatypeProperty ; rdfs:label "tier" ;
  rdfs:domain ex:Customer ; rdfs:range xsd:string ;
  uc:mapsTo <https://catalog.example.com/uc/tables/t1> ; uc:mapsToColumn "segment" .
ex:placedBy a owl:ObjectProperty ; rdfs:label "placed by" ;
  rdfs:domain ex:Order ; rdfs:range ex:Customer .
ex:churn a skos:Concept ; skos:prefLabel "Churn" .
ex:Customer a owl:Class ; rdfs:label "Customer" ; skos:definition "d" ;
  uc:mapsTo <https://catalog.example.com/uc/tables/t1> .
ex:Order a owl:Class ; rdfs:label "Order" ; skos:definition "d" .
"""


def test_classes_are_sent_first(tmp_path):
    """Server note 3: a property re-imported before its class fails when the
    class gains the mapping in the same run, so classes go first, then DEFAULT
    pages, properties and relationships, whatever the file's order."""
    client = FakeClient()
    run_import(tmp_path, _ORDERED_TYPES, client)
    sent = [item["page_type"] for op, item in client.page_writes if op == "create"]
    assert sent == ["CLASS", "CLASS", "DEFAULT", "PROPERTY", "RELATIONSHIP"]
    operations = client.page_writes
    link_index = next(i for i, (op, _) in enumerate(operations) if op == "link")
    property_index = next(
        i
        for i, (op, item) in enumerate(operations)
        if op == "create" and item["page_type"] == "PROPERTY"
    )
    assert link_index < property_index


def test_a_publish_collision_is_a_failed_item(tmp_path):
    """Publishing a display name that collides in its domain fails with
    ALREADY_EXISTS; the importer reports it as a failed item with the server's
    error and still publishes the other pages."""
    client = FakeClient()
    run_import(tmp_path, _ORDERED_TYPES, client)
    original = client.update_page

    def update_page(name, fields):
        record = next(r["record"] for r in client.stored.values() if r["record"]["name"] == name)
        if record.get("display_name") == "tier":
            raise KnowledgeApiError(409, "ALREADY_EXISTS", "a published page is named tier")
        return original(name, fields)

    client.update_page = update_page
    report = run_import(tmp_path, _ORDERED_TYPES, client, publish=True)
    assert report.published == 4
    (failure,) = report.failures
    assert failure["external_id"] == "https://ontology.example/tier"
    assert failure["error_code"] == "ALREADY_EXISTS"
    assert "a published page is named tier" in failure["message"]


def test_a_blank_node_restriction_is_named_by_its_use(tmp_path):
    """rdflib labels blank nodes at random, so the report names an anonymous
    owl:Restriction by the statement that uses it and its property."""
    body = """
ex:Customer a owl:Class ; rdfs:label "Customer" ; skos:definition "d" ;
  rdfs:subClassOf [ a owl:Restriction ; owl:onProperty ex:placedBy ; owl:minCardinality 1 ] .
"""
    details = {
        tuple(p.detail for p in plans(tmp_path, body).problems if "Restriction" in p.detail)
        for _ in range(3)
    }
    assert details == {
        (
            "owl:Restriction [] on <https://ontology.example/placedBy> "
            "(used by <https://ontology.example/Customer> rdfs:subClassOf) is not supported",
        )
    }


def test_the_dry_run_prints_every_grounding_before_anything_is_written(tmp_path, capsys):
    """The approval step shows each class's table mappings, each
    property's column grounding, each relationship's origin and destination,
    and every grounding that won't resolve."""
    from unitycatalog.knowledge.connectors.rdf import print_report

    body = (
        _TABLES
        + """
ex:Customer a owl:Class ; rdfs:label "Customer" ; skos:definition "d" ;
  uc:mapsTo <https://catalog.example.com/uc/tables/t1> .
ex:Order a owl:Class ; rdfs:label "Order" ; skos:definition "d" ;
  uc:mapsTo <https://catalog.example.com/uc/tables/t2> .
ex:Ghost a owl:Class ; rdfs:label "Ghost" ; skos:definition "d" ;
  uc:mapsTo <https://catalog.example.com/uc/tables/t3> .
ex:tier a owl:DatatypeProperty ; rdfs:label "Account tier" ;
  rdfs:domain ex:Customer ; rdfs:range xsd:string ;
  uc:mapsTo <https://catalog.example.com/uc/tables/t1> ; uc:mapsToColumn "segment" .
ex:placedBy a owl:ObjectProperty, owl:FunctionalProperty ; rdfs:label "placed by" ;
  rdfs:domain ex:Order ; rdfs:range ex:Customer .
"""
    )
    client = FakeClient()
    report = run_import(tmp_path, body, client, dry_run=True)
    assert client.page_writes == []
    print_report(report, dry_run=True)
    out = capsys.readouterr().out.splitlines()
    assert "groundings 4" in out
    assert "  ground Customer -> acme_enterprise.sales.customers" in out
    assert "  ground Order -> acme_enterprise.sales.orders" in out
    assert "  ground Account tier -> acme_enterprise.sales.customers.segment" in out
    assert "  relate placed by: Order -> Customer" in out
    unresolved = [line for line in out if line.startswith("  unresolved ")]
    assert len(unresolved) == 1 and "acme_enterprise.missing.nowhere" in unresolved[0]
    # Nothing is kept on a first dry run, so the keep caveat isn't printed.
    assert not any("comparable form" in line for line in out)


# Re-importing a source's own export.

_AUTHORED = """
ex:Customer a owl:Class ; rdfs:label "Customer" ; skos:definition "d" ;
  uc:mapsTo <https://catalog.example.com/uc/tables/t1> .
ex:Order a owl:Class ; rdfs:label "Order" ; skos:definition "d" .
ex:tier a owl:DatatypeProperty ; rdfs:label "Account tier" ;
  rdfs:domain ex:Customer ; rdfs:range xsd:string ;
  uc:mapsTo <https://catalog.example.com/uc/tables/t1> ; uc:mapsToColumn "segment" .
ex:placedBy a owl:ObjectProperty, owl:FunctionalProperty ; rdfs:label "placed by" ;
  rdfs:domain ex:Order ; rdfs:range ex:Customer .
ex:churn a skos:Concept ; skos:prefLabel "Churn" ; rdfs:seeAlso ex:Customer .
"""


def _as_exported(source: str) -> str:
    """The authored ontology as an export of ``source`` would carry it: new
    page IRIs, every reference through them, and each record's uc:source and
    uc:externalId (the authored IRI the source gave it)."""
    body = _AUTHORED
    for local_name in ("Customer", "Order", "tier", "placedBy", "churn"):
        body = body.replace(f"ex:{local_name} ", f"<urn:x:pages/{local_name}> ")
    for local_name in ("Customer", "Order", "tier", "placedBy", "churn"):
        body += (
            f"<urn:x:pages/{local_name}> uc:source <urn:x:{source}> ; "
            f'uc:externalId "https://ontology.example/{local_name}" .\n'
        )
    return body


# uc:pageType first, the OWL types as the fallback.


@pytest.mark.parametrize(
    "declaration, expected, problems",
    [
        ("a uc:Page ; uc:pageType uc:ClassPage", "CLASS", []),
        ("a owl:Class ; uc:pageType uc:ClassPage", "CLASS", []),
        ("a uc:Page ; uc:pageType uc:DefaultPage", "DEFAULT", []),
        ('a uc:Page ; uc:pageType "CLASS"', "CLASS", []),  # literal API value
        ("a owl:Class", "CLASS", []),  # files from other tools
        ("a owl:Class ; uc:pageType uc:DefaultPage", "DEFAULT", ["page_type_conflict"]),
        ("a owl:Class ; uc:pageType uc:Mystery", "CLASS", ["unsupported"]),
    ],
)
def test_the_declared_page_type_is_read_first(tmp_path, declaration, expected, problems):
    body = f"""
<urn:x:pages/c> {declaration} ;
  skos:prefLabel "Customer" ; skos:definition "A buyer." .
"""
    report = plans(tmp_path, body)
    (page,) = report.pages
    assert page.content.get("page_type", "DEFAULT") == expected
    assert [problem.kind for problem in report.problems] == problems


def test_name_matching_ignores_exported_iris(tmp_path):
    """A change in the RDF IRI does not change a page matched by its scoped name."""
    client = FakeClient()
    run_import(tmp_path, _AUTHORED, client)
    dry = run_import(tmp_path, _as_exported("sources/elsewhere"), client, dry_run=True)
    assert dry.created == [] and dry.dropped == []
    assert len(dry.unchanged) == 5


# A JSON-LD file must not make the importer fetch anything.


@pytest.fixture
def listener():
    """A local HTTP server that records every request path it receives."""
    import http.server
    import threading

    hits: list[str] = []

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            hits.append(self.path)
            body = b'{"@context": {"ex": "https://ontology.example/"}}'
            self.send_response(200)
            self.send_header("Content-Type", "application/ld+json")
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    yield f"http://127.0.0.1:{server.server_address[1]}", hits
    server.shutdown()


@pytest.mark.parametrize(
    "context",
    [
        '"{url}/ctx.jsonld"',
        '["{url}/ctx.jsonld", {{"ex": "https://ontology.example/"}}]',
        '{{"@import": "{url}/imp.jsonld", "ex": "https://ontology.example/"}}',
        '{{"@version": 1.1, "@import": "{url}/imp.jsonld"}}',
    ],
)
def test_a_remote_json_ld_context_is_refused_without_a_request(tmp_path, listener, context):
    url, hits = listener
    path = tmp_path / "remote.jsonld"
    path.write_text(
        '{"@context": ' + context.format(url=url) + ', "@id": "ex:A", "@type": "owl:Class"}',
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="self-contained"):
        load_graph(path)
    assert hits == []


def test_a_nested_remote_context_is_refused_too(tmp_path, listener):
    url, hits = listener
    path = tmp_path / "nested.jsonld"
    path.write_text(
        '{"@context": {"ex": "https://ontology.example/"}, "@graph": '
        f'[{{"@context": "{url}/ctx.jsonld", "@id": "ex:A"}}]}}',
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="remote JSON-LD @context"):
        load_graph(path)
    assert hits == []


def test_an_inline_json_ld_context_parses(tmp_path, listener):
    _, hits = listener
    path = tmp_path / "inline.jsonld"
    path.write_text(
        '{"@context": {"owl": "http://www.w3.org/2002/07/owl#", "rdfs": '
        '"http://www.w3.org/2000/01/rdf-schema#"}, "@id": "https://ontology.example/A", '
        '"@type": "owl:Class", "rdfs:label": "A"}',
        encoding="utf-8",
    )
    graph = load_graph(path)
    assert len(graph) == 2
    assert hits == []


def test_an_oversized_file_is_refused_before_it_is_read(tmp_path, monkeypatch):
    import unitycatalog.knowledge.connectors.rdf as rdf

    monkeypatch.setattr(rdf, "MAX_FILE_BYTES", 10)
    path = tmp_path / "big.ttl"
    path.write_text("@prefix ex: <https://ontology.example/> .\n", encoding="utf-8")
    with pytest.raises(ValueError, match="at most 10 bytes"):
        load_graph(path)


def test_the_cli_reports_a_remote_context_as_an_error(tmp_path, listener, capsys):
    from unitycatalog.knowledge.connectors.rdf import main

    url, hits = listener
    path = tmp_path / "remote.jsonld"
    path.write_text(f'{{"@context": "{url}/ctx.jsonld", "@id": "ex:A"}}', encoding="utf-8")
    code = main(
        ["--domain", "customers", "--file", str(path), "--uri", "http://127.0.0.1:9", "--dry-run"]
    )
    assert code == 1
    assert "self-contained" in capsys.readouterr().err
    assert hits == []


# Further probe shapes, including nested contexts a first pre-scan missed.
# Each must make zero requests and fail.


def _qa_probe_shapes(remote: str) -> dict:
    """Documents exercising remote-context rejection."""
    return {
        "top-level-remote": {"@context": remote, "@id": "http://example.org/a", "label": "A"},
        "import": {"@context": {"@version": 1.1, "@import": remote}, "@id": "http://example.org/b"},
        "scoped-in-term-definition": {
            "@context": {
                "@version": 1.1,
                "knows": {"@id": "http://example.org/knows", "@context": remote},
            },
            "@id": "http://example.org/c",
            "knows": {"@id": "http://example.org/d", "label": "D"},
        },
        "type-scoped": {
            "@context": {
                "@version": 1.1,
                "Thing": {"@id": "http://example.org/Thing", "@context": remote},
            },
            "@id": "http://example.org/e",
            "@type": "Thing",
            "label": "E",
        },
        "nested-list": {"@context": [[remote]], "@id": "http://example.org/f"},
    }


_SHAPES = [
    "top-level-remote",
    "import",
    "scoped-in-term-definition",
    "type-scoped",
    "nested-list",
]


# These shapes must not issue a network request.
@pytest.mark.parametrize("shape", _SHAPES)
def test_qa_probe_shapes_make_no_request_and_fail(tmp_path, listener, capsys, shape):
    from unitycatalog.knowledge.connectors.rdf import main

    url, hits = listener
    path = tmp_path / f"{shape}.jsonld"
    path.write_text(json.dumps(_qa_probe_shapes(f"{url}/ctx.jsonld")[shape]), encoding="utf-8")
    code = main(
        ["--domain", "customers", "--file", str(path), "--uri", "http://127.0.0.1:9", "--dry-run"]
    )
    assert code != 0
    assert "error:" in capsys.readouterr().err
    assert hits == []


@pytest.mark.parametrize("shape", _SHAPES)
def test_rdflib_context_loading_fails_closed_without_the_pre_scan(
    tmp_path, listener, monkeypatch, shape
):
    """The parse itself refuses every remote context, so a form the pre-scan
    misses still can't trigger a request."""
    from rdflib.plugins.shared.jsonld.context import Context

    import unitycatalog.knowledge.connectors.rdf as rdf

    monkeypatch.setattr(rdf, "_require_self_contained_jsonld", lambda path: None)
    original = Context._fetch_context
    url, hits = listener
    path = tmp_path / f"{shape}.jsonld"
    path.write_text(json.dumps(_qa_probe_shapes(f"{url}/ctx.jsonld")[shape]), encoding="utf-8")
    with pytest.raises(rdf.RemoteContextRefused):
        load_graph(path)
    assert hits == []
    assert Context._fetch_context is original  # restored after the parse


def test_pages_api_creates_class_before_property_without_source(tmp_path):
    import httpx

    from unitycatalog.knowledge.client import KnowledgeClient

    path = write_ontology(
        tmp_path,
        """
ex:C a owl:Class; rdfs:label "Customer"; rdfs:comment "A customer" .
ex:p a owl:DatatypeProperty; rdfs:label "Name"; rdfs:domain ex:C; rdfs:range xsd:string .
""",
    )
    requests = []

    def handler(request):
        requests.append(request)
        if request.method == "GET" and request.url.path.endswith("/domains"):
            return httpx.Response(200, json={"domains": [{"name": "domains/customers"}]})
        if request.method == "GET" and request.url.path.endswith("/knowledge/pages"):
            return httpx.Response(200, json={"pages": []})
        if request.method == "POST" and request.url.path.endswith("/knowledge/pages"):
            body = json.loads(request.content)
            return httpx.Response(200, json={**body, "name": f"pages/{len(requests)}"})
        raise AssertionError(f"unexpected request {request.method} {request.url}")

    client = KnowledgeClient(transport=httpx.MockTransport(handler))
    report = import_rdf(path, domain="customers", client=client)
    created = [json.loads(r.content) for r in requests if r.method == "POST"]
    assert [p["page_type"] for p in created] == ["CLASS", "PROPERTY"]
    assert created[0]["state"] == "DRAFT"
    assert created[1]["applies_to"].startswith("pages/")
    assert len(report.created) == 2


def test_pages_api_reimports_with_minimal_patch_and_idempotent_links(tmp_path):
    import httpx

    from unitycatalog.knowledge.client import KnowledgeClient

    requests = []
    pages = {}
    links = {}

    def handler(request):
        requests.append(request)
        path = request.url.path.split("/api/2.1/unity-catalog", 1)[1]
        method = request.method
        if method == "GET" and path == "/domains":
            return httpx.Response(200, json={"domains": [{"name": "domains/customers"}]})
        if method == "GET" and path == "/metastore_summary":
            return httpx.Response(200, json={"metastore_id": "metastore"})
        if path == "/knowledge/pages":
            if method == "GET":
                return httpx.Response(200, json={"pages": list(pages.values())})
            body = json.loads(request.content)
            name = f"pages/{len(pages) + 1}"
            pages[name] = {**body, "name": name}
            return httpx.Response(200, json=pages[name])
        parts = path.split("/")
        if parts[:3] == ["", "knowledge", "pages"]:
            name = "pages/" + parts[3]
            if len(parts) == 4:
                if method == "PATCH":
                    pages[name].update(json.loads(request.content))
                return httpx.Response(200, json=pages[name])
            category = parts[5]
            key = (name, category)
            if method == "GET":
                return httpx.Response(200, json={"asset_links": links.get(key, [])})
            link = json.loads(request.content)
            stored = dict(link)
            if stored["asset_type"] == "ASSET_TYPE_ACCOUNT_PAGE":
                stored["asset_id"] = stored["asset_id"].removeprefix("pages/")
            links.setdefault(key, []).append(stored)
            return httpx.Response(200, json=stored)
        raise AssertionError(f"unexpected {request.method} {path}")

    client = KnowledgeClient(transport=httpx.MockTransport(handler))
    body = """
ex:A a owl:Class; rdfs:label "A"; rdfs:comment "Original" .
ex:B a owl:Class; rdfs:label "B"; rdfs:comment "Other"; rdfs:subClassOf ex:A .
ex:snippet a uc:Snippet; skos:prefLabel "Ignored" .
"""
    path = write_ontology(tmp_path, body)
    first = import_rdf(path, domain="customers", client=client)
    assert (len(first.created), len(first.dropped)) == (2, 1)
    assert len(links[("pages/2", "CHILD_OF")]) == 1
    assert links[("pages/2", "CHILD_OF")][0] == {
        "asset_type": "ASSET_TYPE_ACCOUNT_PAGE",
        "asset_id": "1",
        "asset_scope_id": "metastore",
    }
    pages["pages/1"].update({"body": "Curated body", "synonyms": ["Curated synonym"]})
    links[("pages/2", "SOURCE")] = [
        {
            "asset_type": "ASSET_TYPE_EXTERNAL_URL",
            "asset_id": "https://example.org/stale",
            "asset_scope_id": "metastore",
        }
    ]
    requests.clear()
    second = import_rdf(path, domain="customers", client=client)
    assert any(p.kind == "retained_link" and "stale" in p.detail for p in second.problems)
    assert links[("pages/2", "SOURCE")][0]["asset_id"] == "https://example.org/stale"
    assert len(second.unchanged) == 2
    assert not [r for r in requests if r.method in ("POST", "PATCH", "DELETE")]
    path.write_text(_PREFIXES + body.replace("Original", "Changed"), encoding="utf-8")
    requests.clear()
    preview = import_rdf(path, domain="customers", client=client, dry_run=True, publish=True)
    assert (len(preview.updated), len(preview.dropped)) == (2, 1)
    assert not [r for r in requests if r.method in ("POST", "PATCH", "DELETE")]
    requests.clear()
    final = import_rdf(path, domain="customers", client=client, publish=True)
    assert len(final.updated) == 2
    patches = [r for r in requests if r.method == "PATCH"]
    assert {r.url.params["update_mask"] for r in patches} == {"description,state", "state"}
    updated = next(r for r in patches if "description" in r.url.params["update_mask"])
    assert json.loads(updated.content) == {"description": "Changed", "state": "PUBLISHED"}
    assert pages["pages/1"]["body"] == "Curated body"
    assert pages["pages/1"]["synonyms"] == ["Curated synonym"]
    assert len(links[("pages/2", "CHILD_OF")]) == 1


def test_matching_uses_typed_display_name_scope(tmp_path):
    import httpx

    from unitycatalog.knowledge.client import KnowledgeClient

    path = write_ontology(
        tmp_path,
        """
ex:A a owl:Class; rdfs:label "A"; rdfs:comment "A class" .
ex:B a owl:Class; rdfs:label "B"; rdfs:comment "B class" .
ex:pa a owl:DatatypeProperty; rdfs:label "Name"; rdfs:domain ex:A; rdfs:range xsd:string; rdfs:comment "new A" .
ex:pb a owl:DatatypeProperty; rdfs:label "Name"; rdfs:domain ex:B; rdfs:range xsd:string; rdfs:comment "new B" .
ex:ab a owl:ObjectProperty; rdfs:label "Related"; rdfs:domain ex:A; rdfs:range ex:B; rdfs:comment "new AB" .
ex:ba a owl:ObjectProperty; rdfs:label "Related"; rdfs:domain ex:B; rdfs:range ex:A; rdfs:comment "new BA" .
""",
    )
    pages = {
        "a": {
            "name": "pages/a",
            "domain": "domains/customers",
            "page_type": "CLASS",
            "display_name": "A",
            "description": "A class",
            "state": "PUBLISHED",
        },
        "b": {
            "name": "pages/b",
            "domain": "domains/customers",
            "page_type": "CLASS",
            "display_name": "B",
            "description": "B class",
            "state": "PUBLISHED",
        },
        "pa": {
            "name": "pages/pa",
            "domain": "domains/customers",
            "page_type": "PROPERTY",
            "display_name": "Name",
            "applies_to": "pages/a",
            "datatype": "STRING",
            "description": "old A",
            "state": "PUBLISHED",
        },
        "pb": {
            "name": "pages/pb",
            "domain": "domains/customers",
            "page_type": "PROPERTY",
            "display_name": "Name",
            "applies_to": "pages/b",
            "datatype": "STRING",
            "description": "old B",
            "state": "PUBLISHED",
        },
    }
    pages.update(
        {
            "ab": {
                "name": "pages/ab",
                "domain": "domains/customers",
                "page_type": "RELATIONSHIP",
                "display_name": "Related",
                "origin": "pages/a",
                "destination": "pages/b",
                "description": "old AB",
                "state": "PUBLISHED",
            },
            "ba": {
                "name": "pages/ba",
                "domain": "domains/customers",
                "page_type": "RELATIONSHIP",
                "display_name": "Related",
                "origin": "pages/b",
                "destination": "pages/a",
                "description": "old BA",
                "state": "PUBLISHED",
            },
        }
    )
    patched = []

    def handler(request):
        path = request.url.path
        if path.endswith("/domains"):
            return httpx.Response(200, json={"domains": [{"name": "domains/customers"}]})
        if path.endswith("/knowledge/pages"):
            return httpx.Response(200, json={"pages": list(pages.values())})
        if "/asset-link-categories/" in path:
            return httpx.Response(200, json={"asset_links": []})
        key = path.rsplit("/", 1)[-1]
        if request.method == "PATCH":
            assert request.url.params["update_mask"] == "description"
            patched.append(key)
            pages[key].update(json.loads(request.content))
        return httpx.Response(200, json=pages[key])

    client = KnowledgeClient(transport=httpx.MockTransport(handler))
    report = import_rdf(path, domain="customers", client=client)
    assert report.dropped == []
    assert set(patched) == {"pa", "pb", "ab", "ba"}
    assert pages["pa"]["description"] == "new A"
    assert pages["pb"]["description"] == "new B"
    assert pages["ab"]["description"] == "new AB"
    assert pages["ba"]["description"] == "new BA"
    assert (len(report.updated), len(report.unchanged)) == (4, 2)


def test_ambiguous_visible_drafts_are_dropped_without_writes(tmp_path):
    client = FakeClient()
    for text in ("first", "second"):
        client.create_page("domains/customers", "Customer", page_type="CLASS", description=text)
    client.page_writes.clear()
    body = 'ex:C a owl:Class ; rdfs:label "Customer" ; rdfs:comment "Desired" .'
    result = run_import(tmp_path, body, client)
    assert len(result.dropped) == 1
    assert "ambiguous" in result.dropped[0]
    assert not client.page_writes and not client.published


def test_references_cannot_cross_domains(tmp_path):
    client = FakeClient(domains=("customers", "revenue"))
    body = """
ex:C a owl:Class; rdfs:label "Customer"; rdfs:comment "Customer";
    skos:inScheme <https://ontology.example/domains/customers> .
ex:O a owl:Class; rdfs:label "Order"; rdfs:comment "Order";
    skos:inScheme <https://ontology.example/domains/revenue> .
ex:R a owl:ObjectProperty; rdfs:label "Orders"; rdfs:domain ex:C; rdfs:range ex:O;
    skos:inScheme <https://ontology.example/domains/customers> .
"""
    result = plan_import(load_graph(write_ontology(tmp_path, body)), client=client)
    assert {p.content["display_name"] for p in result.pages} == {"Customer", "Order"}
    assert len(result.dropped) == 1 and "another domain" in result.dropped[0]


def test_function_links_are_dropped_with_reason_and_never_resolved(tmp_path):
    body = """
ex:C a owl:Class ; rdfs:label "Customer" ; rdfs:comment "A customer" ;
  uc:mapsTo <https://catalog.example.com/uc/functions/f1> .
<https://catalog.example.com/uc/functions/f1> a uc:Function ;
  uc:fullName "acme_enterprise.sales.fn" .
"""
    client = FakeClient()
    report = run_import(tmp_path, body, client)
    assert len(report.pages) == 1
    assert len(report.dropped) == 1 and "function" in report.dropped[0]
    assert not client.page_links


def test_property_column_reference_decodes_encoded_name(tmp_path):
    table = {
        "table_id": "t1",
        "full_name": "acme_enterprise.sales.orders",
        "columns": [{"name": "order date"}],
    }
    client = FakeClient(tables=[table])
    body = """
ex:C a owl:Class ; rdfs:label "Order" ; rdfs:comment "An order" ;
    uc:mapsTo <https://catalog.example.com/uc/tables/t1> .
ex:P a owl:DatatypeProperty ; rdfs:label "Order date" ; rdfs:domain ex:C ;
    rdfs:range xsd:date ; uc:mapsTo <https://catalog.example.com/uc/tables/t1> ;
    uc:mapsToColumn <https://catalog.example.com/uc/tables/t1/columns/order%20date> .
<https://catalog.example.com/uc/tables/t1> a uc:Table ; uc:fullName "acme_enterprise.sales.orders" .
"""
    report = plans(tmp_path, body, client=client)
    assert page_by_prefix(report, "P").content["column"] == "order date"


def test_link_failure_keeps_created_page_in_report(tmp_path):
    client = FakeClient()

    def fail(*args, **kwargs):
        raise KnowledgeApiError(403, "PERMISSION_DENIED", "link denied")

    client.create_page_asset_link = fail
    body = """
ex:C a owl:Class; rdfs:label "Customer"; rdfs:comment "Customer" ;
  rdfs:seeAlso <https://example.org/help> .
"""
    result = run_import(tmp_path, body, client)
    assert result.created == ["page Customer"]
    assert result.failures and result.failures[0]["error_code"] == "PERMISSION_DENIED"
    assert len(client.stored) == 1


def test_invalid_typed_link_categories_are_dropped_before_page_writes(tmp_path):
    body = (
        _TABLES
        + """
ex:C a owl:Class; rdfs:label "Customer"; rdfs:comment "Customer" .
ex:R a owl:ObjectProperty; rdfs:label "Related"; rdfs:domain ex:C; rdfs:range ex:C;
  uc:mapsTo <https://catalog.example.com/uc/tables/t1> .
ex:P a owl:DatatypeProperty; rdfs:label "Property"; rdfs:domain ex:C; rdfs:range xsd:string;
  rdfs:subPropertyOf ex:R .
ex:D a skos:Concept; skos:prefLabel "Concept";
  uc:mapsTo <https://catalog.example.com/uc/tables/t1> .
"""
    )
    client = FakeClient()
    report = run_import(tmp_path, body, client)
    assert report.failures == []
    assert len(report.dropped) == 3
    assert all("requires" in reason for reason in report.dropped)
    assert not client.page_links


def test_unknown_asset_type_is_reported_not_recast_as_a_url(tmp_path):
    body = """
ex:C a owl:Class; rdfs:label "Customer"; rdfs:comment "Customer";
  uc:assetLink [ uc:category uc:RelatedAssets; uc:assetType "ASSET_TYPE_UC_MODEL";
                 uc:asset <https://example.org/model> ] .
"""
    client = FakeClient()
    report = run_import(tmp_path, body, client)
    assert len(report.dropped) == 1 and "unsupported asset type" in report.dropped[0]
    assert not client.page_links


def test_blank_or_control_names_and_blank_class_descriptions_are_dropped(tmp_path):
    body = """
ex:empty a owl:Class; rdfs:label " "; rdfs:comment "Description" .
ex:control a owl:Class; rdfs:label "bad\\tname"; rdfs:comment "Description" .
ex:blank_description a owl:Class; rdfs:label "Missing description"; rdfs:comment " " .
ex:good a owl:Class; rdfs:label "  Customer  "; rdfs:comment "Description" .
"""
    client = FakeClient()
    result = run_import(tmp_path, body, client)
    assert [entry["record"]["display_name"] for entry in client.stored.values()] == ["Customer"]
    assert len(result.dropped) == 3
    assert all("label" in reason or "description" in reason for reason in result.dropped)


def test_reimport_preserves_curated_fields_absent_from_rdf(tmp_path):
    client = FakeClient()
    body = 'ex:C a owl:Class; rdfs:label "Customer"; rdfs:comment "Description" .'
    run_import(tmp_path, body, client)
    stored = next(iter(client.stored.values()))["record"]
    stored.update({"body": "Curator notes", "synonyms": ["Buyer"]})
    client.page_writes.clear()
    report = run_import(tmp_path, body.replace("Description", "Revised description"), client)
    assert stored["body"] == "Curator notes"
    assert stored["synonyms"] == ["Buyer"]
    assert stored["description"] == "Revised description"
    assert report.updated == ["page Customer"]
    assert client.page_writes == [
        ("update", {"name": stored["name"], "description": "Revised description"})
    ]


def test_synonyms_are_trimmed_deduplicated_and_sorted_before_comparison(tmp_path):
    client = FakeClient()
    client.create_page(
        "domains/customers",
        "Customer",
        page_type="CLASS",
        description="Description",
        synonyms=["Blue", "Red"],
    )
    client.page_writes.clear()
    body = """ex:C a owl:Class; rdfs:label "Customer"; rdfs:comment "Description";
        skos:altLabel " Red ", "Blue", "Red" ."""
    report = run_import(tmp_path, body, client)
    assert report.unchanged == ["page Customer"]
    assert not client.page_writes
    changed = run_import(tmp_path, body.replace("Blue", "Green"), client)
    assert changed.updated == ["page Customer"]
    assert client.page_writes[-1][1]["synonyms"] == ["Green", "Red"]


def test_link_failure_does_not_drop_dependents_of_created_class(tmp_path):
    client = FakeClient()

    def fail(*args, **kwargs):
        raise KnowledgeApiError(403, "PERMISSION_DENIED", "link denied")

    client.create_page_asset_link = fail
    body = """
ex:C a owl:Class; rdfs:label "Customer"; rdfs:comment "Customer";
  rdfs:seeAlso <https://example.org/help> .
ex:P a owl:DatatypeProperty; rdfs:label "Name"; rdfs:domain ex:C; rdfs:range xsd:string .
"""
    report = run_import(tmp_path, body, client)
    assert report.failures and report.failures[0]["error_code"] == "PERMISSION_DENIED"
    assert set(report.created) == {"page Customer", "page Name"}
    assert not report.dropped
    prop = next(
        e["record"] for e in client.stored.values() if e["record"]["display_name"] == "Name"
    )
    assert prop["applies_to"].startswith("pages/")


def test_fake_rejects_a_page_without_a_name_and_a_column_without_a_table():
    client = FakeClient()
    for name in ("", "  ", "bad\tname"):
        with pytest.raises(KnowledgeApiError, match="display_name"):
            client.create_page("domains/customers", name)
    with pytest.raises(KnowledgeApiError, match="description"):
        client.create_page("domains/customers", "Customer", page_type="CLASS")
    with pytest.raises(KnowledgeApiError, match="column"):
        client.create_page(
            "domains/customers",
            "Name",
            page_type="PROPERTY",
            datatype="STRING",
            applies_to="pages/c",
            column="name",
        )
    page = client.create_page(
        "domains/customers", "  Customer  ", page_type="CLASS", description="Customer"
    )
    assert page["display_name"] == "Customer"
    with pytest.raises(KnowledgeApiError, match="update mask"):
        client.update_page(page["name"], {"page_type": "DEFAULT"})
    assert not any(op == "update" for op, _ in client.page_writes)
    cleared = client.update_page(page["name"], {"synonyms": None})
    assert cleared["synonyms"] == []
    assert client.page_writes[-1] == ("update", {"name": page["name"], "synonyms": None})


def test_fake_applies_the_server_link_rules():
    client = FakeClient()
    cls = client.create_page(
        "domains/customers", "Customer", page_type="CLASS", description="Customer"
    )
    default = client.create_page("domains/customers", "Guide")
    invalid = [
        (default["name"], "DATA_MAPPING", "ASSET_TYPE_UC_TABLE", "a.b.c"),
        (cls["name"], "DATA_MAPPING", "ASSET_TYPE_EXTERNAL_URL", "https://example.org/"),
        (cls["name"], "RELATED_ASSETS", "ASSET_TYPE_UC_FUNCTION", "a.b.f"),
        (cls["name"], "SOURCE", "ASSET_TYPE_EXTERNAL_URL", "urn:invalid"),
        (cls["name"], "CHILD_RELATIONSHIP_OF", "ASSET_TYPE_ACCOUNT_PAGE", default["name"]),
    ]
    for page, category, kind, asset in invalid:
        with pytest.raises(KnowledgeApiError):
            client.create_page_asset_link(page, category, kind, asset)
    assert not client.page_links
    client.create_page_asset_link(
        cls["name"], "SOURCE", "ASSET_TYPE_EXTERNAL_URL", "https://example.org/help"
    )
    assert len(client.page_links[(cls["name"], "SOURCE")]) == 1


def test_unresolvable_function_is_reported_not_sent_as_a_url(tmp_path):
    body = """ex:C a owl:Class; rdfs:label "Customer"; rdfs:comment "Customer";
      rdfs:seeAlso <https://catalog.example.com/uc/functions/missing> ."""
    client = FakeClient()
    report = run_import(tmp_path, body, client)
    assert len(report.dropped) == 1 and "function" in report.dropped[0]
    assert not client.page_links


def test_related_assets_function_is_not_a_url(tmp_path):
    body = """ex:C a owl:Class; rdfs:label "Customer"; rdfs:comment "Customer";
      rdfs:seeAlso ex:Fn .
    ex:Fn a uc:Function; uc:fullName "acme_enterprise.sales.fn" ."""
    client = FakeClient()
    report = run_import(tmp_path, body, client)
    assert len(report.dropped) == 1 and "function" in report.dropped[0]
    assert not client.page_links


def test_failed_items_are_reported_and_not_published(tmp_path):
    client = FakeClient()
    create = client.create_page

    def fail_one(domain, display_name, **fields):
        if display_name == "Boom":
            raise KnowledgeApiError(403, "PERMISSION_DENIED", "refused")
        return create(domain, display_name, **fields)

    client.create_page = fail_one
    body = """
ex:B a owl:Class; rdfs:label "Boom"; rdfs:comment "No" .
ex:C a owl:Class; rdfs:label "Customer"; rdfs:comment "Customer" .
"""
    report = run_import(tmp_path, body, client, publish=True)
    assert len(report.failures) == 1 and report.failures[0]["error_code"] == "PERMISSION_DENIED"
    assert report.created == ["page Customer"]
    assert client.get_page("pages/0001")["state"] == "PUBLISHED"


def test_failed_items_are_not_published(tmp_path):
    client = FakeClient()
    create = client.create_page

    def fail_class(domain, display_name, **fields):
        if display_name == "Customer":
            raise KnowledgeApiError(403, "PERMISSION_DENIED", "refused")
        return create(domain, display_name, **fields)

    client.create_page = fail_class
    body = """
ex:C a owl:Class; rdfs:label "Customer"; rdfs:comment "Customer" .
ex:P a owl:DatatypeProperty; rdfs:label "Name"; rdfs:domain ex:C; rdfs:range xsd:string .
ex:O a owl:Class; rdfs:label "Order"; rdfs:comment "Order" .
"""
    report = run_import(tmp_path, body, client, publish=True)
    assert len(report.failures) == 1 and report.failures[0]["error_code"] == "PERMISSION_DENIED"
    assert report.created == ["page Order"]
    assert len(report.dropped) == 1 and "unresolved applies_to" in report.dropped[0]
    assert client.get_page("pages/0001")["state"] == "PUBLISHED"


def test_an_export_into_another_source_keeps_the_rfc_import_rule(tmp_path):
    # Historical name: exports now match Pages by scoped display name, without sources.
    client = FakeClient()
    body = _TABLES + _as_exported("sources/elsewhere")
    first = run_import(tmp_path, body, client)
    second = run_import(tmp_path, body, client)
    assert first.counts == {"CREATED": 5, "UPDATED": 0, "UNCHANGED": 0, "DROPPED": 0}
    assert second.counts == {"CREATED": 0, "UPDATED": 0, "UNCHANGED": 5, "DROPPED": 0}
    pages = {r["record"]["display_name"]: r["record"] for r in client.stored.values()}
    assert pages["Account tier"]["applies_to"] == pages["Customer"]["name"]


def test_an_export_reimported_into_its_own_source_is_all_unchanged(tmp_path):
    # Historical name: source provenance is ignored; scoped Pages names match.
    client = FakeClient()
    first = run_import(tmp_path, _TABLES + _AUTHORED, client)
    client.page_writes.clear()
    second = run_import(tmp_path, _TABLES + _as_exported("sources/src1"), client)
    assert first.counts == {"CREATED": 5, "UPDATED": 0, "UNCHANGED": 0, "DROPPED": 0}
    assert second.counts == {"CREATED": 0, "UPDATED": 0, "UNCHANGED": 5, "DROPPED": 0}
    assert client.page_writes == []
    pages = {entry["record"]["display_name"]: entry["record"] for entry in client.stored.values()}
    assert pages["Account tier"]["applies_to"] == pages["Customer"]["name"]


@pytest.mark.parametrize("asset_individual", ["AccountPage", "PageAsset"])
@pytest.mark.parametrize(
    "category,predicate,individual",
    [
        ("RELATED_ASSETS", "rdfs:seeAlso", "RelatedAssets"),
        ("SOURCE", "dcterms:source", "SourceLink"),
    ],
)
def test_server_export_account_page_links_round_trip(
    tmp_path, asset_individual, category, predicate, individual
):
    """The export's explicit page asset type survives planning, creation and reimport."""
    from unitycatalog.knowledge.connectors.rdf import UC_NAMESPACE, _enum_value

    assert _enum_value(UC_NAMESPACE + asset_individual) == "ASSET_TYPE_ACCOUNT_PAGE"
    base = "https://catalog.example.com/uc/"
    customer = base + "pages/customer"
    order = base + "pages/order"
    body = f"""
<{customer}> a skos:Concept, uc:Page ;
  skos:inScheme <{base}domains/customers> ; skos:prefLabel "Customer" ;
  skos:definition "A customer" ; uc:state uc:DraftState ; uc:pageType uc:ClassPage ;
  a owl:Class ; rdfs:label "Customer" ; rdfs:comment "A customer" .
<{order}> a skos:Concept, uc:Page ;
  skos:inScheme <{base}domains/customers> ; skos:prefLabel "Order" ;
  skos:definition "An order" ; uc:state uc:DraftState ; uc:pageType uc:ClassPage ;
  a owl:Class ; rdfs:label "Order" ; rdfs:comment "An order" .
<{base}pages/tier> a skos:Concept, uc:Page ;
  skos:inScheme <{base}domains/customers> ; skos:prefLabel "Tier" ;
  uc:state uc:DraftState ; uc:pageType uc:PropertyPage ;
  a owl:DatatypeProperty ; rdfs:domain <{customer}> ; rdfs:range xsd:string ; rdfs:label "Tier" .
<{base}pages/placed> a skos:Concept, uc:Page ;
  skos:inScheme <{base}domains/customers> ; skos:prefLabel "Placed by" ;
  uc:state uc:DraftState ; uc:pageType uc:RelationshipPage ; a owl:ObjectProperty ;
  rdfs:domain <{order}> ; rdfs:range <{customer}> ; rdfs:label "Placed by" .
<{order}> {predicate} <{customer}> .
<{order}> uc:assetLink [ uc:asset <{customer}> ; uc:category uc:{individual} ;
  uc:assetType uc:{asset_individual} ; uc:assetScopeId "metastore" ] .
<{order}> rdfs:subClassOf <{customer}> .
<{order}> uc:assetLink [ uc:asset <{customer}> ; uc:category uc:ChildOf ;
  uc:assetType uc:{asset_individual} ; uc:assetScopeId "metastore" ] .
[] a uc:ExportPage .
"""
    client = FakeClient()
    first = run_import(tmp_path, body, client)
    planned = page_by_prefix(first, "order").content["asset_links"]
    assert planned == [
        {
            "category": kind,
            "asset_type": "ASSET_TYPE_ACCOUNT_PAGE",
            "asset_id": "external_ids/" + customer,
        }
        for kind in ("CHILD_OF", category)
    ]
    assert first.counts == {"CREATED": 4, "UPDATED": 0, "UNCHANGED": 0, "DROPPED": 0}
    records = {entry["record"]["display_name"]: entry["record"] for entry in client.stored.values()}
    assert records["Tier"]["applies_to"] == records["Customer"]["name"]
    assert records["Placed by"]["origin"] == records["Order"]["name"]
    assert records["Placed by"]["destination"] == records["Customer"]["name"]
    for kind in ("CHILD_OF", category):
        assert client.page_links[(records["Order"]["name"], kind)] == [
            {
                "asset_type": "ASSET_TYPE_ACCOUNT_PAGE",
                "asset_id": records["Customer"]["name"],
                "asset_scope_id": "metastore",
            }
        ]
    client.page_writes.clear()
    second = run_import(tmp_path, body, client)
    assert second.counts == {"CREATED": 0, "UPDATED": 0, "UNCHANGED": 4, "DROPPED": 0}
    assert client.page_writes == []


@pytest.mark.parametrize("asset_individual", ["AccountPage", "PageAsset"])
@pytest.mark.parametrize(
    "predicate,individual", [("rdfs:seeAlso", "RelatedAssets"), ("dcterms:source", "SourceLink")]
)
def test_explicit_page_link_to_unavailable_page_is_not_recast_as_url(
    tmp_path, asset_individual, predicate, individual
):
    """A page absent from an export must not become an external-URL link."""
    body = f"""
<https://catalog.example.com/uc/pages/source> a skos:Concept, uc:Page ;
  skos:prefLabel "Source" ; uc:pageType uc:DefaultPage .
<https://catalog.example.com/uc/pages/source> {predicate} <https://catalog.example.com/uc/pages/missing> .
<https://catalog.example.com/uc/pages/source> uc:assetLink [
  uc:asset <https://catalog.example.com/uc/pages/missing> ; uc:category uc:{individual} ;
  uc:assetType uc:{asset_individual} ; uc:assetScopeId "metastore" ] .
[] a uc:ExportPage .
"""
    client = FakeClient()
    report = run_import(tmp_path, body, client)
    assert report.counts == {"CREATED": 1, "UPDATED": 0, "UNCHANGED": 0, "DROPPED": 1}
    assert any(problem.kind == "missing_class" for problem in report.problems)
    assert not client.page_links
