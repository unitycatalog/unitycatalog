"""Import ontology records as typed pages through the Pages and links APIs.

Unsupported records and links are reported, and a dry run performs only reads.
JSON-LD remote contexts are refused before parsing.
"""

import argparse
import contextlib
import os
import re
import sys
import threading
import xml.sax
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import unquote

import httpx

from unitycatalog.knowledge.client import KnowledgeClient
from unitycatalog.knowledge.errors import KnowledgeApiError
from unitycatalog.knowledge.generators.catalog_metadata import REFUSED_CATALOGS

UC_NAMESPACE = "https://unitycatalog.io/ns/knowledge#"
_RDF = "http://www.w3.org/1999/02/22-rdf-syntax-ns#"
_RDFS = "http://www.w3.org/2000/01/rdf-schema#"
_OWL = "http://www.w3.org/2002/07/owl#"
_SKOS = "http://www.w3.org/2004/02/skos/core#"
_DCTERMS = "http://purl.org/dc/terms/"
_XSD = "http://www.w3.org/2001/XMLSchema#"
_SH = "http://www.w3.org/ns/shacl#"
_RR = "http://www.w3.org/ns/r2rml#"

_FORMATS = {"turtle": "turtle", "nt": "nt", "xml": "xml", "json-ld": "json-ld"}
_SUFFIX_FORMATS = {
    ".ttl": "turtle",
    ".nt": "nt",
    ".rdf": "xml",
    ".xml": "xml",
    ".jsonld": "json-ld",
}

_CLASS = "CLASS"
_PROPERTY = "PROPERTY"
_RELATIONSHIP = "RELATIONSHIP"
_SNIPPET = "SNIPPET"
_DEFAULT = "DEFAULT"

_INT_RANGES = (
    "integer",
    "int",
    "long",
    "short",
    "byte",
    "nonNegativeInteger",
    "positiveInteger",
    "unsignedInt",
    "unsignedLong",
)
_DATATYPES = {
    _XSD + "string": "STRING",
    _RDFS + "Literal": "STRING",
    "http://www.w3.org/1999/02/22-rdf-syntax-ns#langString": "STRING",
    _XSD + "decimal": "DECIMAL",
    _XSD + "float": "FLOAT",
    _XSD + "double": "FLOAT",
    _XSD + "boolean": "BOOLEAN",
    _XSD + "date": "DATE",
    _XSD + "dateTime": "DATETIME",
    _XSD + "time": "STRING",
    _XSD + "anyURI": "URI",
    **{_XSD + name: "INT" for name in _INT_RANGES},
}

_MAX_HEADLINE = 200


class MissingRdfExtra(ImportError):
    """The ``rdf`` extra, which carries rdflib, is not installed."""


rdflib = None


def _require_rdflib():
    """Import rdflib on first use, so the core package imports without the rdf extra."""
    global rdflib
    if rdflib is None:
        try:
            import rdflib as module
        except ImportError as error:
            raise MissingRdfExtra(
                "unitycatalog.knowledge.connectors.rdf needs the rdf extra: "
                "install unitycatalog-knowledge[rdf]"
            ) from error
        rdflib = module
    return rdflib


@dataclass(frozen=True)
class Problem:
    """One thing the file holds that the import can't carry, with the affected node."""

    kind: str
    detail: str


@dataclass
class PagePlan:
    """One page, identified in this import by its RDF node IRI."""

    external_id: str
    content: dict


@dataclass
class ImportReport:
    """What the import read, what it would do or did, and everything it dropped."""

    pages: list[PagePlan] = field(default_factory=list)
    problems: list[Problem] = field(default_factory=list)
    counts: dict[str, int] = field(default_factory=dict)
    created: list[str] = field(default_factory=list)
    updated: list[str] = field(default_factory=list)
    unchanged: list[str] = field(default_factory=list)
    dropped: list[str] = field(default_factory=list)
    failures: list[dict] = field(default_factory=list)
    published: int = 0
    _matched_page_iris: set[str] = field(default_factory=set, repr=False, compare=False)


class TableResolver:
    """Resolves grounding references against this metastore, remembering each answer.

    A reference is a three-part name, or an IRI. An IRI inside the file resolves
    through its node's ``uc:fullName`` or a three-part ``rdfs:label``; an IRI of the
    form ``{base}tables/{id}`` with no node falls back to one scan of the metastore's
    catalogs by table ID. Anything else is reported: a workspace path (dashboards,
    notebooks, connections) as a dropped workspace object, the rest as unresolved.
    """

    def __init__(self, client: KnowledgeClient, graph, uc_terms: dict) -> None:
        self._client = client
        self._graph = graph
        self._full_name = uc_terms["full_name"]
        self._by_name: dict[str, dict] = {}
        self._by_id: dict[str, dict] = {}
        self._scanned = False
        self._missing: set[str] = set()

    def resolve_name(self, name: str) -> dict | None:
        """Look up one three-part table name; None when the metastore doesn't have it."""
        if name in self._by_name:
            return self._by_name[name]
        if name in self._missing:
            return None
        if _is_refused(name):
            return None
        try:
            table = self._client.get_table(name)
        except KnowledgeApiError as error:
            _raise_unless_absent(error)
            self._missing.add(name)
            return None
        self._remember(table)
        return self._by_name[name.lower()]

    def resolve_id(self, table_id: str) -> dict | None:
        """Find one table by its UUID, scanning the metastore once."""
        if not self._scanned:
            self._scan()
        return self._by_id.get(table_id)

    def _by_full_name(self, name: str) -> tuple[dict | None, str | None]:
        if _is_refused(name):
            return None, (
                f"table {name} is in the {name.split('.', 1)[0]} catalog, which the importer "
                "refuses: its knowledge feeds the eval"
            )
        table = self.resolve_name(name)
        return table, (None if table is not None else f"table {name} is not in this metastore")

    def resolve_node(self, node) -> tuple[dict | None, str | None]:
        """Resolve a grounding reference to a table, or name why it can't.

        A reference is a three-part name (a literal or a label), an IRI inside
        the file (resolved through its ``uc:fullName``, a three-part
        ``rdfs:label`` or an R2RML ``rr:tableName``), the RFC's
        ``{base}tables/{id}`` IRI, a ``catalogs/x/schemas/y/tables/z`` IRI, or
        a workspace path, which is reported as dropped.
        """
        iri = str(node)
        if isinstance(node, rdflib.Literal) or ("://" not in iri and len(iri.split(".")) == 3):
            return self._by_full_name(iri)
        if (node, None, None) in self._graph:
            for name in self._graph.objects(node, rdflib.URIRef(self._full_name)):
                return self._by_full_name(str(name))
            # An R2RML logical table is a blank node holding the table's name.
            for name in self._graph.objects(node, rdflib.URIRef(_RR + "tableName")):
                return self._by_full_name(str(name))
            for label in self._graph.objects(node, rdflib.URIRef(_RDFS + "label")):
                if len(str(label).split(".")) == 3:
                    return self._by_full_name(str(label))
        workspace = re.search(r"[/:](dashboards|notebooks|connections|alerts|queries)/", iri)
        if workspace:
            return None, f"workspace {workspace.group(1)} object <{iri}>"
        path_tables = re.search(
            r"[/:]catalogs/([^/?#]+)[/:]schemas/([^/?#]+)[/:]tables/([^/?#]+)$", iri
        )
        if path_tables:
            return self._by_full_name(".".join(path_tables.groups()))
        match = re.search(r"[/:]tables/([^/?#]+)$", iri)
        if match:
            table = self.resolve_id(match.group(1))
            if table is None:
                return None, f"table {match.group(1)} is not in this metastore"
            return table, None
        return None, f"<{iri}> names no Unity Catalog table"

    def _remember(self, table: dict) -> None:
        # The REST TableInfo carries catalog_name, schema_name and name, not full_name.
        full_name = table.get("full_name") or ".".join(
            table[part] for part in ("catalog_name", "schema_name", "name")
        )
        table = {**table, "full_name": full_name}
        self._by_name[full_name.lower()] = table
        self._by_id[table["table_id"]] = table

    def _scan(self) -> None:
        """Remember every readable table of the metastore. A catalog the caller
        can't read is skipped; any other API error fails the import."""
        self._scanned = True
        for catalog in self._client.list_catalogs():
            if _is_refused(catalog["name"] + ".x.x"):
                continue
            try:
                for schema in self._client.list_schemas(catalog["name"]):
                    for table in self._client.list_tables(catalog["name"], schema["name"]):
                        self._remember(table)
            except KnowledgeApiError as error:
                _raise_unless_absent(error)


def _is_refused(full_name: str) -> bool:
    """Whether the name sits in a catalog the importer never grounds to:
    the generator's refused catalogs, whose knowledge would reach the eval."""
    return full_name.split(".", 1)[0].strip().lower() in REFUSED_CATALOGS


def _raise_unless_absent(error: KnowledgeApiError) -> None:
    """A 404 (absent) or 403 (unreadable) means the asset can't ground anything;
    any other API error, such as a 401 or 500, fails the import rather than
    reading as an unresolved table."""
    if error.status not in (403, 404):
        raise error


def load_graph(path: Path, fmt: str | None = None):
    """Parse one ontology file; the format defaults to the file suffix, else a guess."""
    module = _require_rdflib()
    fmt = fmt or _SUFFIX_FORMATS.get(path.suffix.lower())
    if fmt not in _FORMATS:
        fmt = module.util.guess_format(str(path))
    if fmt not in _FORMATS:
        raise ValueError(
            f"cannot determine the RDF format of {path}; pass --format "
            f"({', '.join(sorted(_FORMATS))})"
        )
    size = path.stat().st_size
    if size > MAX_FILE_BYTES:
        raise ValueError(
            f"{path} is {size} bytes; the importer reads files of at most {MAX_FILE_BYTES} bytes"
        )
    graph = module.Graph()
    if _FORMATS[fmt] == "json-ld":
        _require_self_contained_jsonld(path)
        with _no_remote_jsonld_contexts():
            graph.parse(path, format="json-ld")
    else:
        graph.parse(path, format=_FORMATS[fmt])
    return graph


class RemoteContextRefused(ValueError):
    """A JSON-LD document asked for a remote context, which the importer never fetches."""


_JSONLD_LOCK = threading.Lock()


@contextlib.contextmanager
def _no_remote_jsonld_contexts():
    """Make rdflib's JSON-LD context loading fail closed while a file is parsed.

    Every remote context rdflib would load (a top-level or nested @context, a
    property- or type-scoped context, an @import) goes through
    ``Context._fetch_context``. It's replaced on the class for the parse, so
    every Context, scoped ones included, refuses the URL before any request.
    The lock keeps concurrent parses from restoring it early.
    """
    from rdflib.plugins.shared.jsonld.context import Context

    def refuse(self, source, base, referenced_contexts):
        raise RemoteContextRefused(
            f"the file names a remote JSON-LD context ({source}); the importer reads only "
            "self-contained files and never fetches a context, so inline it"
        )

    with _JSONLD_LOCK:
        original = Context._fetch_context
        Context._fetch_context = refuse
        try:
            yield
        finally:
            Context._fetch_context = original


# The parse is entirely in memory; a larger file is refused before it's read.
MAX_FILE_BYTES = 64 * 1024 * 1024


def _require_self_contained_jsonld(path: Path) -> None:
    """Refuse a JSON-LD document whose @context names a remote document or uses
    @import. rdflib fetches those URLs while parsing, so an untrusted file could
    make the importer send requests to any host. Inline contexts, the
    form the Turtle-to-JSON-LD tools write, are fine."""
    import json

    try:
        document = json.loads(path.read_text(encoding="utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise SyntaxError(f"{path} is not valid JSON-LD: {error}") from error

    def check_context(context) -> None:
        for entry in context if isinstance(context, list) else [context]:
            if isinstance(entry, list):
                check_context(entry)
                continue
            if isinstance(entry, str):
                raise ValueError(
                    f"{path} names a remote JSON-LD @context ({entry}); the importer reads "
                    "only self-contained files, so inline the context"
                )
            if isinstance(entry, dict) and "@import" in entry:
                raise ValueError(
                    f"{path} uses a JSON-LD @import ({entry['@import']}); the importer reads "
                    "only self-contained files, so inline the context"
                )

    def walk(value) -> None:
        # Every @context at any depth, including one inside a term definition
        # (property- or type-scoped) or inside another context or list.
        if isinstance(value, dict):
            if "@context" in value:
                check_context(value["@context"])
            for item in value.values():
                walk(item)
        elif isinstance(value, list):
            for item in value:
                walk(item)

    walk(document)


def plan_import(
    graph,
    *,
    uc_namespace: str = UC_NAMESPACE,
    domain: str | None = None,
    domains: set[str] | None = None,
    client: KnowledgeClient | None = None,
) -> ImportReport:
    """Map an ontology to page plans, preserving node IRIs only as local references."""
    _require_rdflib()
    report = ImportReport()
    uc_terms = _uc_terms(uc_namespace)
    known_domains = domains if domains is not None else set()
    if client is not None and domains is None:
        # The domain record's name is domains/{id}; matching uses the bare id.
        known_domains = {d["name"].removeprefix("domains/") for d in client.list_domains()}
    default_domain = domain.removeprefix("domains/") if domain else None
    enforce_domains = client is not None or domain is not None
    resolver = TableResolver(client, graph, uc_terms) if client is not None else None

    nodes = _node_types(graph)
    for subject in sorted(
        graph.subjects(rdflib.URIRef(_RDF + "type"), rdflib.URIRef(_OWL + "Restriction")),
        key=lambda node: _restriction_label(graph, node),
    ):
        report.problems.append(
            Problem(
                "unsupported",
                f"owl:Restriction {_restriction_label(graph, subject)} is not supported",
            )
        )
    if (None, rdflib.URIRef(_OWL + "imports"), None) in graph:
        report.problems.append(Problem("unsupported", "owl:imports is not followed"))

    # A shape whose sh:path is a relationship folds into that relationship's axioms.
    shape_target = {
        subject: str(obj) for subject, obj in graph.subject_objects(rdflib.URIRef(_SH + "path"))
    }

    node_domains = {}

    def in_domain(node, iri) -> bool:
        if not enforce_domains:
            return True
        page_domain = _resolve_domain(
            graph, node, known_domains, default_domain, preferred=default_domain
        )
        if page_domain is None:
            report.problems.append(Problem("no_domain", f"record <{iri}> has no domain"))
            report.dropped.append(f"record <{iri}>: no domain")
            return False
        if default_domain and page_domain != default_domain:
            report.problems.append(
                Problem(
                    "wrong_domain",
                    f"record <{iri}> resolves to domain {page_domain}, not {default_domain}",
                )
            )
            report.dropped.append(f"record <{iri}>: wrong domain {page_domain}")
            return False
        node_domains[iri] = page_domain
        return True

    typed: dict[str, list] = {}
    for node, types in nodes.items():
        page_type = _page_type(types, uc_terms)
        if page_type not in (None, _SNIPPET):
            page_type = _declared_page_type(report, graph, node, uc_terms, page_type)
        if page_type is None:
            continue
        if page_type == _SNIPPET:
            report.dropped.append(f"snippet <{node}>: snippets are not imported")
            continue
        if not in_domain(node, str(node)):
            continue
        # Every merge page needs a display name; an unlabelled page is dropped
        # here, so nothing references it and nothing reaches the Pages API without
        # one.
        label = _best_text(None, graph, node, [_RDFS + "label", _SKOS + "prefLabel"], "label")
        if label is None or not label.strip() or any(ord(c) < 32 or ord(c) == 127 for c in label):
            report.problems.append(
                Problem("unsupported", f"page <{node}> has no label or an invalid label")
            )
            report.dropped.append(f"page <{node}>: no label or an invalid label")
            continue
        typed.setdefault(page_type, []).append(node)
    # A CLASS page needs a description; one without is reported and dropped
    # here, so nothing references it.
    described = [node for node in typed.get(_CLASS, []) if _has_description(graph, node)]
    for node in typed.get(_CLASS, []):
        if node not in described:
            report.problems.append(Problem("no_description", f"class <{node}> has no description"))
            report.dropped.append(f"class <{node}>: no description")
    typed[_CLASS] = described
    cross_domain_drops: set[str] = set()

    # References must point at pages that survive their own validation, by type:
    # the typed fields and the CLASS relations point at classes, a
    # relationship's relations at other relationships, and RELATED_ASSETS at
    # any planned page. A reference to anything else is reported, and the
    # referencing page is dropped, so the run never fails on an unresolved
    # reference in a later write.
    class_iris = {str(node) for node in typed.get(_CLASS, [])}
    relationship_iris = {str(node) for node in typed.get(_RELATIONSHIP, [])}
    # RELATED_ASSETS page links may point at any typed page of the file; the
    # typed fields and the precanned relations are narrowed by type, and a
    # post-pass drops every page link whose target didn't survive planning.
    refs = {
        "class": class_iris,
        "relationship": relationship_iris,
        "page": class_iris
        | relationship_iris
        | {str(n) for n in typed.get(_PROPERTY, []) + typed.get(_DEFAULT, [])},
    }
    planned: dict = {}

    for node in sorted(typed.get(_CLASS, []), key=str):
        _plan_page(report, graph, node, _CLASS, uc_terms, resolver, refs, shape_target, planned)
    for node in sorted(typed.get(_RELATIONSHIP, []), key=str):
        _plan_page(
            report, graph, node, _RELATIONSHIP, uc_terms, resolver, refs, shape_target, planned
        )
    for node in sorted(typed.get(_PROPERTY, []), key=str):
        _plan_page(report, graph, node, _PROPERTY, uc_terms, resolver, refs, shape_target, planned)
    for node in sorted(typed.get(_DEFAULT, []), key=str):
        _plan_page(report, graph, node, _DEFAULT, uc_terms, resolver, refs, shape_target, planned)

    for page in report.pages:
        if page.external_id in node_domains:
            page.content["domain"] = "domains/" + node_domains[page.external_id]
    for page in list(report.pages):
        for field_name in ("applies_to", "origin", "destination"):
            target = page.content.get(field_name, "").removeprefix("external_ids/")
            if (
                target
                and target in planned
                and page.content.get("domain") != planned[target][1].get("domain")
            ):
                report.pages.remove(page)
                planned.pop(page.external_id, None)
                cross_domain_drops.add(page.external_id)
                report.dropped.append(
                    f"page <{page.external_id}>: {field_name} is in another domain"
                )
                break
    _validate_page_links(report, refs, planned)
    _report_unmapped_subjects(report, graph, nodes, uc_terms, shape_target, refs, planned)
    for page in report.pages:
        _validate_data_mapping(report, graph, page, refs, planned)
    planned_ids = {page.external_id for page in report.pages}
    for page_type, typed_nodes in typed.items():
        if page_type != _SNIPPET:
            for node in typed_nodes:
                if str(node) not in planned_ids and str(node) not in cross_domain_drops:
                    reason = next(
                        (p.detail for p in report.problems if f"<{node}>" in p.detail),
                        "validation failed",
                    )
                    report.dropped.append(f"page <{node}>: {reason}")
    report.problems.sort(key=lambda problem: (problem.kind, problem.detail))
    return report


def _has_description(graph, node) -> bool:
    text = _best_text(None, graph, node, [_SKOS + "definition", _RDFS + "comment"], "description")
    return bool(text and text.strip())


def _plan_page(
    report, graph, node, page_type, uc_terms, resolver, refs, shape_target, planned
) -> None:
    iri = str(node)
    content: dict = {}
    _label_fields(report, graph, node, content)
    if page_type == _CLASS:
        if not _plan_class(report, graph, node, content, uc_terms, resolver, refs):
            return
    elif page_type == _PROPERTY:
        if not _plan_property(report, graph, node, iri, content, uc_terms, resolver, refs):
            return
    elif page_type == _RELATIONSHIP:
        if not _plan_relationship(
            report, graph, node, iri, content, uc_terms, resolver, refs, shape_target
        ):
            return
    else:
        links = _links_for(
            report,
            graph,
            node,
            uc_terms,
            resolver,
            refs,
            relations=_direct_links(graph, node, uc_terms, page_type=_DEFAULT),
        )
        if links:
            content["asset_links"] = _sorted_links(links)
        _report_unknown_terms(report, graph, node, uc_terms)
        if not content.get("display_name"):
            report.problems.append(Problem("unsupported", f"page <{iri}> has no label"))
            return
    report.pages.append(PagePlan(external_id=iri, content=content))
    planned[iri] = (page_type, content)


def _validate_page_links(report, refs, planned: dict) -> None:
    """Drop every page link whose target didn't survive planning, by the typed
    category rules: the CLASS relations run class to class, the relationship
    relations relationship to relationship, and a page link never targets the
    page itself. Remaining references are resolved before writing."""
    rules = {
        "DATA_MAPPING": _CLASS,
        "CHILD_OF": _CLASS,
        "EQUIVALENT_TO": _CLASS,
        "REPLACES": _CLASS,
        "CHILD_RELATIONSHIP_OF": _RELATIONSHIP,
        "EQUIVALENT_RELATIONSHIP": _RELATIONSHIP,
    }
    for page in list(report.pages):
        links = page.content.get("asset_links")
        if not links:
            continue
        kept = []
        for link in links:
            previous_problems, previous_drops = len(report.problems), len(report.dropped)
            wanted_type = rules.get(link["category"])
            if wanted_type and (page.content.get("page_type") or _DEFAULT) != wanted_type:
                reason = f"link from <{page.external_id}>: {link['category']} requires a {wanted_type} page"
                report.problems.append(Problem("unsupported_link", reason))
                report.dropped.append(reason)
                continue
            if link["asset_type"] != "ASSET_TYPE_ACCOUNT_PAGE":
                kept.append(link)
                continue
            target = link["asset_id"].removeprefix("external_ids/")
            if target == page.external_id:
                report.problems.append(
                    Problem(
                        "unsupported",
                        f"<{page.external_id}> links itself as {link['category']}",
                    )
                )
            elif target not in planned:
                report.problems.append(
                    Problem(
                        "missing_class",
                        f"<{page.external_id}> {link['category']} target {target} did not plan",
                    )
                )
            elif page.content.get("domain") != planned[target][1].get("domain"):
                report.dropped.append(
                    f"link from <{page.external_id}>: target <{target}> is in another domain"
                )
            elif wanted_type is not None and planned[target][0] != wanted_type:
                report.problems.append(
                    Problem(
                        "missing_class",
                        f"<{page.external_id}> {link['category']} target {target} is not a "
                        f"{wanted_type.lower()} page",
                    )
                )
            else:
                kept.append(link)
            if len(report.problems) > previous_problems and len(report.dropped) == previous_drops:
                report.dropped.append(f"link: {report.problems[-1].detail}")
        if kept:
            page.content["asset_links"] = kept
        else:
            page.content.pop("asset_links", None)


def _validate_data_mapping(report, graph, page: PagePlan, refs, planned) -> None:
    """A PROPERTY's data mapping must be one of its class's data-mapped tables."""
    content = page.content
    if content.get("page_type") != _PROPERTY or "data_mapping" not in content:
        return
    applies_to = content.get("applies_to", "").removeprefix("external_ids/")
    planned_type = planned.get(applies_to, (None, None))[0]
    if planned_type != _CLASS:
        return  # a missing or non-class target is reported where it was checked
    class_links = planned[applies_to][1].get("asset_links", [])
    mapped = {link["asset_id"] for link in class_links if link["category"] == "DATA_MAPPING"}
    if content["data_mapping"]["asset_id"] not in mapped:
        report.problems.append(
            Problem(
                "unresolved_table",
                f"property <{page.external_id}> data-maps to "
                f"{content['data_mapping']['asset_id']}, which its class does not map",
            )
        )
        report.dropped.append(f"property mapping: {report.problems[-1].detail}")
        del content["data_mapping"]
        content.pop("column", None)


def _report_unmapped_subjects(report, graph, nodes, uc_terms, shape_target, refs, planned) -> None:
    """Report subjects typed outside the mapping, once per type and subject."""
    known = set(uc_terms["grounding_types"]) | {
        _OWL + "Restriction",
        _SKOS + "ConceptScheme",
    }
    relationship_iris = refs.get("relationship", set())
    for node, types in sorted(nodes.items(), key=str):
        if _page_type(types, uc_terms) is not None or not isinstance(node, rdflib.URIRef):
            continue
        unknown = {str(t) for t in types} - known
        if not unknown:
            continue
        target = shape_target.get(node)
        if target is not None and target in relationship_iris:
            continue  # folded into that relationship's axioms
        for type_iri in sorted(unknown):
            report.problems.append(
                Problem(
                    "unsupported",
                    f"subject {node} of type {type_iri} is not part of the mapping",
                )
            )


def _node_types(graph) -> dict:
    """Group the URIRef subjects by their rdf:type objects, walking each node once."""
    types: dict = {}
    for subject, _, obj in graph.triples((None, rdflib.URIRef(_RDF + "type"), None)):
        types.setdefault(subject, set()).add(obj)
    scheme = rdflib.URIRef(_SKOS + "ConceptScheme")
    return {
        node: found
        for node, found in types.items()
        if isinstance(node, rdflib.URIRef) and scheme not in found
    }


# uc:pageType's named individuals.
_DECLARED_PAGE_TYPES = {
    "DefaultPage": _DEFAULT,
    "ClassPage": _CLASS,
    "PropertyPage": _PROPERTY,
    "RelationshipPage": _RELATIONSHIP,
}


def _declared_page_type(report, graph, node, uc_terms, inferred: str) -> str:
    """The page type uc:pageType declares, read before the OWL types;
    the OWL types stay the fallback for files from other tools. A declared
    type that disagrees with the node's OWL type wins, and is reported."""
    value = _one(graph, node, [uc_terms["page_type"]])
    if value is None:
        return inferred
    text = str(value)
    declared = _DECLARED_PAGE_TYPES.get(re.split(r"[#/:]", text)[-1])
    if declared is None and text.upper() in (_DEFAULT, _CLASS, _PROPERTY, _RELATIONSHIP):
        declared = text.upper()
    if declared is None:
        report.problems.append(
            Problem("unsupported", f"page <{node}> has an unknown uc:pageType {text}")
        )
        return inferred
    if inferred != _DEFAULT and declared != inferred:
        report.problems.append(
            Problem(
                "page_type_conflict",
                f"page <{node}> declares uc:pageType {declared} but its OWL type is {inferred}; "
                f"the declared type wins",
            )
        )
    return declared


def _page_type(types: set, uc_terms: dict) -> str | None:
    for iri, page_type in [
        (_OWL + "Class", _CLASS),
        (_OWL + "DatatypeProperty", _PROPERTY),
        (_OWL + "ObjectProperty", _RELATIONSHIP),
        (uc_terms["snippet"], _SNIPPET),
        (uc_terms["page"], _DEFAULT),
        (_SKOS + "Concept", _DEFAULT),
    ]:
        if rdflib.URIRef(iri) in types:
            return page_type
    return None


def _one(graph, node, predicate_iris):
    """The first object of any of the predicates, or None."""
    for iri in predicate_iris:
        for obj in graph.objects(node, rdflib.URIRef(iri)):
            return obj
    return None


def _column_text(value) -> str:
    """A column's name: the last segment of a {base}tables/{id}/columns/{name}
    IRI (percent-decoded, as the export encodes it), or the literal's text."""
    text = str(value)
    if isinstance(value, rdflib.URIRef):
        match = re.search(r"[/:]columns/([^/]+)$", text)
        if match is not None:
            return unquote(match.group(1))
    return text


def _all(graph, node, predicate_iris) -> list:
    found = []
    for iri in predicate_iris:
        found.extend(graph.objects(node, rdflib.URIRef(iri)))
    return found


def _label_fields(report, graph, node, content: dict) -> None:
    """The label, synonyms, description and body.

    Labels and descriptions prefer the untagged or @en value when the file
    carries language tags; other languages are reported.
    """
    label = _best_text(report, graph, node, [_RDFS + "label", _SKOS + "prefLabel"], "label")
    if label is not None:
        content["display_name"] = _cut(label.strip())
    synonyms = _normalize_synonyms(str(value) for value in _all(graph, node, [_SKOS + "altLabel"]))
    if synonyms:
        content["synonyms"] = synonyms
    description = _best_text(
        report, graph, node, [_SKOS + "definition", _RDFS + "comment"], "description"
    )
    if description is not None:
        content["description"] = description
    body = _best_text(report, graph, node, [_DCTERMS + "description", _SKOS + "scopeNote"], "body")
    if body is not None:
        content["body"] = body


def _best_text(report, graph, node, predicate_iris, what: str) -> str | None:
    """The best value of a text field: untagged or @en wins over other tags."""
    values = _all(graph, node, predicate_iris)
    if not values:
        return None
    untagged = [v for v in values if not isinstance(v, rdflib.Literal) or v.language is None]
    english = [v for v in values if isinstance(v, rdflib.Literal) and v.language in (None, "en")]
    chosen = english or untagged or values
    if report is not None and len({str(v) for v in values}) > 1:
        report.problems.append(
            Problem("unsupported", f"<{node}> has {len(values)} {what} values; using one")
        )
    return str(chosen[0])


def _restriction_label(graph, node) -> str:
    """A stable name for a restriction: its IRI, or for a blank node (whose
    label rdflib picks at random) the statements that use it."""
    if not isinstance(node, rdflib.BNode):
        return f"<{node}>"
    uses = sorted(
        f"<{subject}> {_short(predicate)}" for subject, predicate in graph.subject_predicates(node)
    )
    on = graph.value(node, rdflib.URIRef(_OWL + "onProperty"))
    detail = f" on <{on}>" if on is not None else ""
    return f"[]{detail} (used by {', '.join(uses) or 'nothing'})"


def _short(predicate) -> str:
    text = str(predicate)
    for prefix, namespace in (("rdfs:", _RDFS), ("owl:", _OWL), ("sh:", _SH), ("skos:", _SKOS)):
        if text.startswith(namespace):
            return prefix + text[len(namespace) :]
    return f"<{text}>"


def _resolve_domain(
    graph, node, known_domains: set[str], default_domain: str | None, preferred: str | None = None
) -> str | None:
    """Prefer the requested domain among listed domains, else use the first or default."""
    listed = []
    for obj in _all(graph, node, [_SKOS + "inScheme", _RDFS + "isDefinedBy"]):
        candidate = re.split(r"[/#:]", str(obj).rstrip("/#"))[-1]
        if candidate in known_domains:
            listed.append(candidate)
    if preferred is not None and preferred in listed:
        return preferred
    if listed:
        return sorted(listed)[0]
    return default_domain


def _plan_class(report, graph, node, content, uc_terms, resolver, refs) -> bool:
    content["page_type"] = _CLASS
    links = _links_for(
        report,
        graph,
        node,
        uc_terms,
        resolver,
        refs,
        relations=_direct_links(graph, node, uc_terms, page_type=_CLASS),
    )
    if links:
        content["asset_links"] = _sorted_links(links)
    _report_unknown_terms(report, graph, node, uc_terms)
    return True


def _plan_property(report, graph, node, iri, content, uc_terms, resolver, refs) -> bool:
    domains = _all(graph, node, [_RDFS + "domain"])
    if not domains:
        report.problems.append(Problem("missing_class", f"property <{iri}> has no rdfs:domain"))
        return False
    applies_to = str(domains[0])
    if applies_to not in refs["class"]:
        report.problems.append(
            Problem("missing_class", f"property <{iri}> has no planned class in the file")
        )
        return False
    if len(domains) > 1:
        report.problems.append(
            Problem(
                "unsupported", f"property <{iri}> has {len(domains)} rdfs:domain values; using one"
            )
        )
    range_node = _one(graph, node, [_RDFS + "range"])
    datatype = _DATATYPES.get(str(range_node)) if range_node is not None else None
    if datatype is None:
        report.problems.append(
            Problem("unsupported", f"property <{iri}> has an unsupported rdfs:range {range_node}")
        )
        return False
    content["page_type"] = _PROPERTY
    content["applies_to"] = _page_ref(applies_to)
    content["datatype"] = datatype
    links = _links_for(
        report,
        graph,
        node,
        uc_terms,
        resolver,
        refs,
        relations=_direct_links(graph, node, uc_terms, page_type=_PROPERTY),
    )
    # DATA_MAPPING is a CLASS-only link category: a property's grounding is the
    # data_mapping field, never an asset link.
    data_mapping = next((link for link in links if link["category"] == "DATA_MAPPING"), None)
    links = [link for link in links if link["category"] != "DATA_MAPPING"]
    if data_mapping is not None:
        content["data_mapping"] = {
            "asset_type": data_mapping["asset_type"],
            "asset_id": data_mapping["asset_id"],
        }
    column, column_table = _column_and_table(graph, node, uc_terms, resolver, data_mapping)
    if column is not None:
        if data_mapping is None and column_table is not None:
            # A column IRI names its table: the grounding comes from the column
            # reference, and the class-mapping check below still applies.
            content["data_mapping"] = {
                "asset_type": "ASSET_TYPE_UC_TABLE",
                "asset_id": column_table["full_name"],
            }
        if column_table is None:
            report.problems.append(
                Problem("unresolved_column", f"property <{iri}> maps column {column} to no table")
            )
        elif not any(c["name"] == column for c in column_table.get("columns", [])):
            report.problems.append(
                Problem(
                    "unresolved_column",
                    f"column {column} of {column_table['full_name']} does not exist",
                )
            )
        else:
            content["column"] = column
    if links:
        content["asset_links"] = _sorted_links(links)
    _report_unknown_terms(report, graph, node, uc_terms)
    return True


def _column_and_table(graph, node, uc_terms, resolver, data_mapping):
    """The property's mapped column and its resolved table.

    The table comes from the property's data mapping, or from a column IRI of
    the form {base}tables/{id}/columns/{name} when the property carries no
    table grounding of its own.
    """
    for obj in _all(graph, node, uc_terms["column_grounding"]):
        text = str(obj)
        match = re.search(r"[/:]tables/([^/?#]+)/columns/(.+)$", text)
        column = _column_text(obj)
        table = None
        if data_mapping is not None and data_mapping["asset_type"] == "ASSET_TYPE_UC_TABLE":
            if resolver is not None:
                table = resolver.resolve_name(data_mapping["asset_id"])
        elif match is not None and resolver is not None:
            table = resolver.resolve_id(match.group(1))
        return column, table
    return None, None


def _plan_relationship(
    report, graph, node, iri, content, uc_terms, resolver, refs, shape_target
) -> bool:
    domains = _all(graph, node, [_RDFS + "domain"])
    ranges = _all(graph, node, [_RDFS + "range"])
    origin = str(domains[0]) if domains else None
    destination = str(ranges[0]) if ranges else None
    if origin not in refs["class"]:
        report.problems.append(
            Problem("missing_endpoint", f"relationship <{iri}> has no origin class in the file")
        )
        return False
    if destination not in refs["class"]:
        report.problems.append(
            Problem(
                "missing_endpoint", f"relationship <{iri}> has no destination class in the file"
            )
        )
        return False
    if len(domains) > 1 or len(ranges) > 1:
        report.problems.append(
            Problem(
                "unsupported",
                f"relationship <{iri}> has multiple rdfs:domain or rdfs:range values; using one of each",
            )
        )
    content["page_type"] = _RELATIONSHIP
    content["origin"] = _page_ref(origin)
    content["destination"] = _page_ref(destination)
    declared = _declared_cardinality(report, graph, node, uc_terms)
    characteristics = _cardinality(graph, node)
    if declared is not None:
        # The export's uc:cardinality wins over the OWL characteristics
        # it replaces; a disagreement is reported, never merged.
        content["cardinality"] = declared
        if characteristics is not None and characteristics != declared:
            report.problems.append(
                Problem(
                    "unsupported",
                    f"relationship <{iri}> has uc:cardinality {declared} but the OWL "
                    f"characteristics say {characteristics}; uc:cardinality wins",
                )
            )
    elif characteristics is not None:
        content["cardinality"] = characteristics
    axioms = _one(graph, node, [uc_terms["axioms"]])
    if axioms is not None:
        content["axioms"] = str(axioms)
    else:
        shapes = [shape for shape, target in shape_target.items() if target == iri]
        text = _axioms_text(graph, node, uc_terms, shapes)
        if text:
            content["axioms"] = text
    links = _links_for(
        report,
        graph,
        node,
        uc_terms,
        resolver,
        refs,
        relations=_direct_links(graph, node, uc_terms, page_type=_RELATIONSHIP),
    )
    if links:
        content["asset_links"] = _sorted_links(links)
    return True


_CARDINALITIES = {"MANY_TO_ONE", "ONE_TO_ONE", "ONE_TO_MANY", "MANY_TO_MANY"}

# Record metadata the export carries but the content doesn't: never part of the axioms.
_IGNORED_TERMS = {
    _DCTERMS + "created",
    _DCTERMS + "modified",
    _DCTERMS + "contributor",
    _SKOS + "inScheme",
    _SKOS + "notation",
    _SKOS + "example",
    # The SHACL term the cardinality rule consumes; a sh:maxCount other than 1
    # is unconsumed and stays in the axioms.
    _SH + "path",
}


def _report_unknown_terms(report, graph, node, uc_terms) -> None:
    """Report each predicate the mapping doesn't consume, once per node and predicate."""
    skipped = _mapped_predicates(uc_terms) | _IGNORED_TERMS | uc_terms["ignored"]
    seen = set()
    for predicate in graph.predicates(node, None):
        iri = str(predicate)
        if iri in skipped or (node, predicate) in seen:
            continue
        seen.add((node, predicate))
        report.problems.append(
            Problem("unsupported", f"predicate {iri} is not part of the mapping")
        )


# The uc:assetLink nodes of the Turtle export: each link also
# appears as a blank node with uc:asset, uc:category, uc:assetType,
# uc:assetScopeId and the link's other fields (display name, update time,
# columns). Links are read per link: a direct triple whose asset no node
# covers is that link's fallback, so a file with some of each loses nothing
# and duplicates nothing.
_RELATION_CATEGORIES = {
    "CHILD_OF",
    "EQUIVALENT_TO",
    "REPLACES",
    "CHILD_RELATIONSHIP_OF",
    "EQUIVALENT_RELATIONSHIP",
}
_CATEGORIES = _RELATION_CATEGORIES | {"SOURCE", "RELATED_ASSETS", "DATA_MAPPING"}

# The vocabulary's named individuals for link categories and asset types,
# upper-cased to their API enums: uc:SourceLink, uc:DraftState, uc:UcTable,
# uc:UcFunction, uc:AccountPage, uc:PageAsset and uc:ExternalUrl (VOCAB.md
# beside the server's sample exports is definitive). Literal API enum strings
# are always accepted too. One table, so a VOCAB.md correction is one line.
_ENUM_NAMES = {
    "SOURCE_LINK": "SOURCE",
    "DRAFT_STATE": "DRAFT",
    "UC_TABLE": "ASSET_TYPE_UC_TABLE",
    "FUNCTION": "FUNCTION",
    "ACCOUNT_PAGE": "ASSET_TYPE_ACCOUNT_PAGE",
    "PAGE_ASSET": "ASSET_TYPE_ACCOUNT_PAGE",
    "EXTERNAL_URL": "ASSET_TYPE_EXTERNAL_URL",
}


# The API enum values whose named individuals normalize to themselves.
_ACCEPTED_ENUMS = (
    _CATEGORIES
    | _CARDINALITIES
    | {
        "BUSINESS_TERM",
        "TABLE_SEMANTICS",
        "METRIC_DEFINITION",
        "DIMENSION",
        "FILTER",
        "JOIN_HINT",
        "DATA_QUALITY",
        "EXAMPLE_QUERY",
        "OTHER",
        "IMPORTED",
        "LEARNED",
        "DRAFT",
        "PUBLISHED",
    }
)


def _enum_value(value: str) -> str | None:
    """The API enum for an exported named individual or literal, or None.

    A literal API string ("METRIC_DEFINITION") passes through as itself; a
    CamelCase named individual (uc:MetricDefinition) normalizes to it.
    """
    local = str(value).rsplit("#", 1)[-1].rsplit("/", 1)[-1]
    upper = local if local.isupper() else _upper_snake(local)
    if upper.endswith("_FUNCTION") or upper == "FUNCTION":
        return "FUNCTION"
    if upper.startswith("ASSET_TYPE_") or upper in _ACCEPTED_ENUMS:
        return upper
    return _ENUM_NAMES.get(upper)


def _enum_of(graph, node, term: str) -> str | None:
    value = _one(graph, node, [term])
    return None if value is None else _enum_value(str(value))


def _page_ref(external_id: str) -> str:
    """A local reference to a page node; resolved before any API write."""
    return f"external_ids/{external_id}"


def _links_for(report, graph, node, uc_terms, resolver, refs, *, relations: list) -> list:
    """Read asset-link nodes and direct predicates, without duplicating links."""
    links = []
    covered = set()
    for link_node in graph.objects(node, rdflib.URIRef(uc_terms["asset_link"])):
        asset = _one(graph, link_node, [uc_terms["asset"]])
        category = _enum_of(graph, link_node, uc_terms["category"])
        if asset is None or category is None:
            detail = f"<{node}> has a uc:assetLink without an asset or category"
            report.problems.append(Problem("unsupported", detail))
            report.dropped.append(f"link: {detail}")
            continue
        problem_count, dropped_count = len(report.problems), len(report.dropped)
        link = _merge_link(
            report,
            graph,
            node,
            category,
            asset,
            _enum_of(graph, link_node, uc_terms["asset_type"]),
            uc_terms,
            resolver,
            refs,
        )
        covered.add((category, str(asset)))
        if link is not None:
            links.append(link)
        elif len(report.problems) > problem_count and len(report.dropped) == dropped_count:
            report.dropped.append(f"link from <{node}>: {report.problems[-1].detail}")
    for predicate, category in relations:
        for obj in graph.objects(node, rdflib.URIRef(predicate)):
            if (category, str(obj)) in covered:
                continue
            problem_count, dropped_count = len(report.problems), len(report.dropped)
            link = _merge_link(
                report,
                graph,
                node,
                category,
                obj,
                None,
                uc_terms,
                resolver,
                refs,
            )
            if link is not None:
                links.append(link)
            elif len(report.problems) > problem_count and len(report.dropped) == dropped_count:
                report.dropped.append(f"link from <{node}>: {report.problems[-1].detail}")
    # Identical links reached through two predicates appear once, matched on
    # the resolved category, asset type and asset id.
    unique = []
    seen_keys = set()
    for link in links:
        key = (link["category"], link["asset_type"], link["asset_id"])
        if key not in seen_keys:
            seen_keys.add(key)
            unique.append(link)
    return [link for link in unique if _link_allowed(report, node, link)]


_MAX_URL_LENGTH = 2048
_HOST = re.compile(
    r"(?:[A-Za-z0-9](?:[A-Za-z0-9-]*[A-Za-z0-9])?\.)*[A-Za-z0-9](?:[A-Za-z0-9-]*[A-Za-z0-9])?\.?"
)


def _is_http_url(value: str) -> bool:
    """An absolute http(s) URL the server's java.net.URI check accepts: a
    hostname of letters, digits, hyphens and dots (or a bracketed IPv6
    literal), and only well-formed %XX escapes."""
    match = re.match(r"(?i)https?://([^/?#]*)", value)
    if match is None or re.search(r"\s", value):
        return False
    authority = match.group(1).rsplit("@", 1)[-1]
    host = re.sub(r":\d*$", "", authority)
    if not (_HOST.fullmatch(host) or re.fullmatch(r"\[[0-9A-Fa-f:.]+\]", host)):
        return False
    return re.search(r"%(?![0-9A-Fa-f]{2})", value) is None


def _link_allowed(report, node, link: dict) -> bool:
    """Reject unsupported functions and invalid external URLs."""
    asset_type, asset_id = link["asset_type"], link["asset_id"]
    reason = None
    if asset_type == "FUNCTION":
        reason = f"function {asset_id} is not supported"
    elif asset_type == "ASSET_TYPE_EXTERNAL_URL":
        if not _is_http_url(asset_id):
            reason = f"{asset_id} is not an absolute http(s) URL"
        elif len(asset_id) > _MAX_URL_LENGTH:
            reason = f"a URL longer than {_MAX_URL_LENGTH} characters ({asset_id[:60]}...)"
    if reason is None:
        return True
    report.problems.append(Problem("unsupported_link", f"<{node}>: {reason}; link left out"))
    report.dropped.append(f"link from <{node}>: {reason}")
    return False


def _direct_links(graph, node, uc_terms, *, page_type: str) -> list:
    """The direct-predicate links, as (predicate, category) pairs."""
    pairs = [(predicate, "DATA_MAPPING") for predicate in uc_terms["table_grounding"]]
    pairs += [
        (_RDFS + "seeAlso", "RELATED_ASSETS"),
        (_SKOS + "related", "RELATED_ASSETS"),
        (_DCTERMS + "source", "SOURCE"),
    ]
    if page_type == _CLASS:
        pairs += [
            (_RDFS + "subClassOf", "CHILD_OF"),
            (_OWL + "equivalentClass", "EQUIVALENT_TO"),
            (_DCTERMS + "replaces", "REPLACES"),
        ]
    elif page_type in (_PROPERTY, _RELATIONSHIP):
        pairs += [
            (_RDFS + "subPropertyOf", "CHILD_RELATIONSHIP_OF"),
            (_OWL + "equivalentProperty", "EQUIVALENT_RELATIONSHIP"),
        ]
    return pairs


def _merge_link(
    report,
    graph,
    node,
    category,
    asset,
    asset_type,
    uc_terms,
    resolver,
    refs,
) -> dict | None:
    """One page link from an uc:assetLink node or a direct predicate."""
    iri = str(asset)
    if category in _RELATION_CATEGORIES:
        if isinstance(asset, rdflib.BNode):
            if (
                asset,
                rdflib.URIRef(_RDF + "type"),
                rdflib.URIRef(_OWL + "Restriction"),
            ) not in graph:
                report.problems.append(
                    Problem("unsupported", f"<{node}> has a blank-node class expression")
                )
            return None
        # The CLASS relations point at planned classes, the relationship
        # relations at planned relationships.
        allowed = refs.get(
            "class" if category in ("CHILD_OF", "EQUIVALENT_TO", "REPLACES") else "relationship",
            set(),
        )
        if iri == str(node):
            report.problems.append(Problem("unsupported", f"<{node}> links itself as {category}"))
            return None
        if iri not in allowed:
            report.problems.append(
                Problem(
                    "missing_class",
                    f"<{node}> {category} target {asset} is not a planned page of the file",
                )
            )
            return None
        return {
            "category": category,
            "asset_type": "ASSET_TYPE_ACCOUNT_PAGE",
            "asset_id": _page_ref(iri),
        }
    if category not in ("SOURCE", "RELATED_ASSETS", "DATA_MAPPING"):
        report.problems.append(
            Problem("unsupported", f"<{node}> has a link of category {category}")
        )
        return None
    kind = asset_type or _infer_asset_type(graph, asset, uc_terms, refs.get("page", set()))
    if category == "DATA_MAPPING" and kind == "ASSET_TYPE_EXTERNAL_URL":
        # A data mapping grounds to a UC asset; a node carrying uc:fullName but
        # no type is a UC table unless typed as a function.
        kind = "FUNCTION" if _is_function_node(graph, asset, uc_terms) else "ASSET_TYPE_UC_TABLE"
    if kind == "ASSET_TYPE_ACCOUNT_PAGE":
        if category == "DATA_MAPPING":
            report.problems.append(
                Problem("unsupported", f"<{node}> data-maps to the page {asset}")
            )
            return None
        if iri == str(node):
            report.problems.append(Problem("unsupported", f"<{node}> links itself as {category}"))
            return None
        if iri in refs.get("page", set()):
            return {
                "category": category,
                "asset_type": "ASSET_TYPE_ACCOUNT_PAGE",
                "asset_id": _page_ref(iri),
            }
        report.problems.append(
            Problem(
                "missing_class",
                f"<{node}> links the page {asset}, which is not a planned page of the file",
            )
        )
        return None
    if kind == "FUNCTION" or _is_function_node(graph, asset, uc_terms):
        report.dropped.append(f"function link <{asset}>: functions are not supported")
        report.problems.append(
            Problem("unsupported_link", f"<{node}> function link <{asset}> is not supported")
        )
        return None
    if kind == "ASSET_TYPE_UC_TABLE":
        return _uc_asset_link(report, graph, node, category, kind, asset, uc_terms, resolver)
    if kind != "ASSET_TYPE_EXTERNAL_URL":
        report.problems.append(
            Problem("unsupported_link", f"<{node}> has unsupported asset type {kind}")
        )
        return None
    return {"category": category, "asset_type": "ASSET_TYPE_EXTERNAL_URL", "asset_id": iri}


def _is_function_node(graph, asset, uc_terms) -> bool:
    if (asset, None, None) not in graph:
        return False
    return uc_terms["function"] in {
        str(obj) for obj in graph.objects(asset, rdflib.URIRef(_RDF + "type"))
    }


def _infer_asset_type(graph, asset, uc_terms, page_iris) -> str:
    """The asset type of a link with no uc:assetType, from the file's own shape."""
    if (asset, None, None) in graph:
        types = {str(obj) for obj in graph.objects(asset, rdflib.URIRef(_RDF + "type"))}
        if uc_terms["function"] in types:
            return "FUNCTION"
        if uc_terms["table"] in types:
            return "ASSET_TYPE_UC_TABLE"
        if str(asset) in page_iris:
            return "ASSET_TYPE_ACCOUNT_PAGE"
        if _full_name_of(graph, asset, uc_terms) is not None:
            return "ASSET_TYPE_UC_TABLE"
    iri = str(asset)
    if re.search(r"[/:]functions/[^/?#]+$", iri):
        return "FUNCTION"
    if re.search(r"[/:]tables/[^/?#]+$", iri):
        return "ASSET_TYPE_UC_TABLE"
    return "ASSET_TYPE_EXTERNAL_URL"


def _uc_asset_link(report, graph, node, category, kind, asset, uc_terms, resolver) -> dict | None:
    """A table link, carrying the asset's full name rather than an IRI."""
    full_name = None
    if resolver is not None:
        table, reason = resolver.resolve_node(asset)
        if table is None:
            _grounding_problem(report, reason)
            return None
        full_name = table["full_name"]
    if full_name is None:
        full_name = _full_name_of(graph, asset, uc_terms)
    if full_name is None:
        report.problems.append(
            Problem("unresolved_table", f"<{node}> links {asset}, which has no table name")
        )
        return None
    return {"category": category, "asset_type": kind, "asset_id": full_name}


def _full_name_of(graph, asset, uc_terms) -> str | None:
    """A linked asset's full name: its uc:fullName, or a three-part rdfs:label."""
    if (asset, None, None) not in graph:
        return None
    for name in graph.objects(asset, rdflib.URIRef(uc_terms["full_name"])):
        return str(name)
    for label in graph.objects(asset, rdflib.URIRef(_RDFS + "label")):
        if len(str(label).split(".")) == 3:
            return str(label)
    return None


def _grounding_problem(report, reason: str | None) -> None:
    kind = "workspace_object" if reason and "workspace" in reason else "unresolved_table"
    if reason and "the importer refuses" in reason:
        kind = "refused_catalog"
    detail = reason or "a grounding reference does not resolve"
    report.problems.append(Problem(kind, detail))
    report.dropped.append(f"grounding: {detail}")


def _sorted_links(links: list) -> list:
    return sorted(links, key=lambda link: (link["category"], link["asset_type"], link["asset_id"]))


def _declared_cardinality(report, graph, node, uc_terms) -> str | None:
    """The export's uc:cardinality named individual, as an API value."""
    value = _one(graph, node, [uc_terms["cardinality"]])
    if value is None:
        return None
    name = _enum_value(str(value))
    if name not in _CARDINALITIES:
        report.problems.append(
            Problem("unsupported", f"relationship <{node}> has an unknown uc:cardinality {value}")
        )
        return None
    return name


def _cardinality(graph, node) -> str | None:
    types = {str(obj) for obj in graph.objects(node, rdflib.URIRef(_RDF + "type"))}
    functional = _OWL + "FunctionalProperty" in types
    inverse = _OWL + "InverseFunctionalProperty" in types
    if functional and inverse:
        return "ONE_TO_ONE"
    if functional:
        return "MANY_TO_ONE"
    if inverse:
        return "ONE_TO_MANY"
    # sh:maxCount 1, on the property or on a shape whose sh:path is the property.
    for subject in {node, *graph.subjects(rdflib.URIRef(_SH + "path"), node)}:
        max_count = _one(graph, subject, [_SH + "maxCount"])
        if max_count is not None and str(max_count) == "1":
            return "MANY_TO_ONE"
    return None


def _axioms_text(graph, node, uc_terms, shapes=()) -> str:
    """Serialize the statements the mapping doesn't consume as Turtle text.

    A blank-node object (an ``owl:propertyChainAxiom`` list, a ``sh:property``
    shape) carries its bounded description, and ``sh:`` shapes whose
    ``sh:path`` is the relationship are included, so nothing about the
    relationship is lost. A ``sh:maxCount`` of 1 is consumed as the
    cardinality; other values stay here.

    The text is one N-Triples-style statement per line — N-Triples is valid
    Turtle — with blank-node labels assigned canonically from the graph
    structure alone, so shared or cyclic blank nodes serialize identically
    across imports and rdflib's random labels never reach the stored text.
    """
    module = rdflib
    skip = _mapped_predicates(uc_terms) | _IGNORED_TERMS | uc_terms["ignored"]
    typed = {
        _OWL + "Class",
        _OWL + "DatatypeProperty",
        _OWL + "ObjectProperty",
        _OWL + "FunctionalProperty",
        _OWL + "InverseFunctionalProperty",
    }
    triples: list = []
    visited: set = set()

    def collect(subject, top=True):
        if subject in visited:
            return
        visited.add(subject)
        for predicate, obj in graph.predicate_objects(subject):
            if top and str(predicate) in skip:
                continue
            if top and predicate == module.URIRef(_SH + "maxCount") and str(obj) == "1":
                continue
            if top and predicate == module.URIRef(_RDF + "type") and str(obj) in typed:
                continue
            triples.append((subject, predicate, obj))
            if isinstance(obj, module.BNode):
                collect(obj, top=False)

    collect(node)
    for shape in shapes:
        collect(shape)
    if not triples:
        return ""

    # Canonical blank-node labels: refine each node's neighborhood signature
    # until stable, then number the nodes in sorted-signature order. Nodes
    # with equal signatures are interchangeable, so any order among them
    # yields the same lines.
    bnodes = {t for triple in triples for t in triple if isinstance(t, module.BNode)}
    labels: dict = {b: 0 for b in bnodes}
    for _ in range(len(bnodes) + 1):
        signatures = {}
        for b in bnodes:
            outgoing = sorted(
                (str(predicate), _term_key(obj, labels)) for s, predicate, obj in triples if s == b
            )
            incoming = sorted(
                (_term_key(subject, labels), str(predicate))
                for subject, predicate, obj in triples
                if obj == b
            )
            signatures[b] = (outgoing, incoming)
        order = sorted(bnodes, key=lambda b: repr(signatures[b]))
        new_labels = {b: index for index, b in enumerate(order)}
        if new_labels == labels:
            break
        labels = new_labels

    lines = sorted(
        f"{_term_text(subject, labels)} {_term_text(predicate, labels)} {_term_text(obj, labels)} ."
        for subject, predicate, obj in triples
    )
    return "\n".join(lines)


def _term_key(term, labels) -> tuple:
    """A label-independent sort key for one term."""
    if isinstance(term, rdflib.BNode):
        return ("b", labels.get(term, -1))
    return ("t", str(term))


def _term_text(term, labels) -> str:
    if isinstance(term, rdflib.BNode):
        return f"_:b{labels.get(term, 0)}"
    if isinstance(term, rdflib.Literal):
        import json

        text = json.dumps(str(term))
        if term.language:
            return f"{text}@{term.language}"
        if term.datatype is not None and str(term.datatype) != _XSD + "string":
            return f"{text}^^<{term.datatype}>"
        return text
    return f"<{term}>"


def _mapped_predicates(uc_terms: dict) -> set[str]:
    return {
        _RDF + "type",
        _RDFS + "label",
        _SKOS + "prefLabel",
        _SKOS + "altLabel",
        _SKOS + "definition",
        _RDFS + "comment",
        _DCTERMS + "description",
        _SKOS + "scopeNote",
        _SKOS + "inScheme",
        _RDFS + "isDefinedBy",
        _RDFS + "domain",
        _RDFS + "range",
        _RDFS + "subClassOf",
        _OWL + "equivalentClass",
        _DCTERMS + "replaces",
        _RDFS + "subPropertyOf",
        _OWL + "equivalentProperty",
        _RDFS + "seeAlso",
        _SKOS + "related",
        _DCTERMS + "source",
        *uc_terms["table_grounding"],
        *uc_terms["column_grounding"],
        uc_terms["axioms"],
        uc_terms["cardinality"],
        uc_terms["asset_link"],
        uc_terms["page_type"],
        uc_terms["columns"],
        uc_terms["keys"],
        uc_terms["asset"],
        uc_terms["category"],
        uc_terms["asset_type"],
        uc_terms["asset_scope_id"],
        uc_terms["display_name"],
        uc_terms["update_time"],
    }


def _uc_terms(uc_namespace: str) -> dict:
    """The uc: term IRIs for one namespace, plus the R2RML grounding predicates."""
    return {
        "page": uc_namespace + "Page",
        "page_type": uc_namespace + "pageType",
        "snippet": uc_namespace + "Snippet",
        "kind": uc_namespace + "kind",
        "column": uc_namespace + "column",
        "sql": uc_namespace + "sql",
        "expression": uc_namespace + "expression",
        "dialect": uc_namespace + "dialect",
        "alias": uc_namespace + "alias",
        "join": uc_namespace + "join",
        "left": uc_namespace + "left",
        "right": uc_namespace + "right",
        "key": uc_namespace + "key",
        "keys": uc_namespace + "keys",
        "columns": uc_namespace + "columns",
        "left_column": uc_namespace + "leftColumn",
        "right_column": uc_namespace + "rightColumn",
        "condition": uc_namespace + "condition",
        "cardinality": uc_namespace + "cardinality",
        "tag": uc_namespace + "tag",
        "confidence": uc_namespace + "confidence",
        "axioms": uc_namespace + "axioms",
        "asset_link": uc_namespace + "assetLink",
        "asset": uc_namespace + "asset",
        "category": uc_namespace + "category",
        "asset_type": uc_namespace + "assetType",
        "asset_scope_id": uc_namespace + "assetScopeId",
        "display_name": uc_namespace + "displayName",
        "update_time": uc_namespace + "updateTime",
        "table": uc_namespace + "Table",
        "function": uc_namespace + "Function",
        "grounding_types": {
            uc_namespace + "Table",
            uc_namespace + "Function",
            uc_namespace + "Catalog",
            uc_namespace + "Schema",
            uc_namespace + "Domain",
            uc_namespace + "KnowledgeSource",
            "http://www.w3.org/ns/dcat#Dataset",
        },
        "full_name": uc_namespace + "fullName",
        "source": uc_namespace + "source",
        "external_id": uc_namespace + "externalId",
        # Record metadata the export carries on pages and snippets: read by no field,
        # reported as no other vocabulary, never part of the axioms.
        "ignored": {
            uc_namespace + term
            for term in (
                "state",
                "ownerId",
                "creatorId",
                "draft",
                "tagKey",
                "origin",
                "source",
                "externalId",
                "sourceUpdateTime",
                "contentHash",
                "kind",
                "column",
                "tag",
                "confidence",
                "sql",
                "join",
            )
        },
        "table_grounding": [
            uc_namespace + "tableSemanticAssignment",
            uc_namespace + "mapsTo",
            _RR + "logicalTable",
        ],
        "column_grounding": [
            uc_namespace + "columnSemanticAssignment",
            uc_namespace + "mapsToColumn",
            _RR + "column",
        ],
    }


def _column_name(graph, node, uc_terms) -> str | None:
    for obj in _all(graph, node, uc_terms["column_grounding"]):
        text = str(obj)
        match = re.search(r"[/:]tables/[^/:]+[/:]columns/(.+)$", text)
        return match.group(1) if match else text
    return None


def _kind_name(node) -> str:
    """uc:MetricDefinition, or the literal "METRIC_DEFINITION", becomes METRIC_DEFINITION."""
    if node is None:
        return "OTHER"
    return _enum_value(str(node)) or "OTHER"


def _upper_snake(name: str) -> str:
    """OneToMany becomes ONE_TO_MANY."""
    return re.sub(r"(?<!^)(?=[A-Z])", "_", name).upper()


def _cut(headline: str, limit: int = _MAX_HEADLINE) -> str:
    encoded = headline.encode("utf-16-le")
    if len(encoded) <= 2 * limit:
        return headline
    if limit <= 0:
        return ""
    prefix = encoded[: 2 * (limit - 1)].decode("utf-16-le", errors="ignore")
    return prefix + "…"


def import_rdf(
    file: Path,
    uri: str = "http://localhost:8080",
    token: str | None = None,
    *,
    fmt: str | None = None,
    uc_namespace: str = UC_NAMESPACE,
    domain: str | None = None,
    dry_run: bool = False,
    publish: bool = False,
    client: KnowledgeClient | None = None,
) -> ImportReport:
    """Import pages, matching published first and then a unique visible draft.

    Ambiguous drafts are dropped rather than selecting another owner's draft at random.
    Existing links absent from the file are retained and reported. ``publish`` also
    publishes matched drafts; without it existing published pages stay published.
    """
    graph = load_graph(file, fmt)
    client = client or KnowledgeClient(uri, token)
    report = plan_import(graph, uc_namespace=uc_namespace, domain=domain, client=client)
    _write_pages(report, client, dry_run=dry_run, publish=publish)
    return report


_PAGE_FIELDS = (
    "body",
    "synonyms",
    "description",
    "datatype",
    "applies_to",
    "data_mapping",
    "column",
    "origin",
    "destination",
    "cardinality",
    "axioms",
)
_LINK_CATEGORIES = {
    _DEFAULT: ("SOURCE", "RELATED_ASSETS"),
    _CLASS: ("SOURCE", "RELATED_ASSETS", "DATA_MAPPING", "CHILD_OF", "EQUIVALENT_TO", "REPLACES"),
    _PROPERTY: ("SOURCE", "RELATED_ASSETS"),
    _RELATIONSHIP: ("SOURCE", "RELATED_ASSETS", "CHILD_RELATIONSHIP_OF", "EQUIVALENT_RELATIONSHIP"),
}


def _normalize_synonyms(values):
    """Match the Pages API's trim, deduplication and sorting rules."""
    return sorted({value.strip() for value in values if value.strip()})


def _field_comparable(name, value):
    if name == "synonyms" and value is not None:
        value = _normalize_synonyms(value)
    return _comparable(value)


def _comparable(value):
    if isinstance(value, dict):
        value = {key: _comparable(item) for key, item in value.items()}
        value = {key: item for key, item in value.items() if item is not None}
    elif isinstance(value, list):
        value = sorted((_comparable(item) for item in value), key=repr)
    return None if value in (None, "", [], {}) else value


def _display_scope(page):
    """Return the published-name scope, or None when a typed reference is unreadable."""
    page_type = page.get("page_type") or _DEFAULT
    fields = {_PROPERTY: ("applies_to",), _RELATIONSHIP: ("origin", "destination")}.get(
        page_type, ()
    )
    if any(not page.get(field) for field in fields):
        return None
    group = "CLASS_OR_DEFAULT" if page_type in (_CLASS, _DEFAULT) else page_type
    return (page.get("domain"), group, page.get("display_name"), *(page[field] for field in fields))


def _write_pages(report: ImportReport, client: KnowledgeClient, *, dry_run: bool, publish: bool):
    """Match and write classes first, then add cross-page links after targets exist."""
    existing = list(client.list_pages())
    by_key = {}
    for page in existing:
        key = (page.get("domain"), page.get("page_type") or _DEFAULT, page.get("display_name"))
        by_key.setdefault(key, []).append(page)

    matched = {}
    refs = {}
    planned_keys = set()
    published_scopes = {}
    pending_links = []
    outcomes = {}
    stored_links = {}
    for page in existing:
        if page.get("state") == "PUBLISHED":
            scope = _display_scope(page)
            if scope is not None:
                published_scopes[scope] = page["name"]

    for page in sorted(
        report.pages,
        key=lambda p: {_CLASS: 0, _DEFAULT: 1, _PROPERTY: 2, _RELATIONSHIP: 3}.get(
            p.content.get("page_type"), 1
        ),
    ):
        iri, content = page.external_id, page.content
        values = {k: v for k, v in content.items() if k not in ("asset_links", "domain")}
        unresolved = False
        for field_name in ("applies_to", "origin", "destination"):
            ref = values.get(field_name)
            if isinstance(ref, str) and ref.startswith("external_ids/"):
                target = ref.removeprefix("external_ids/")
                if target not in refs:
                    report.dropped.append(f"page <{iri}>: unresolved {field_name} <{target}>")
                    unresolved = True
                    break
                values[field_name] = refs[target]
        if unresolved:
            continue
        page_type = values.get("page_type") or _DEFAULT
        key = (content.get("domain"), page_type, content["display_name"])
        scope = _display_scope({**values, "domain": content.get("domain")})
        scoped_key = (*key, scope)
        candidates = []
        unknown_scope = False
        for candidate in by_key.get(key, []):
            candidate_scope = _display_scope(candidate)
            if candidate_scope is None:
                candidate = client.get_page(candidate["name"])
                candidate_scope = _display_scope(candidate)
            if candidate_scope is None:
                unknown_scope = True
            elif candidate_scope == scope:
                candidates.append(candidate)
        published = [p for p in candidates if p.get("state") == "PUBLISHED"]
        drafts = [p for p in candidates if p.get("state", "DRAFT") == "DRAFT"]
        if (
            unknown_scope
            or scoped_key in planned_keys
            or len(published) > 1
            or (not published and len(drafts) > 1)
        ):
            report.dropped.append(f"page <{iri}>: ambiguous display name {key[2]!r} in its scope")
            continue
        planned_keys.add(scoped_key)
        selected = (published or drafts or [None])[0]
        if (
            publish
            and scope in published_scopes
            and (selected is None or published_scopes[scope] != selected["name"])
        ):
            report.dropped.append(
                f"page <{iri}>: published display name {key[2]!r} is already in use"
            )
            continue
        record = client.get_page(selected["name"]) if selected else None
        matched[iri] = record
        if record:
            refs[iri] = record["name"]
            report._matched_page_iris.add(iri)
        elif dry_run:
            refs[iri] = f"pages/planned-{len(refs)}"
        if publish:
            published_scopes[scope] = refs.get(iri, iri)
        label = f"page {content['display_name']}"
        try:
            if record is None:
                if not dry_run:
                    created = client.create_page(
                        content["domain"], state="PUBLISHED" if publish else "DRAFT", **values
                    )
                    refs[iri] = created["name"]
                if publish:
                    report.published += 1
                outcomes[iri] = ("created", label)
            else:
                fields = {
                    key: values.get(key)
                    for key in _PAGE_FIELDS
                    if key in values
                    and _field_comparable(key, values[key])
                    != _field_comparable(key, record.get(key))
                }
                if publish and record.get("state") != "PUBLISHED":
                    fields["state"] = "PUBLISHED"
                if fields and not dry_run:
                    client.update_page(record["name"], fields)
                if "state" in fields:
                    report.published += 1
                outcomes[iri] = ("updated" if fields else "unchanged", label)
            links = content.get("asset_links", [])
            if record:
                for category in _LINK_CATEGORIES[content.get("page_type") or _DEFAULT]:
                    stored_links[(iri, category)] = list(
                        client.list_page_asset_links(record["name"], category)
                    )
            # Class table links must exist before property data_mapping validation.
            immediate = [link for link in links if link["asset_type"] != "ASSET_TYPE_ACCOUNT_PAGE"]
            deferred = [link for link in links if link["asset_type"] == "ASSET_TYPE_ACCOUNT_PAGE"]
            pending_links.append((iri, record, deferred))
            _write_links(client, report, iri, refs, immediate, dry_run, outcomes, stored_links)
        except KnowledgeApiError as error:
            report.failures.append(
                {"external_id": iri, "error_code": error.error_code, "message": str(error)}
            )
    for iri, _record, links in pending_links:
        if iri not in outcomes or iri not in refs:
            continue
        try:
            _write_links(client, report, iri, refs, links, dry_run, outcomes, stored_links)
        except KnowledgeApiError as error:
            report.failures.append(
                {"external_id": iri, "error_code": error.error_code, "message": str(error)}
            )
    for page in report.pages:
        iri = page.external_id
        if iri not in outcomes or matched[iri] is None:
            continue
        desired = set()
        for link in page.content.get("asset_links", []):
            asset_id = link["asset_id"]
            if asset_id.startswith("external_ids/"):
                asset_id = refs.get(asset_id.removeprefix("external_ids/"), asset_id)
            desired.add(_link_key(link["category"], link["asset_type"], asset_id))
        for (owner, category), links in stored_links.items():
            if owner != iri:
                continue
            for link in links:
                key = _link_key(category, link.get("asset_type"), link.get("asset_id"))
                if key not in desired:
                    report.problems.append(
                        Problem(
                            "retained_link",
                            f"page <{iri}> retains stale {category} link to {link.get('asset_id')}",
                        )
                    )
    for outcome, label in outcomes.values():
        getattr(report, outcome).append(label)
    report.counts = {
        name.upper(): len(getattr(report, name))
        for name in ("created", "updated", "unchanged", "dropped")
    }


def _link_key(category, asset_type, asset_id):
    if asset_type == "ASSET_TYPE_ACCOUNT_PAGE" and asset_id:
        asset_id = asset_id.removeprefix("pages/")
    return category, asset_type, asset_id


def _write_links(client, report, iri, refs, links, dry_run, outcomes, stored_links):
    for category in sorted({link["category"] for link in links}):
        stored = stored_links.get((iri, category), [])
        for link in (link for link in links if link["category"] == category):
            asset_id = link["asset_id"]
            if asset_id.startswith("external_ids/"):
                target = asset_id.removeprefix("external_ids/")
                if target not in refs:
                    report.dropped.append(f"link from <{iri}>: unresolved page <{target}>")
                    continue
                asset_id = refs[target]
            if any(
                _link_key(category, item.get("asset_type"), item.get("asset_id"))
                == _link_key(category, link["asset_type"], asset_id)
                for item in stored
            ):
                continue
            if not dry_run:
                client.create_page_asset_link(refs[iri], category, link["asset_type"], asset_id)
            if outcomes[iri][0] == "unchanged":
                outcomes[iri] = ("updated", outcomes[iri][1])


_GROUNDING_PROBLEMS = (
    "unresolved_table",
    "unresolved_column",
    "workspace_object",
)


def grounding_lines(report: ImportReport) -> list[str]:
    """The groundings a run would write, for the dry run's approval step: each
    CLASS page's data-mapped tables, each PROPERTY's table and
    column, each RELATIONSHIP's origin and destination, then every grounding
    that won't resolve."""
    names = {page.external_id: page.content.get("display_name", "") for page in report.pages}

    def page_name(reference: str | None) -> str:
        return names.get((reference or "").removeprefix("external_ids/"), reference or "?")

    lines = []
    for page in report.pages:
        content, name = page.content, page.content.get("display_name", "")
        page_type = content.get("page_type")
        if page_type == _CLASS:
            for link in content.get("asset_links", []):
                if link["category"] == "DATA_MAPPING":
                    lines.append(f"  ground {name} -> {link['asset_id']}")
        elif page_type == _PROPERTY and content.get("data_mapping"):
            target = content["data_mapping"]["asset_id"]
            if content.get("column"):
                target = f"{target}.{content['column']}"
            lines.append(f"  ground {name} -> {target}")
        elif page_type == _RELATIONSHIP:
            lines.append(
                f"  relate {name}: {page_name(content.get('origin'))} -> "
                f"{page_name(content.get('destination'))}"
            )
    for problem in report.problems:
        if problem.kind in _GROUNDING_PROBLEMS:
            lines.append(f"  unresolved {problem.detail}")
    if lines:
        lines.insert(
            0, f"groundings {sum(1 for line in lines if not line.startswith('  unresolved'))}"
        )
    return lines


def print_report(report: ImportReport, *, dry_run: bool) -> None:
    """Print the same outcomes and reasons for a dry run or a real import."""
    for action in ("created", "updated", "unchanged", "dropped"):
        items = getattr(report, action)
        _out(f"{action} {len(items)}")
        for item in items:
            _out(f"  {item}")
    for line in grounding_lines(report):
        _out(line)
    for problem in report.problems:
        _out(f"  {problem.kind}: {problem.detail}")
    for failure in report.failures:
        _out(f"failed {failure.get('external_id', '?')}: {failure.get('message', '')}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="uc-knowledge-import-rdf", description="Import an ontology file as pages."
    )
    parser.add_argument("--file", required=True, type=Path, help="the ontology file")
    parser.add_argument(
        "--format", choices=sorted(_FORMATS), help="default: the file suffix, else guessed"
    )
    parser.add_argument("--uc-namespace", default=UC_NAMESPACE, help="the IRI for uc: terms")
    parser.add_argument("--domain", help="the domain for nodes that name none")
    parser.add_argument("--uri", default="http://localhost:8080", help="the server URI")
    parser.add_argument("--token", default=os.environ.get("UC_TOKEN"), help="default $UC_TOKEN")
    parser.add_argument("--dry-run", action="store_true", help="report only; write nothing")
    parser.add_argument("--publish", action="store_true", help="publish new and matched pages")
    args = parser.parse_args(argv)
    try:
        report = import_rdf(
            args.file,
            args.uri,
            args.token,
            fmt=args.format,
            uc_namespace=args.uc_namespace,
            domain=args.domain,
            dry_run=args.dry_run,
            publish=args.publish,
        )
    except MissingRdfExtra as error:
        _err(f"error: {error}")
        return 2
    except (
        KnowledgeApiError,
        OSError,
        ValueError,
        SyntaxError,
        httpx.HTTPError,
        xml.sax.SAXParseException,
    ) as error:
        _err(f"error: {error}")
        return 1
    print_report(report, dry_run=args.dry_run)
    return 1 if report.failures else 0


def _out(line: str) -> None:
    sys.stdout.write(line + "\n")


def _err(line: str) -> None:
    sys.stderr.write(line + "\n")
