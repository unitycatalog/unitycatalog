"""Derive typed ontology pages from catalog tables and column naming conventions.

The generated Turtle is imported through the Pages API. Join-hint snippets are not
read. The evaluation catalog is refused.
"""

import argparse
import os
import sys
import tempfile
from dataclasses import dataclass, field
from pathlib import Path

from unitycatalog.knowledge.cli import warn_visible_token
from unitycatalog.knowledge.client import KnowledgeClient, escape_filter_value
from unitycatalog.knowledge.connectors import rdf
from unitycatalog.knowledge.errors import KnowledgeApiError
from unitycatalog.knowledge.generators.catalog_metadata import (
    RefusedCatalogError,
    check_catalog,
)

ONTOLOGY_BASE = "https://ontology.derived.example/"
CATALOG_BASE = "https://catalog.derived.example/uc/tables/"

_IRREGULAR = {
    "people": "person",
    "children": "child",
    "men": "man",
    "women": "woman",
    "feet": "foot",
    "teeth": "tooth",
    "mice": "mouse",
    "geese": "goose",
    "data": "datum",
    "criteria": "criterion",
    "analyses": "analysis",
    "indices": "index",
    "matrices": "matrix",
    "vertices": "vertex",
    "series": "series",
    "species": "species",
    "news": "news",
    "status": "status",
    "address": "address",
    "business": "business",
    "class": "class",
    "process": "process",
    "access": "access",
    "campus": "campus",
}
_ES_ENDINGS = ("ses", "xes", "zes", "ches", "shes", "sses")
_XSD = "http://www.w3.org/2001/XMLSchema#"
_TYPES = {
    "BOOLEAN": "boolean",
    "BYTE": "integer",
    "SHORT": "integer",
    "INT": "integer",
    "LONG": "integer",
    "FLOAT": "float",
    "DOUBLE": "double",
    "DECIMAL": "decimal",
    "DATE": "date",
    "TIMESTAMP": "dateTime",
    "TIMESTAMP_NTZ": "dateTime",
    "STRING": "string",
    "CHAR": "string",
}
_TEXT_TYPES = {
    "boolean": "boolean",
    "tinyint": "integer",
    "smallint": "integer",
    "int": "integer",
    "integer": "integer",
    "bigint": "integer",
    "long": "integer",
    "float": "float",
    "double": "double",
    "date": "date",
    "timestamp": "dateTime",
    "timestamp_ntz": "dateTime",
    "string": "string",
}
_CARDINALITY_TYPES = {
    "MANY_TO_ONE": ("FunctionalProperty",),
    "ONE_TO_MANY": ("InverseFunctionalProperty",),
    "ONE_TO_ONE": ("FunctionalProperty", "InverseFunctionalProperty"),
    "MANY_TO_MANY": (),
}


def singularize(word: str) -> str:
    """A small rule-based singular of a table-name word: irregulars first, then suffix rules."""
    lower = word.lower()
    if lower in _IRREGULAR:
        return _IRREGULAR[lower]
    if lower.endswith("ies") and len(lower) > 4:
        return lower[:-3] + "y"
    if lower.endswith("ves") and len(lower) > 4:
        return lower[:-3] + "f"
    if lower.endswith(_ES_ENDINGS):
        return lower[:-2]
    if lower.endswith("ss") or lower.endswith("us") or lower.endswith("is"):
        return lower
    if lower.endswith("s") and len(lower) > 2:
        return lower[:-1]
    return lower


def singular_name(table_name: str) -> str:
    """``order_items`` -> ``order_item``: only the last word is singularized."""
    *head, last = table_name.lower().split("_")
    return "_".join([*head, singularize(last)])


def class_label(table_name: str) -> str:
    """``order_items`` -> ``Order Item``."""
    return humanize(singular_name(table_name))


def humanize(name: str) -> str:
    return " ".join(part.capitalize() for part in name.split("_") if part)


def xsd_for(column: dict) -> str | None:
    """The xsd local name for a UC column, or None for a type with no typed-page datatype."""
    type_name = str(column.get("type_name") or "").upper()
    if type_name in _TYPES:
        return _TYPES[type_name]
    text = str(column.get("type_text") or "").lower().strip()
    if text.startswith("decimal"):
        return "decimal"
    return _TEXT_TYPES.get(text)


def is_primary_key(table_name: str, column_name: str) -> bool:
    return column_name.lower() in ("id", f"{singular_name(table_name)}_id")


def foreign_key_target(table_name: str, column_name: str, tables: dict[str, str]) -> str | None:
    """The in-scope table a column references, or None.

    ``tables`` maps a lower-case table name to its full name. ``customer_id`` matches
    ``customers`` or ``customer``; the table's own key never matches itself.
    """
    lower = column_name.lower()
    if not lower.endswith("_id") or len(lower) <= 3 or is_primary_key(table_name, column_name):
        return None
    entity = lower[:-3]
    for name, full in sorted(tables.items()):
        if (
            name == entity
            or singular_name(name) == entity
            or singular_name(name) == singularize(entity)
        ):
            return full
    return None


@dataclass
class Table:
    full_name: str
    schema: str
    name: str
    comment: str
    columns: list[dict]
    display: str | None = None  # set when the plain label collides with another class's

    @property
    def label(self) -> str:
        return self.display or class_label(self.name)

    @property
    def iri(self) -> str:
        return f"{ONTOLOGY_BASE}{self.catalog}/{self.schema}/{self.name}"

    @property
    def catalog(self) -> str:
        return self.full_name.split(".")[0]


@dataclass
class Relationship:
    iri: str
    label: str
    description: str
    origin: Table
    destination: Table
    cardinality: str


@dataclass
class Derived:
    tables: list[Table] = field(default_factory=list)
    properties: list[tuple[Table, dict, str]] = field(default_factory=list)  # table, column, xsd
    relationships: list[Relationship] = field(default_factory=list)
    skipped: list[str] = field(default_factory=list)
    property_labels: dict[tuple[str, str], str] = field(default_factory=dict)

    def label_of(self, table: "Table", column: dict) -> str:
        return self.property_labels[(table.full_name, column["name"])]

    def all_labels(self) -> list[str]:
        """Every page name the derivation produces: classes, properties, relationships."""
        return [
            *(t.label for t in self.tables),
            *self.property_labels.values(),
            *(r.label for r in self.relationships),
        ]


def read_tables(
    client: KnowledgeClient, catalog: str, schemas: list[str] | None = None
) -> list[Table]:
    """The tables of the catalog (of the named schemas), with their columns."""
    wanted = {s.lower() for s in schemas or []}
    found = []
    for schema in client.list_schemas(catalog):
        if wanted and schema["name"].lower() not in wanted:
            continue
        for listed in client.list_tables(catalog, schema["name"]):
            info = listed
            if "columns" not in info:
                info = client.get_table(f"{catalog}.{schema['name']}.{listed['name']}")
            found.append(
                Table(
                    full_name=f"{catalog}.{schema['name']}.{info['name']}",
                    schema=schema["name"],
                    name=info["name"],
                    comment=(info.get("comment") or "").strip(),
                    columns=sorted(info.get("columns") or [], key=lambda c: c.get("position", 0)),
                )
            )
    return sorted(found, key=lambda t: t.full_name)


def derive(tables: list[Table]) -> Derived:
    """Map tables and foreign-key-like columns to typed pages."""
    derived = Derived(tables=list(tables))
    _unique_class_labels(derived.tables)
    by_name = {t.name.lower(): t.full_name for t in tables}
    by_full = {t.full_name.lower(): t for t in tables}
    used: dict[tuple[str, str], int] = {}

    def relationship(origin, destination, column, cardinality):
        label = f"{origin.label} to {destination.label}"
        key = (origin.full_name, label)
        if key in used:
            label = f"{label} via {column}"
        used[key] = used.get(key, 0) + 1
        suffix = column
        what = f"through {origin.full_name}.{column}"
        derived.relationships.append(
            Relationship(
                iri=f"{origin.iri}/ref/{suffix}",
                label=label,
                description=f"{origin.label} references {destination.label} {what}.",
                origin=origin,
                destination=destination,
                cardinality=cardinality,
            )
        )

    for table in tables:
        for column in table.columns:
            name = column["name"]
            if is_primary_key(table.name, name):
                continue
            target = foreign_key_target(table.name, name, by_name)
            if target is not None and target != table.full_name:
                relationship(table, by_full[target.lower()], name, "MANY_TO_ONE")
                continue
            datatype = xsd_for(column)
            if datatype is None:
                derived.skipped.append(
                    f"{table.full_name}.{name}: type {column.get('type_text')} has no datatype"
                )
            else:
                derived.properties.append((table, column, datatype))
    _unique_property_labels(derived)
    return derived


def _unique_class_labels(tables: list[Table]) -> None:
    """Two tables that singularize to one label (``a.orders``, ``b.orders``) get their schema."""
    counts: dict[str, int] = {}
    for table in tables:
        counts[table.label.casefold()] = counts.get(table.label.casefold(), 0) + 1
    for table in tables:
        if counts[table.label.casefold()] > 1:
            table.display = f"{table.label} ({table.schema})"


def _unique_property_labels(derived: Derived) -> None:
    """Names every property page. A published page name is unique per domain, so a property
    whose label equals any other derived label gets its class label as a prefix
    (``Order Channel``, ``Promotion Channel``); labels that don't collide are unchanged."""
    plain = {(t.full_name, c["name"]): humanize(c["name"]) for t, c, _ in derived.properties}
    taken = [t.label for t in derived.tables] + [r.label for r in derived.relationships]
    counts: dict[str, int] = {}
    for label in [*plain.values(), *taken]:
        counts[label.casefold()] = counts.get(label.casefold(), 0) + 1
    for table, column, _ in derived.properties:
        key = (table.full_name, column["name"])
        label = plain[key]
        if counts[label.casefold()] > 1:
            label = f"{table.label} {label}"
        derived.property_labels[key] = label
    # A prefixed label can still collide (two schemas, or a class named like a property).
    seen: dict[str, int] = {}
    for label in [*taken, *derived.property_labels.values()]:
        seen[label.casefold()] = seen.get(label.casefold(), 0) + 1
    for table, column, _ in derived.properties:
        key = (table.full_name, column["name"])
        if seen[derived.property_labels[key].casefold()] > 1:
            derived.property_labels[key] += f" ({table.schema}.{table.name})"


def _lit(value: str) -> str:
    escaped = value.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")
    return f'"{escaped}"'


def to_turtle(derived: Derived) -> str:
    """The derived ontology as Turtle, in a fixed order, so the same catalog gives the same file."""
    lines = [
        "# Derived by uc-knowledge-derive-ontology from Unity Catalog metadata.",
        "@prefix owl:  <http://www.w3.org/2002/07/owl#> .",
        "@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .",
        "@prefix skos: <http://www.w3.org/2004/02/skos/core#> .",
        "@prefix xsd:  <http://www.w3.org/2001/XMLSchema#> .",
        "@prefix uc:   <https://unitycatalog.io/ns/knowledge#> .",
        "",
    ]
    for table in derived.tables:
        node = f"<{CATALOG_BASE}{table.full_name}>"
        description = table.comment or f"Records in {table.full_name}."
        lines += [
            f"{node} a uc:Table ;",
            f"  uc:fullName {_lit(table.full_name)} .",
            "",
            f"<{table.iri}> a owl:Class ;",
            f"  rdfs:label {_lit(table.label)} ;",
            f"  skos:definition {_lit(description)} ;",
            f"  uc:mapsTo {node} .",
            "",
        ]
    for table, column, datatype in derived.properties:
        node = f"<{CATALOG_BASE}{table.full_name}>"
        text = (column.get("comment") or "").strip() or (
            f"The {column['name']} column of {table.full_name}."
        )
        lines += [
            f"<{table.iri}/{column['name']}> a owl:DatatypeProperty ;",
            f"  rdfs:label {_lit(derived.label_of(table, column))} ;",
            f"  skos:definition {_lit(text)} ;",
            f"  rdfs:domain <{table.iri}> ;",
            f"  rdfs:range xsd:{datatype} ;",
            f"  uc:mapsTo {node} ;",
            f"  uc:mapsToColumn {_lit(column['name'])} .",
            "",
        ]
    for rel in derived.relationships:
        kinds = ["owl:ObjectProperty"] + [
            f"owl:{kind}" for kind in _CARDINALITY_TYPES[rel.cardinality]
        ]
        lines += [
            f"<{rel.iri}> a {', '.join(kinds)} ;",
            f"  rdfs:label {_lit(rel.label)} ;",
            f"  skos:definition {_lit(rel.description)} ;",
            f"  rdfs:domain <{rel.origin.iri}> ;",
            f"  rdfs:range <{rel.destination.iri}> .",
            "",
        ]
    return "\n".join(lines)


def scope_name(catalog: str, schemas: list[str] | None) -> str:
    return catalog + ("." + ",".join(sorted(schemas)) if schemas else "")


def name_collisions(
    client: KnowledgeClient, domain: str, report: rdf.ImportReport, *, publish: bool
) -> list[rdf.Problem]:
    """Report existing names that cannot be matched in the shared class/default scope."""
    domain = domain.removeprefix("domains/")
    planned = {
        (page.content["display_name"], page.content.get("page_type") or "DEFAULT")
        for page in report.pages
        if page.external_id not in report._matched_page_iris
    }
    problems = []
    reported_names = set()
    for page in client.list_pages(filter=f'domain = "domains/{escape_filter_value(domain)}"'):
        name = page.get("display_name") or ""
        page_type = page.get("page_type") or "DEFAULT"
        opposite = {"DEFAULT": "CLASS", "CLASS": "DEFAULT"}.get(page_type)
        if opposite and (name, opposite) in planned:
            problems.append(
                rdf.Problem(
                    "name_collision",
                    f"derived page {name!r} conflicts with existing {page.get('name')} in domains/{domain}",
                )
            )
            reported_names.add(name)
    if publish:
        for page in report.pages:
            name = page.content["display_name"]
            prefix = f"page <{page.external_id}>: published display name "
            if name not in reported_names and any(
                item.startswith(prefix) and item.endswith(" is already in use")
                for item in report.dropped
            ):
                problems.append(
                    rdf.Problem(
                        "name_collision",
                        f"derived page {name!r} cannot be published because its name is in use",
                    )
                )
                reported_names.add(name)
    return sorted(problems, key=lambda p: p.detail)


@dataclass
class DeriveResult:
    derived: Derived
    report: rdf.ImportReport
    summary: str


def summary_line(scope: str, derived: Derived, report: rdf.ImportReport) -> str:
    lines = rdf.grounding_lines(report)
    groundings = int(lines[0].split()[1]) if lines else 0
    return (
        f"derived from {scope}: classes {len(derived.tables)}, "
        f"properties {len(derived.properties)}, relationships {len(derived.relationships)} "
        f"(from column naming), groundings {groundings}"
    )


def derive_ontology(
    catalog: str,
    uri: str = "http://localhost:8080",
    token: str | None = None,
    *,
    schemas: list[str] | None = None,
    domain: str | None = None,
    dry_run: bool = False,
    publish: bool = False,
    emit_ttl: Path | None = None,
    client: KnowledgeClient | None = None,
) -> DeriveResult:
    """Derive pages and import them; a dry run performs only reads."""
    check_catalog(catalog)
    if not domain:
        raise ValueError("a domain is required for derived pages")
    client = client or KnowledgeClient(uri, token)
    scope = scope_name(catalog, schemas)
    derived = derive(read_tables(client, catalog, schemas))
    turtle = to_turtle(derived)
    with tempfile.TemporaryDirectory() as tmp:
        path = emit_ttl or Path(tmp) / "derived.ttl"
        path.write_text(turtle, encoding="utf-8")
        report = rdf.import_rdf(
            path, uri, token, domain=domain, dry_run=dry_run, publish=publish, client=client
        )
    report.problems.extend(name_collisions(client, domain, report, publish=publish))
    return DeriveResult(derived, report, summary_line(scope, derived, report))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="uc-knowledge-derive-ontology",
        description="Derive an ontology from a catalog's tables and import it as typed pages.",
    )
    parser.add_argument("--catalog", required=True, help="the catalog to read (never acme)")
    parser.add_argument("--schema", action="append", help="limit to a schema (repeatable)")
    parser.add_argument("--domain", required=True, help="the domain the pages go to")
    parser.add_argument("--uri", default="http://localhost:8080", help="the server URI")
    parser.add_argument(
        "--token",
        default=os.environ.get("UC_TOKEN"),
        help="the auth token; prefer $UC_TOKEN, which is the default",
    )
    parser.add_argument("--dry-run", action="store_true", help="plan the import; write nothing")
    parser.add_argument("--publish", action="store_true", help="publish the pages after the run")
    parser.add_argument("--emit-ttl", type=Path, help="write the derived Turtle to this path")
    args = parser.parse_args(argv)
    warn_visible_token(args.token, os.environ.get("UC_TOKEN"))
    try:
        check_catalog(args.catalog)
    except RefusedCatalogError as error:
        _err(f"error: {error}")
        return 2
    try:
        result = derive_ontology(
            args.catalog,
            args.uri,
            args.token,
            schemas=args.schema,
            domain=args.domain,
            dry_run=args.dry_run,
            publish=args.publish,
            emit_ttl=args.emit_ttl,
        )
    except rdf.MissingRdfExtra as error:
        _err(f"error: {error}")
        return 2
    except (KnowledgeApiError, OSError, ValueError) as error:
        _err(f"error: {error}")
        return 1
    _out(result.summary)
    for line in result.derived.skipped:
        _err(f"skipped {line}")
    rdf.print_report(result.report, dry_run=args.dry_run)
    return 1 if result.report.failures else 0


def _out(line: str) -> None:
    sys.stdout.write(line + "\n")


def _err(line: str) -> None:
    sys.stderr.write(line + "\n")


if __name__ == "__main__":
    sys.exit(main())
