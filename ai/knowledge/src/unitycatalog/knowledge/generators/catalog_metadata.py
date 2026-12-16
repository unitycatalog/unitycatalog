"""Generates snippets from the metadata a catalog already holds.

The generator reads a catalog's schemas, tables, views and metric views through
the Unity Catalog REST API and writes what it finds to its own admin-created
knowledge source, one minimal snippet per piece of metadata:

* A table or view comment becomes a snippet (``table/<full name>``) whose
  ``display_name`` names the asset and whose body is the comment.
* A column comment becomes a snippet of its own
  (``column/<full name>/<column>``), with the column and its type in the body.
* Each measure of a metric view becomes a snippet
  (``measure/<full name>/<measure>``) whose body carries the measure's
  expression in a fenced ``sql`` code block. The measures come from the
  columns' ``metric_view.*`` metadata, else from the ``measures`` list of the
  YAML ``view_definition``.

Every snippet links its own table as ``SOURCE``, and every table the asset's
SQL depends on as ``RELATED_ASSETS``. Those come from ``view_dependencies``,
plus the metric view's YAML ``source``; a plain view that declares none gets
the tables its ``view_definition`` names after ``FROM`` or ``JOIN``
(three-part, or ``schema.table`` in the catalog) that the server resolves. A
declared dependency that cannot be read is dropped and reported, so one
dropped table cannot fail every snippet of a view. Function dependencies
cannot be linked: snippet links take tables and external URLs only, so each
is reported as skipped. Running it again over unchanged metadata returns
``UNCHANGED`` for every item: the content is a function of the metadata, and
the source update time is the table's own ``updated_at``.
"""

import argparse
import json
import os
import re
import sys
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime

from unitycatalog.knowledge.cli import warn_visible_token
from unitycatalog.knowledge.client import KnowledgeClient, _segment
from unitycatalog.knowledge.connectors.framework import (
    Connector,
    FailedSafeError,
    NotAttemptedError,
    SnippetItem,
    clip_utf16,
    rfc3339_utc,
    sync,
    transient,
)
from unitycatalog.knowledge.errors import KnowledgeApiError

DEFAULT_SOURCE_PREFIX = "Catalog metadata"
OWNER_MARKER = "catalog_metadata catalog="
# The catalogs the generator never reads or writes: their comments feed the eval's baseline arm.
REFUSED_CATALOGS = ("acme",)
_MAX_DEPENDENCIES = 40
_MAX_EXTERNAL_ID = 512  # UTF-16 code units
_VIEW_TYPES = ("VIEW", "METRIC_VIEW")
_TABLE_ASSET = "ASSET_TYPE_UC_TABLE"
_BLOCK_SCALAR = re.compile(r"^[|>][+-]?\d*[+-]?$")
_SQL_TABLE = re.compile(
    r"\b(?:FROM|JOIN)\s+((?:[`\"\[]?[\w$@-]+[`\"\]]?\.){1,2}[`\"\[]?[\w$@-]+[`\"\]]?)", re.I
)
_FULL_NAME = re.compile(r"[\w$@-]+\.[\w$@-]+\.[\w$@-]+")
# One pass over SQL: string literals, backtick and double-quoted identifiers, and comments.
_SQL_TOKEN = re.compile(r"'(?:[^']|'')*'|\"[^\"]*\"|`[^`]*`|/\*.*?\*/|--[^\n]*", re.S)

Resolver = Callable[[str, str], bool]


class RefusedCatalogError(ValueError):
    """The catalog is one the generator never reads or writes."""


class RefusedSourceError(ValueError):
    """The ``--source`` is unknown or is not this catalog's own generator source, so a run
    would replace and drop records that another producer or catalog owns."""


@dataclass
class GenerateReport:
    counts: dict[str, int]  # merge outcome -> items, zero-filled, empty on a dry run
    scopes: dict[str, int]  # snippets emitted per scope: table, column, measure
    skipped: list[tuple[str, str]] = field(default_factory=list)
    failed: list[tuple[str, str]] = field(default_factory=list)  # (external_id, message)
    run: dict | None = None
    source: str | None = None
    items: list[SnippetItem] = field(default_factory=list)  # the snippets, on a dry run


def check_catalog(catalog: str) -> None:
    """Raises ``RefusedCatalogError`` for ``acme``, in any case."""
    if catalog.strip().lower() in REFUSED_CATALOGS:
        raise RefusedCatalogError(
            f"the generator refuses the {catalog} catalog: its comments feed the eval's "
            "baseline arm, so it is never read or written"
        )


def source_display_name(catalog: str) -> str:
    return f"{DEFAULT_SOURCE_PREFIX}: {catalog}"


def source_description(catalog: str) -> str:
    """The description the generator gives its source: the durable record of whose it is."""
    return f"{OWNER_MARKER}{catalog}. Snippets generated from that catalog's metadata."


def source_catalog(record: dict) -> str | None:
    """The catalog a generator source was created for, from its description, else None."""
    match = re.match(rf"{re.escape(OWNER_MARKER)}(\S+?)\.(?:\s|$)", record.get("description") or "")
    return match.group(1) if match else None


def owns_source(record: dict, catalog: str) -> bool:
    """Whether ``record`` is ``catalog``'s own generator source.

    The source's description carries this catalog's marker, which the generator
    writes when it creates the source.
    """
    owner = source_catalog(record)
    return owner is not None and owner.lower() == catalog.lower()


def check_source(client: KnowledgeClient, source: str, catalog: str) -> None:
    """Raises ``RefusedSourceError`` unless ``source`` is ``catalog``'s own generator source."""
    try:
        record = client.get_source(source)
    except KnowledgeApiError as error:
        if error.status != 404:
            raise
        raise RefusedSourceError(f"source {source} does not exist") from error
    if not owns_source(record, catalog):
        owner = source_catalog(record)
        whose = (
            f"the generator source of catalog {owner}"
            if owner
            else f"a source of another producer ({record.get('display_name')!r})"
        )
        raise RefusedSourceError(
            f"source {source} is {whose}, not the generator source of catalog {catalog}: a run "
            "replaces and drops the source's other records"
        )


def read_catalog(client: KnowledgeClient, catalog: str) -> list[dict]:
    """Every table, view and metric view of the catalog, with columns and view definitions.

    ``GET /tables/{name}`` is called only for a table the listing returned without its
    columns, or a view without its definition.
    """
    tables: list[dict] = []
    for schema in client.list_schemas(catalog):
        for table in client.list_tables(catalog, schema["name"]):
            incomplete = "columns" not in table or (
                table.get("table_type") in _VIEW_TYPES and not table.get("view_definition")
            )
            if incomplete:
                table = client.get_table(f"{catalog}.{schema['name']}.{table['name']}")
            tables.append(table)
    tables.sort(key=_full_name)
    return tables


def is_refused_name(full_name: str) -> bool:
    """Whether a three-part name is in a catalog the generator never reads or links."""
    return full_name.split(".")[0].strip().lower() in REFUSED_CATALOGS


def make_resolver(client: KnowledgeClient, catalog: str, tables: list[dict]) -> Resolver:
    """Tells whether a table or function can be read: the catalog's listing, else a GET.

    A name in a refused catalog is never read: it resolves to False without a request.
    Names are looked up as written; they are compared in lower case only to match the
    listing and to share a cache entry.
    """
    known = {_full_name(table).lower() for table in tables}
    cache: dict[tuple[str, str], bool] = {}

    def resolve(asset_type: str, name: str) -> bool:
        key = (asset_type, name.lower())
        if is_refused_name(name):
            return False
        if key not in cache:
            if asset_type == _TABLE_ASSET and (
                key[1] in known or key[1].startswith(catalog.lower() + ".")
            ):
                cache[key] = key[1] in known
            else:
                try:
                    if asset_type == _TABLE_ASSET:
                        client.get_table(name)
                    else:
                        client.request("GET", f"/functions/{_segment(name)}")
                    cache[key] = True
                except KnowledgeApiError as error:
                    if error.status not in (403, 404):
                        raise
                    cache[key] = False
        return cache[key]

    return resolve


def to_snippet_items(
    table: dict, resolve: Resolver | None = None
) -> tuple[list[SnippetItem], list[tuple[str, str]]]:
    """Maps a table to its snippet items.

    ``resolve(asset_type, full_name)`` says whether a related asset can be read; declared
    dependencies that cannot are dropped and reported, and without a resolver the tables
    named in a plain view's SQL are not looked for. Returns the items and the reasons
    for anything skipped.
    """
    full = _full_name(table)
    millis = table.get("updated_at") or table.get("created_at")
    updated = None if millis is None else rfc3339_utc(datetime.fromtimestamp(millis / 1000, UTC))
    related, skipped = _related_links(table, resolve)
    label = _label(table)
    items: list[SnippetItem] = []
    source_link = {"category": "SOURCE", "asset_type": _TABLE_ASSET, "asset_id": full}

    def add(item: SnippetItem) -> None:
        if len(item.external_id.encode("utf-16-le")) // 2 > _MAX_EXTERNAL_ID:
            skipped.append((item.external_id[:80] + "...", "external_id over 512 UTF-16 units"))
        else:
            items.append(item)

    comment = _text(table.get("comment"))
    if comment:
        add(
            SnippetItem(
                external_id=f"table/{full}",
                display_name=clip_utf16(f"{table['name']} {label}"),
                body=comment,
                asset_links=[source_link, *related],
                source_update_time=updated,
            )
        )
    for column in table.get("columns") or []:
        text = _text(column.get("comment"))
        if not text:
            continue
        type_text = column.get("type_text")
        kind = f", type {type_text}." if type_text else "."
        add(
            SnippetItem(
                external_id=f"column/{full}/{column['name']}",
                display_name=clip_utf16(f"{table['name']}.{column['name']}"),
                body=f"{text}\n\nColumn `{column['name']}` of `{full}`{kind}",
                asset_links=[source_link, *related],
                source_update_time=updated,
            )
        )
    if table.get("table_type") == "METRIC_VIEW":
        measures, measure_skips = _measures(table)
        skipped += [(f"measure/{full}/{name}", reason) for name, reason in measure_skips]
        if not measures and not measure_skips:
            skipped.append((full, "metric view with no measures found in its definition"))
        for name, expr, measure_comment in measures:
            parts = [
                measure_comment,
                f"Measure `{name}` of metric view `{full}`.",
                f"```sql\n{expr}\n```",
            ]
            add(
                SnippetItem(
                    external_id=f"measure/{full}/{name}",
                    display_name=clip_utf16(f"{name} ({table['name']})"),
                    body="\n\n".join(part for part in parts if part),
                    asset_links=[source_link, *related],
                    source_update_time=updated,
                )
            )
    return items, skipped


class _FixedItems(Connector):
    """A ready list of items, so the generator can publish through ``sync``."""

    name = "catalog_metadata"
    description = "Snippets generated from a catalog's comments and metric views."

    def __init__(self, items_list: list[SnippetItem]) -> None:
        self.items_list = items_list

    def items(self) -> list[SnippetItem]:
        return self.items_list


def generate_snippets(
    catalog: str,
    uri: str = "http://localhost:8080",
    token: str | None = None,
    *,
    source: str | None = None,
    force: bool = False,
    dry_run: bool = False,
    client: KnowledgeClient | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> GenerateReport:
    """Publishes the catalog's generated snippets as one run of the generator's own source.

    The source is ``source`` (``sources/{id}`` or ``{id}``) when given, and it must be this
    catalog's own generator source (see ``owns_source``): an unknown id, another catalog's
    generator source or another producer's source is refused with ``RefusedSourceError``
    before the catalog is read or a run starts (a run replaces and drops the source's
    other records). Otherwise the source is this catalog's own one: found by its marker,
    and created with the marker on first use. A dry run refuses what a real
    run refuses (the catalog and ``source``; the check is a read-only GET), then reads the
    catalog and writes nothing: it creates no source and starts no run. The catalog
    ``acme`` is refused with ``RefusedCatalogError``. A fail-safe refusal is raised as
    ``FailedSafeError`` and any other error as ``KnowledgeApiError``.
    """
    check_catalog(catalog)
    # One retry layer per call: each read goes through the framework's
    # transient retry, and the run's merges through sync's.
    client = client or KnowledgeClient(uri, token, max_retries=1)

    def retried(what):
        return transient(what, sleep=sleep)

    if source:
        retried(lambda: check_source(client, source, catalog))
    tables = retried(lambda: read_catalog(client, catalog))
    inner_resolve = make_resolver(client, catalog, tables)

    def resolve(asset_type: str, name: str) -> bool:
        return retried(lambda: inner_resolve(asset_type, name))

    items: list[SnippetItem] = []
    skipped: list[tuple[str, str]] = []
    for table in tables:
        table_items, table_skipped = to_snippet_items(table, resolve)
        items += table_items
        skipped += table_skipped
    scopes = {"table": 0, "column": 0, "measure": 0}
    for item in items:
        scopes[item.external_id.split("/", 1)[0]] += 1
    if dry_run:
        return GenerateReport(counts={}, scopes=scopes, skipped=sorted(skipped), items=items)
    # One idempotency key for the whole create, shared by every retry.
    creation_id = str(uuid.uuid4())
    name = source or retried(lambda: ensure_source(client, catalog, request_id=creation_id))
    summary = sync(client, name, _FixedItems(items), force=force)
    return GenerateReport(
        counts=summary.counts,
        scopes=scopes,
        skipped=sorted(skipped),
        failed=summary.failures,
        run=summary.run,
        source=name,
    )


def ensure_source(client: KnowledgeClient, catalog: str, *, request_id: str | None = None) -> str:
    """The name of ``catalog``'s own generator source, created with its marker when absent.

    Pass a ``request_id`` minted outside any retry loop: a create whose reply
    is lost then returns the same source on the retry, not a second one."""
    for source in client.list_sources():
        if owns_source(source, catalog):
            return source["name"]
    return client.create_source(
        source_display_name(catalog),
        description=source_description(catalog),
        request_id=request_id or str(uuid.uuid4()),
    )["name"]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="uc-knowledge-generate",
        description="Generate knowledge snippets from a catalog's comments and metric views.",
    )
    parser.add_argument("--catalog", required=True, help="the catalog to read (never acme)")
    parser.add_argument(
        "--source",
        help="the catalog's own generator source, sources/{id} or {id} (any other source is "
        "refused, exit 2); by default the catalog's own source is found, or created when absent",
    )
    parser.add_argument("--uri", default="http://localhost:8080", help="the server URI")
    parser.add_argument(
        "--token",
        default=os.environ.get("UC_TOKEN"),
        help="the auth token; prefer $UC_TOKEN, which is the default",
    )
    parser.add_argument("--force", action="store_true", help="skip the fail-safe check")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="refuse what a real run refuses, read the catalog, write nothing",
    )
    args = parser.parse_args(argv)
    warn_visible_token(args.token, os.environ.get("UC_TOKEN"))
    try:
        check_catalog(args.catalog)
    except RefusedCatalogError as error:
        _err(f"error: {error}")
        return 2
    try:
        report = generate_snippets(
            args.catalog,
            args.uri,
            args.token,
            source=args.source,
            force=args.force,
            dry_run=args.dry_run,
        )
    except RefusedSourceError as error:
        _err(f"error: {error}")
        return 2
    except FailedSafeError as error:
        _out(f"FAILED_SAFE: {error.message}")
        return 2
    except (KnowledgeApiError, NotAttemptedError, OSError, ValueError) as error:
        _err(f"error: {error}")
        return 1
    for outcome, count in report.counts.items():
        if count:
            _out(f"{outcome} {count}")
    if args.dry_run:
        for item in report.items:
            _out(f"{item.external_id}\t{item.display_name}")
    _out("snippets " + " ".join(f"{scope}={count}" for scope, count in report.scopes.items()))
    for asset, reason in report.skipped:
        _err(f"skipped {asset}: {reason}")
    for external_id, message in report.failed:
        _err(f"failed {external_id}: {message}")
    dropped = (report.run or {}).get("dropped_count", 0)
    if dropped:
        _out(f"dropped {dropped}")
    return 1 if report.failed else 0


def _full_name(table: dict) -> str:
    return f"{table['catalog_name']}.{table['schema_name']}.{table['name']}"


def _label(table: dict) -> str:
    table_type = table.get("table_type") or "TABLE"
    if table_type in ("MANAGED", "EXTERNAL"):
        return "table"
    return table_type.lower().replace("_", " ")


def _text(value: object) -> str:
    return value.strip() if isinstance(value, str) else ""


def _related_links(
    table: dict, resolve: Resolver | None
) -> tuple[list[dict], list[tuple[str, str]]]:
    """RELATED_ASSETS links for the tables the asset's SQL depends on.

    Declared dependencies and a metric view's YAML ``source`` that ``resolve``
    cannot read are dropped and reported. A plain view that declares none gets
    the resolvable tables its SQL names. Function dependencies cannot be
    linked, since snippet links take tables and external URLs only; each is
    reported as skipped. Names are compared in lower case, as Unity Catalog
    stores them.
    """
    full = _full_name(table)
    declared: dict[tuple[str, str], str] = {}  # (type, lower-case name) -> name as written
    skipped: list[tuple[str, str]] = []
    for dependency in (table.get("view_dependencies") or {}).get("dependencies") or []:
        if dependency.get("table"):
            name = dependency["table"]["table_full_name"]
            declared[(_TABLE_ASSET, name.lower())] = name
        elif dependency.get("function"):
            name = dependency["function"]["function_full_name"]
            skipped.append(
                (full, f"related function {name} cannot be linked: snippet links take tables only")
            )
    definition = table.get("view_definition") or ""
    if table.get("table_type") == "METRIC_VIEW":
        source = _yaml_scalar(definition, "source")
        if source and _FULL_NAME.fullmatch(source):
            declared.setdefault((_TABLE_ASSET, source.lower()), source)
    candidates = dict(declared)
    candidates.pop((_TABLE_ASSET, full.lower()), None)
    if not declared and table.get("table_type") == "VIEW" and resolve is not None:
        for name in _sql_tables(definition, table["catalog_name"]):
            if name.lower() != full.lower():
                candidates[(_TABLE_ASSET, name.lower())] = name
    wanted: dict[tuple[str, str], None] = {}
    for key, name in candidates.items():
        if is_refused_name(name):
            skipped.append((full, f"related {key[1]} is in a refused catalog: link dropped"))
        elif resolve is not None and not resolve(key[0], name):
            if key in declared:
                skipped.append((full, f"related {key[1]} cannot be read: link dropped"))
        else:
            wanted[key] = None
    ordered = sorted(wanted)
    if len(ordered) > _MAX_DEPENDENCIES:
        skipped.append(
            (full, f"{len(ordered)} related assets: only the first {_MAX_DEPENDENCIES} are linked")
        )
    links = [
        {"category": "RELATED_ASSETS", "asset_type": _TABLE_ASSET, "asset_id": asset_id}
        for asset_type, asset_id in ordered[:_MAX_DEPENDENCIES]
    ]
    return links, skipped


def _sql_tables(sql: str, catalog: str) -> list[str]:
    """Full names of the tables a view's SQL names after FROM or JOIN, as three-part names
    or ``schema.table`` in ``catalog``, in the case written.

    String literals and comments are blanked first, in one pass, so a quoted ``--`` or a
    name inside a literal or comment is not read.
    """

    def blank(match: re.Match) -> str:
        token = match.group(0)
        return token if token[0] in '`"' else " "

    names: dict[str, str] = {}
    for match in _SQL_TABLE.finditer(_SQL_TOKEN.sub(blank, sql)):
        parts = re.sub(r"[`\"\[\]]", "", match.group(1)).split(".")
        name = ".".join(parts if len(parts) == 3 else [catalog, *parts])
        names.setdefault(name.lower(), name)
    return [names[key] for key in sorted(names)]


def _measures(table: dict) -> tuple[list[tuple[str, str, str]], list[tuple[str, str]]]:
    """The metric view's measures as (name, expression, comment) sorted by name, and the
    (name, reason) of each measure that was left out.

    The column metadata wins; the YAML definition supplies the measures it lacks.
    """
    found: dict[str, tuple[str, str]] = {}
    for column in table.get("columns") or []:
        try:
            metadata = json.loads(column.get("type_json") or "{}").get("metadata") or {}
        except (ValueError, AttributeError):
            continue
        if metadata.get("metric_view.type") == "measure" and metadata.get("metric_view.expr"):
            found[column["name"]] = (metadata["metric_view.expr"], _text(column.get("comment")))
    yaml_measures, skips = _yaml_measures(table.get("view_definition") or "")
    for name, expr, comment in yaml_measures:
        found.setdefault(name, (expr, comment))
    skips = [(name, reason) for name, reason in skips if name not in found]
    return [(n, e, c) for n, (e, c) in sorted(found.items())], skips


def _yaml_value(raw: str) -> str | None:
    """A YAML scalar from the rest of its line: quotes removed, an unquoted `` #`` comment cut.

    Returns None for a block scalar (``|``, ``>``) or an unterminated quote, which this
    reader cannot read.
    """
    raw = raw.strip()
    if raw[:1] in ("'", '"'):
        quote, chars, i = raw[0], [], 1
        while i < len(raw):
            char = raw[i]
            if quote == '"' and char == "\\" and raw[i + 1 : i + 2] in ('"', "\\"):
                chars.append(raw[i + 1])
                i += 2
            elif quote == "'" and raw[i : i + 2] == "''":
                chars.append("'")
                i += 2
            elif char == quote:
                return "".join(chars)
            else:
                chars.append(char)
                i += 1
        return None
    value = "" if raw.startswith("#") else re.split(r"\s#", raw, maxsplit=1)[0].strip()
    return None if _BLOCK_SCALAR.match(value) else value


def _yaml_scalar(text: str, key: str) -> str | None:
    match = re.search(rf"^{re.escape(key)}:[ \t]*(.*?)[ \t]*$", text, re.MULTILINE)
    return (_yaml_value(match.group(1)) or None) if match else None


def _yaml_measures(text: str) -> tuple[list[tuple[str, str, str]], list[tuple[str, str]]]:
    """Reads ``name``, ``expr`` and ``comment`` of the top-level ``measures`` list.

    A small reader for the shape metric view definitions use. It takes a field only at the
    key indentation of its list item, so a nested map's ``name`` or a nested list is not
    mistaken for one; it skips blank and comment lines, and strips `` #`` comments from
    unquoted values. A measure whose expression is a block scalar (``|``, ``>``) or is
    missing is returned in the second list with its reason, not as a measure.
    """
    entries: list[dict[str, str | None]] = []
    inside, dash_indent, key_indent = False, None, 0
    for line in text.splitlines():
        if not inside:
            inside = bool(re.match(r"^measures:\s*(#.*)?$", line))
            continue
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        indent = len(line) - len(line.lstrip())
        if indent == 0 and not line.startswith("-"):
            break
        item = re.match(r"^(\s*)-\s+(\w+):\s*(.*)$", line)
        if item and dash_indent in (None, len(item.group(1))):
            dash_indent, key_indent = len(item.group(1)), item.start(2)
            entries.append({item.group(2): _yaml_value(item.group(3))})
            continue
        field_match = re.match(r"^(\s*)(\w+):\s*(.*)$", line)
        if field_match and entries and len(field_match.group(1)) == key_indent:
            entries[-1].setdefault(field_match.group(2), _yaml_value(field_match.group(3)))
    measures: list[tuple[str, str, str]] = []
    skipped: list[tuple[str, str]] = []
    for entry in entries:
        name = entry.get("name")
        if not name:
            continue
        if not entry.get("expr"):
            reason = (
                "expression is a YAML block scalar or not readable"
                if "expr" in entry
                else "no expr in its definition"
            )
            skipped.append((name, reason))
        else:
            measures.append((name, entry["expr"], entry.get("comment") or ""))
    return measures, skipped


def _out(line: str) -> None:
    sys.stdout.write(line + "\n")


def _err(line: str) -> None:
    sys.stderr.write(line + "\n")


if __name__ == "__main__":
    sys.exit(main())
