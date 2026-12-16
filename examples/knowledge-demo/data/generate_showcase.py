"""Generate the showcase dataset: the ``acme_enterprise`` catalog, its wiki and its curated pages.

The showcase is a larger, separate catalog for browsing the domain graph. Its
static content (tables, pools, domains, snippets, join hints, metric SQL and
pages) is in ``showcase_spec.toml`` beside this module. Its tables are small
seeded Parquet files written with DuckDB; its wiki is a folder of Markdown pages
in the Acme wiki's front-matter format; its curated pages are a JSON manifest,
created through the page API by the loader. Everything is a pure function of the
seed and the spec, so two runs write identical bytes.

``domain_graph_counts`` mirrors ``buildDomainGraph`` in
``ui-new/web/src/lib/domainGraph.ts`` for REST-shaped inputs, so the counts can
be checked offline and printed after a live load.
"""

from __future__ import annotations

import json
import random
import re
import tomllib
from datetime import date, datetime, timedelta
from pathlib import Path

import duckdb

SEED = 2026
CATALOG = "acme_enterprise"
UPDATED = "2026-11-30T00:00:00Z"
DOMAIN_OF_PAGES = "operations"

SPEC = tomllib.loads((Path(__file__).with_name("showcase_spec.toml")).read_text(encoding="utf-8"))
SHORT: dict[str, str] = SPEC["shorts"]
DOMAINS: dict[str, list[str]] = SPEC["domains"]
POOLS: dict[str, list[str]] = SPEC["pools"]
SQL_METRICS: dict[str, str] = SPEC["sql_metrics"]
# Column: (name, type, comment, generator). A generator is a tuple such as ("fk", "sales.orders").
TABLE_SPECS = [
    (t["name"], t["comment"], t["rows"], [(c[0], c[1], c[2], tuple(c[3])) for c in t["columns"]])
    for t in SPEC["tables"]
]
SNIPPETS = SPEC["snippets"]
JOINS = [
    (d["left"], d["right"], d["keys"][0], d["keys"][1], d["cardinality"], d["label"], d["note"])
    for d in SPEC["joins"]
]
STANDALONE_PAGES = SPEC["standalone_pages"]
CURATED_PAGES: list[dict] = SPEC["curated_pages"]

ROW_COUNTS = {name: rows for name, _, rows, _ in TABLE_SPECS}
SPEC_OF = {name: (comment, columns) for name, comment, _, columns in TABLE_SPECS}
SQL_TYPES = {
    "LONG": "BIGINT",
    "INT": "INTEGER",
    "STRING": "VARCHAR",
    "BOOLEAN": "BOOLEAN",
    "TIMESTAMP": "TIMESTAMP",
    "DATE": "DATE",
}
UC_TYPES = {  # type_text and JSON type for each column type
    "LONG": ("bigint", "long"),
    "INT": ("int", "integer"),
    "STRING": ("string", "string"),
    "BOOLEAN": ("boolean", "boolean"),
    "TIMESTAMP": ("timestamp", "timestamp"),
    "DATE": ("date", "date"),
}


def full_name(short: str) -> str:
    return f"{CATALOG}.{SHORT[short]}"


def _slug(text: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", text.lower()).strip("-")


def _value(gen: tuple, rng: random.Random, index: int, prefix: str):
    kind = gen[0]
    if kind == "pk":
        return index + 1
    if kind == "fk":
        return rng.randint(1, ROW_COUNTS[gen[1]])
    if kind == "pool":
        return rng.choice(POOLS[gen[1]])
    if kind in ("int", "cents"):
        return rng.randint(gen[1], gen[2])
    if kind == "bool":
        return rng.random() < 0.15
    if kind == "ts":
        return datetime(2026, 1, 1) + timedelta(minutes=rng.randint(0, 60 * 24 * 330))
    if kind == "date":
        return date(2026, 1, 1) + timedelta(days=rng.randint(0, 330))
    if kind == "email":
        return f"buyer{index + 1}@customers.example.com"
    if kind == "sku":
        return f"SKU-{index + 1:05d}"
    if kind == "code":
        return f"{prefix}{index + 1:03d}"
    raise ValueError(f"unknown generator {gen!r}")


def _rows(name: str, columns: list, rng: random.Random) -> list[tuple]:
    """The table's rows. An ``after`` column is an earlier column plus 1 to N days."""
    rows = []
    for index in range(ROW_COUNTS[name]):
        values: dict = {}
        for column_name, _, _, gen in columns:
            if gen[0] == "after":
                days = rng.randint(gen[2], gen[3])
                values[column_name] = values[gen[1]] + timedelta(days=days)
                continue
            prefix = "PRM" if column_name == "promotion_code" else ""
            values[column_name] = _value(gen, rng, index, prefix)
        rows.append(tuple(values[column[0]] for column in columns))
    return rows


def generate_data(out_dir: Path, seed: int = SEED) -> dict[str, Path]:
    """Write one Parquet directory per catalog table and map ``schema.table`` to it."""
    rng = random.Random(seed)
    paths: dict[str, Path] = {}
    with duckdb.connect() as con:
        for name, _, _, columns in TABLE_SPECS:
            rows = _rows(name, columns, rng)
            directory = out_dir / name
            directory.mkdir(parents=True, exist_ok=True)
            ddl = ", ".join(f"{col} {SQL_TYPES[typ]}" for col, typ, _, _ in columns)
            table = name.replace(".", "_")
            con.execute(f"CREATE TABLE {table} ({ddl})")
            placeholders = ", ".join("?" * len(columns))
            con.executemany(f"INSERT INTO {table} VALUES ({placeholders})", rows)
            con.execute(
                f"COPY (SELECT * FROM {table} ORDER BY {columns[0][0]})"
                f" TO '{directory.as_posix()}'"
                " (FORMAT PARQUET, PER_THREAD_OUTPUT true, OVERWRITE_OR_IGNORE true)"
            )
            con.execute(f"DROP TABLE {table}")
            paths[name] = directory
    return paths


def _front_matter(title: str, tables: list[str]) -> str:
    lines = ["+++", f"title = {json.dumps(title)}"]
    if tables:
        lines.append("tables = [" + ", ".join(json.dumps(t) for t in tables) + "]")
    lines.extend((f"updated = {UPDATED}", "+++"))
    return "\n".join(lines) + "\n"


def _join_docs() -> list[dict]:
    docs = []
    for left, right, lc, rc, card, label, note in JOINS:
        left_name, right_name = full_name(left), full_name(right)
        body = (
            f"{note} ({card})\n\n```sql\nSELECT * FROM {left_name}\n"
            f"JOIN {right_name} ON {left_name}.{lc} = {right_name}.{rc}\n```"
        )
        docs.append(
            {
                "folder": "joins",
                "slug": _slug(label),
                "title": label,
                "tables": [left_name, right_name],
                "body": body,
            }
        )
    return docs


def _snippet_docs() -> list[dict]:
    docs = []
    for item in SNIPPETS:
        title, body = item["display_name"], item["body"]
        if title in SQL_METRICS:
            body += f"\n\n```sql\n{SQL_METRICS[title].strip()}\n```"
        docs.append(
            {
                "folder": item["folder"],
                "slug": _slug(title),
                "title": title,
                "tables": [full_name(s) for s in item["tables"]],
                "body": body,
            }
        )
    return docs


def _write_doc(root: Path, doc: dict) -> None:
    path = root / doc["folder"] / f"{doc['slug']}.md"
    path.parent.mkdir(parents=True, exist_ok=True)
    text = _front_matter(doc["title"], doc["tables"])
    path.write_text(text + "\n" + doc["body"] + "\n", encoding="utf-8")


def generate_wiki(out_dir: Path) -> Path:
    """Write the snippet and join documents under ``out_dir/wiki``."""
    root = out_dir / "wiki"
    if root.exists():
        for stale in root.rglob("*.md"):
            stale.unlink()
    root.mkdir(parents=True, exist_ok=True)
    for doc in _snippet_docs() + _join_docs():
        _write_doc(root, doc)
    return root


def curated_manifest() -> list[dict]:
    """The curated pages in spec order. Within a domain, the page at an even position
    links to the next one (``related``), so each domain has page-to-page edges."""
    entries = [
        {
            "domain": DOMAIN_OF_PAGES,
            "display_name": page["display_name"],
            "slug": _slug(page["display_name"]),
            "body": page["body"],
            "tables": [],
            "related": None,
        }
        for page in sorted(STANDALONE_PAGES, key=lambda page: _slug(page["display_name"]))
    ]
    for page in CURATED_PAGES:
        peers = [p for p in CURATED_PAGES if p["domain"] == page["domain"]]
        position = peers.index(page)
        related = (
            peers[position + 1]["display_name"]
            if position % 2 == 0 and position + 1 < len(peers)
            else None
        )
        entries.append(
            {
                "domain": page["domain"],
                "display_name": page["display_name"],
                "slug": _slug(page["display_name"]),
                "body": page["body"],
                "tables": [full_name(s) for s in page["tables"]],
                "related": related,
            }
        )
    return entries


def generate_showcase(out_dir: Path, seed: int = SEED) -> dict:
    """Write the showcase under ``out_dir``: data, wiki and the curated-page manifest.

    Returns ``{"data": {table: Path}, "wiki": Path, "pages": Path}``.
    """
    out_dir = Path(out_dir)
    pages = out_dir / "curated_pages.json"
    out_dir.mkdir(parents=True, exist_ok=True)
    pages.write_text(
        json.dumps(curated_manifest(), indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    return {
        "data": generate_data(out_dir / "data", seed),
        "wiki": generate_wiki(out_dir),
        "pages": pages,
    }


# The graph mirror. These rules follow ``buildDomainGraph`` in
# ui-new/web/src/lib/domainGraph.ts: membership, asset-link and page-link
# edges, de-duplicated by type and endpoint pair. Inputs have the REST shape.


def _table_key(asset_type: str) -> bool:
    return asset_type in ("ASSET_TYPE_UC_TABLE", "ASSET_TYPE_TABLE")


def domain_graph_counts(
    domain_id: str,
    assets: list[dict],
    snippets: list[dict],
    pages: list[dict],
    page_links: list[dict],
) -> tuple[int, int]:
    """Return ``(nodes, edges)`` of a domain's graph, as buildDomainGraph counts them.

    ``assets`` are ``{"securable_type", "full_name"}``; ``snippets`` carry
    ``name`` and ``asset_links``; ``pages`` carry ``name``;
    ``page_links`` are ``{"page_id", "asset_type", "asset_id"}``.
    """
    tables = {a["full_name"] for a in assets if a["securable_type"].upper() == "TABLE"}
    page_ids = {p["name"].split("/")[-1] for p in pages}
    nodes = 1 + len(tables) + len(snippets) + len(pages)
    edges: set[tuple] = {("membership", domain_id, t) for t in tables}

    def add(kind: str, a: str, b: str) -> None:
        edges.add((kind, *sorted((a, b))))

    for snippet in snippets:
        sid = snippet["name"].split("/")[-1]
        for link in snippet.get("asset_links", []):
            if _table_key(link["asset_type"]) and link["asset_id"] in tables:
                add("asset-link", f"snippet:{sid}", f"table:{link['asset_id']}")
    for link in page_links:
        pid = link["page_id"]
        if pid not in page_ids:
            continue
        if _table_key(link["asset_type"]) and link["asset_id"] in tables:
            add("asset-link", f"page:{pid}", f"table:{link['asset_id']}")
        elif link["asset_type"] == "ASSET_TYPE_ACCOUNT_PAGE" and link["asset_id"] in page_ids:
            if link["asset_id"] != pid:
                add("page-link", f"page:{pid}", f"page:{link['asset_id']}")
    return nodes, len(edges)
