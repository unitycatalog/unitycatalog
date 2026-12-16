"""Load the showcase catalog, domains, snippet sources and Pages API pages.

Every step is safe to run again. Each step returns what it changed in that run,
so a second run reports zeros. The domain graph summary is read back over REST
and counted with ``generate_showcase.domain_graph_counts``, which mirrors
``buildDomainGraph`` in ``ui-new/web/src/lib/domainGraph.ts``.
"""

from __future__ import annotations

import json
from pathlib import Path

import generate_showcase as showcase
import load_catalog
from unitycatalog.knowledge.client import KnowledgeClient
from unitycatalog.knowledge.connectors.csv_glossary import CsvGlossaryConnector
from unitycatalog.knowledge.connectors.framework import SyncSummary, sync
from unitycatalog.knowledge.connectors.markdown_folder import MarkdownFolderConnector
from unitycatalog.knowledge.errors import KnowledgeApiError

CATALOG = showcase.CATALOG
CATALOG_COMMENT = "Showcase catalog for browsing the knowledge domain graph"
SOURCE_NAME = "Acme enterprise wiki"
GLOSSARY_SOURCE_NAME = "Acme enterprise glossary"
BASE_URL = "https://wiki.acme-enterprise.example"
DOMAIN = f"domains/{showcase.DOMAIN_OF_PAGES}"


def load_showcase(client: KnowledgeClient, data: dict[str, Path]) -> None:
    """Create the catalog, schemas, tables, tags and domains."""
    _ensure(lambda: client.create_catalog(CATALOG, comment=CATALOG_COMMENT))
    for schema in sorted({name.split(".")[0] for name in data}):
        _ensure(lambda s=schema: client.create_schema(CATALOG, s, comment=f"Showcase {s} tables"))
    for name, location in data.items():
        _create_table(client, name, location)
    for domain in showcase.DOMAINS:
        _create_domain(client, domain)
    for domain, shorts in showcase.DOMAINS.items():
        for short in shorts:
            client.set_tag("table", showcase.full_name(short), domain)


def ensure_showcase_source(client: KnowledgeClient) -> str:
    """Return the name of the admin-managed wiki source."""
    return load_catalog.ensure_source(client, SOURCE_NAME)


def sync_showcase(client: KnowledgeClient, source: str, root: Path, uri: str) -> SyncSummary:
    """Sync the showcase wiki into ``source`` as one run."""
    return sync(client, source, MarkdownFolderConnector(root, base_url=BASE_URL))


def sync_glossary(client: KnowledgeClient, path: Path) -> SyncSummary:
    """Sync the showcase-only CSV glossary through its own admin-created source."""
    connector = CsvGlossaryConnector(path)
    connector.items()
    if connector.skipped:
        raise ValueError(f"glossary rows skipped: {connector.skipped}")
    source = load_catalog.ensure_source(client, GLOSSARY_SOURCE_NAME)
    result = sync(client, source, connector)
    if connector.skipped:
        raise ValueError(f"glossary rows skipped: {connector.skipped}")
    return result


def load_curated_pages(client: KnowledgeClient, manifest: list[dict]) -> dict[str, int]:
    """Create or update each curated page in its domain, then reconcile its links.

    A page is found by display name within its domain. Its body is updated only
    when it differs; its RELATED links (tables and the related page) are created
    when missing and deleted when no longer wanted. Returns what this run changed.
    """
    counts = {"created": 0, "updated": 0, "links_added": 0, "links_removed": 0}
    in_domain = {domain: _pages_by_name(client, domain) for domain in showcase.DOMAINS}
    for item in manifest:
        found = in_domain[item["domain"]].get(item["display_name"])
        if found is None:
            page = client.create_page(
                f"domains/{item['domain']}", item["display_name"], body=item["body"]
            )
            in_domain[item["domain"]][item["display_name"]] = page
            counts["created"] += 1
        elif client.get_page(found["name"]).get("body") != item["body"]:
            client.update_page(found["name"], {"body": item["body"]})
            counts["updated"] += 1
    for item in manifest:
        page_id = _id(in_domain[item["domain"]][item["display_name"]])
        desired = {("ASSET_TYPE_UC_TABLE", table) for table in item["tables"]}
        if item["related"]:
            target = in_domain[item["domain"]][item["related"]]
            desired.add(("ASSET_TYPE_ACCOUNT_PAGE", _id(target)))
        added, removed = _reconcile_links(client, page_id, desired)
        counts["links_added"] += added
        counts["links_removed"] += removed
    return counts


def publish_half(client: KnowledgeClient, _root: Path, manifest: list[dict]) -> int:
    """Publish every other page; the unused root argument is kept for caller compatibility."""
    wanted = [(f"domains/{item['domain']}", item["display_name"]) for item in manifest]
    chosen = wanted[::2]
    pages = {
        domain: _pages_by_name(client, domain.removeprefix("domains/"))
        for domain in {domain for domain, _ in chosen}
    }
    published = 0
    for domain, title in chosen:
        page = pages[domain][title]
        if page["state"] != "PUBLISHED":
            client.update_page(page["name"], {"state": "PUBLISHED"})
            published += 1
    return published


def summary_lines(client: KnowledgeClient, source: str, data: dict[str, Path]) -> list[str]:
    """The tables, domains, snippets and pages, then each domain's graph counts."""
    snippets = list(client.list_snippets(f'source = "{source}"'))
    pages = [page for domain in showcase.DOMAINS for page in _domain_pages(client, domain)]
    published = sum(1 for page in pages if page["state"] == "PUBLISHED")
    lines = [
        f"tables {len(data)} in {len({name.split('.')[0] for name in data})} schemas",
        f"domains {len(showcase.DOMAINS)}",
        f"snippets {len(snippets)}",
        f"pages {len(pages)} published {published}",
    ]
    for domain in showcase.DOMAINS:
        g = graph_counts(client, domain)
        lines.append(
            f"graph {domain}: nodes {g['nodes']} edges {g['edges']}"
            f" (tables {g['tables']}, snippets {g['snippets']}, pages {g['pages']})"
        )
    return lines


def graph_counts(client: KnowledgeClient, domain: str) -> dict[str, int]:
    """A domain's graph counts, read over REST: nodes, edges, tables, snippets and pages."""
    assets = [
        {"securable_type": asset["securable_type"], "full_name": asset["full_name"]}
        for asset in client.list_tag_assignments(domain)
    ]
    snippets = list(client.list_snippets(f'domain = "domains/{domain}"'))
    pages = _domain_pages(client, domain)
    page_links = [
        {"page_id": _id(page), "asset_type": link["asset_type"], "asset_id": link["asset_id"]}
        for page in pages
        for category in ("SOURCE", "RELATED_ASSETS")
        for link in client.list_page_asset_links(_id(page), category)
    ]
    nodes, edges = showcase.domain_graph_counts(domain, assets, snippets, pages, page_links)
    tables = sum(1 for asset in assets if asset["securable_type"].upper() == "TABLE")
    return {
        "nodes": nodes,
        "edges": edges,
        "tables": tables,
        "snippets": len(snippets),
        "pages": len(pages),
    }


def load_manifest(path: Path) -> list[dict]:
    return json.loads(path.read_text(encoding="utf-8"))


def _domain_pages(client: KnowledgeClient, domain: str) -> list[dict]:
    return list(client.list_pages(f'domain = "domains/{domain}"'))


def _pages_by_name(client: KnowledgeClient, domain: str) -> dict[str, dict]:
    return {page["display_name"]: page for page in _domain_pages(client, domain)}


def _id(page: dict) -> str:
    return page["name"].split("/")[-1]


def _reconcile_links(
    client: KnowledgeClient, page_id: str, desired: set[tuple[str, str]]
) -> tuple[int, int]:
    """Make a page's RELATED links match ``desired``; returns (links added, links removed).

    KnowledgeClient has no delete for asset links, so the DELETE route is called directly.
    """
    current = {}
    for link in client.list_page_asset_links(page_id, "RELATED_ASSETS"):
        current[(link["asset_type"], link["asset_id"])] = _id({"name": link["name"]})
    for asset_type, asset_id in sorted(desired - set(current)):
        client.create_page_asset_link(page_id, "RELATED_ASSETS", asset_type, asset_id)
    removed = 0
    for key, link_id in current.items():
        if key not in desired:
            client.request(
                "DELETE",
                f"/knowledge/pages/{page_id}/asset-link-categories/RELATED_ASSETS/asset-links/{link_id}",
            )
            removed += 1
    return len(desired - set(current)), removed


def _create_domain(client: KnowledgeClient, domain: str) -> None:
    """Create a domain on its own tag; an existing one must already be on that tag."""
    try:
        client.create_domain(domain, tag_key=domain)
    except KnowledgeApiError as error:
        if not load_catalog._is_already_exists(error):
            raise
        existing = client.get_domain(domain)
        if existing.get("tag_key") != domain:
            raise RuntimeError(
                f"domain {domain} exists on tag {existing.get('tag_key')!r}, not {domain!r}"
            ) from error


def _create_table(client: KnowledgeClient, name: str, location: Path) -> None:
    try:
        client.get_table(f"{CATALOG}.{name}")
    except KnowledgeApiError as error:
        if error.status != 404:
            raise
        client.create_table(_table_body(name, location))


def _table_body(name: str, location: Path) -> dict:
    schema, table = name.split(".")
    comment, columns = showcase.SPEC_OF[name]
    return {
        "name": table,
        "catalog_name": CATALOG,
        "schema_name": schema,
        "table_type": "EXTERNAL",
        "data_source_format": "PARQUET",
        "storage_location": location.as_uri(),
        "comment": comment,
        "columns": [
            {
                "name": column,
                "type_name": type_name,
                "type_text": showcase.UC_TYPES[type_name][0],
                "type_json": json.dumps(
                    {
                        "name": column,
                        "type": showcase.UC_TYPES[type_name][1],
                        "nullable": True,
                        "metadata": {},
                    }
                ),
                "position": position,
                "nullable": True,
                "comment": column_comment,
            }
            for position, (column, type_name, column_comment, _) in enumerate(columns)
        ],
    }


def _ensure(call) -> None:
    try:
        call()
    except KnowledgeApiError as error:
        if not load_catalog._is_already_exists(error):
            raise
