"""Checks for the showcase generator: counts, determinism, links, joins and the
domain graph sizes that ``domainGraph.ts`` produces for it, curated pages included."""

import filecmp
import json
import re
from collections import Counter

import duckdb
import generate_showcase as showcase
import pytest
from unitycatalog.knowledge.connectors.markdown_folder import document_items, read_documents

pytestmark = pytest.mark.knowledge_loop

BASE_URL = "https://wiki.acme-enterprise.example"
TABLE_NAMES = {f"{showcase.CATALOG}.{name}" for name, _, _, _ in showcase.TABLE_SPECS}


@pytest.fixture(scope="module")
def generated(tmp_path_factory):
    return showcase.generate_showcase(tmp_path_factory.mktemp("showcase"))


@pytest.fixture(scope="module")
def docs(generated):
    return read_documents(generated["wiki"], [])


@pytest.fixture(scope="module")
def manifest(generated):
    return json.loads(generated["pages"].read_text(encoding="utf-8"))


def _snippets(docs):
    return [doc for doc in docs if doc.front_matter.get("tables")]


def _synced_pages(docs):
    return [doc for doc in docs if not doc.front_matter.get("tables")]


def test_counts_tables_schemas_snippets_and_pages(generated, docs, manifest):
    assert len(TABLE_NAMES) == 30
    assert len({name.split(".")[0] for name, _, _, _ in showcase.TABLE_SPECS}) == 6
    assert len(list(generated["data"])) == 30
    assert len(_snippets(docs)) == 150
    assert len(_synced_pages(docs)) == 0
    assert len(list(generated["wiki"].rglob("*.md"))) == 150
    assert len(manifest) == 28


def test_domains_have_five_to_eight_tables_and_some_overlap():
    assert len(showcase.DOMAINS) == 5
    sizes = {domain: len(shorts) for domain, shorts in showcase.DOMAINS.items()}
    assert all(5 <= size <= 8 for size in sizes.values()), sizes
    holders = Counter(short for shorts in showcase.DOMAINS.values() for short in shorts)
    assert len(holders) == 30
    assert sum(1 for count in holders.values() if count > 1) >= 2


def test_generated_files_are_identical_across_runs(tmp_path):
    first = showcase.generate_showcase(tmp_path / "a")
    second = showcase.generate_showcase(tmp_path / "b")
    assert filecmp.cmp(first["pages"], second["pages"], shallow=False)
    wiki_a = sorted(p.relative_to(first["wiki"]) for p in first["wiki"].rglob("*.md"))
    assert wiki_a == sorted(p.relative_to(second["wiki"]) for p in second["wiki"].rglob("*.md"))
    for rel in wiki_a:
        assert filecmp.cmp(first["wiki"] / rel, second["wiki"] / rel, shallow=False)
    for name in first["data"]:
        files = sorted(
            p.relative_to(first["data"][name]) for p in first["data"][name].rglob("*.parquet")
        )
        assert files == sorted(
            p.relative_to(second["data"][name]) for p in second["data"][name].rglob("*.parquet")
        )
        for rel in files:
            assert filecmp.cmp(
                first["data"][name] / rel, second["data"][name] / rel, shallow=False
            ), f"{name} differs"


def test_every_table_link_names_a_real_table(docs, manifest):
    linked = {table for doc in docs for table in doc.front_matter.get("tables", [])}
    linked |= {table for item in manifest for table in item["tables"]}
    assert linked <= TABLE_NAMES
    assert all(table.count(".") == 2 for table in linked)


def _columns(name: str) -> set[str]:
    _, columns = showcase.SPEC_OF[name]
    return {column for column, _, _, _ in columns}


def test_every_join_hint_names_columns_that_exist_in_both_tables(docs):
    joins = showcase.JOINS
    assert len(joins) == 40
    for left, right, left_column, right_column, _, label, _ in joins:
        assert left_column in _columns(showcase.SHORT[left]), label
        assert right_column in _columns(showcase.SHORT[right]), label
    bodies = {doc.title: doc.body for doc in docs}
    for left, right, left_column, right_column, _, label, _ in joins:
        assert "```sql" in bodies[label]
        assert (
            f"{showcase.full_name(left)}.{left_column} = {showcase.full_name(right)}.{right_column}"
            in bodies[label]
        )


def test_curated_pages_link_one_to_three_tables_of_their_domain(manifest):
    per_domain = Counter(item["domain"] for item in manifest)
    assert per_domain == {
        domain: (12 if domain == "operations" else 4) for domain in showcase.DOMAINS
    }
    names = [item["display_name"] for item in manifest]
    assert len(set(names)) == len(names)
    for item in manifest:
        domain_tables = {showcase.full_name(s) for s in showcase.DOMAINS[item["domain"]]}
        assert 0 <= len(item["tables"]) <= 3
        if not item["tables"]:
            assert item["domain"] == "operations"
        assert set(item["tables"]) <= domain_tables, item["display_name"]
        if item["related"]:
            assert item["related"] in names
            assert [p["domain"] for p in manifest if p["display_name"] == item["related"]] == [
                item["domain"]
            ]


def _page_id(name: str) -> str:
    return showcase._slug(name)


def _graph_inputs(docs, manifest):
    """The snippets, pages and page links in the REST shape the loader would read back."""
    snippets = []
    for doc in _snippets(docs):
        (item,) = document_items(doc, BASE_URL)
        snippets.append(
            {
                "name": f"snippets/{doc.external_id.replace('/', '-')}",
                "asset_links": item.asset_links,
            }
        )
    pages = [
        {"name": f"pages/{_page_id(p['display_name'])}", "domain": p["domain"]} for p in manifest
    ]
    links = []
    for item in manifest:
        pid = _page_id(item["display_name"])
        links += [
            {"page_id": pid, "asset_type": "ASSET_TYPE_UC_TABLE", "asset_id": t}
            for t in item["tables"]
        ]
        if item["related"]:
            links.append(
                {
                    "page_id": pid,
                    "asset_type": "ASSET_TYPE_ACCOUNT_PAGE",
                    "asset_id": _page_id(item["related"]),
                }
            )
    return snippets, pages, links


@pytest.mark.parametrize("domain", sorted(showcase.DOMAINS))
def test_each_domain_graph_has_forty_to_seventy_nodes_and_a_hundred_edges(docs, manifest, domain):
    # The counts follow buildDomainGraph in ui-new/web/src/lib/domainGraph.ts:
    # the domain node, its tables, the snippets and pages it holds, and the
    # membership, asset-link, page-link and join edges between them.
    snippets, pages, links = _graph_inputs(docs, manifest)
    tables = [showcase.full_name(short) for short in showcase.DOMAINS[domain]]
    assets = [{"securable_type": "table", "full_name": name} for name in tables]
    members = [s for s in snippets if any(link["asset_id"] in tables for link in s["asset_links"])]
    in_domain = [p for p in pages if p["domain"] == domain]
    nodes, edges = showcase.domain_graph_counts(domain, assets, members, in_domain, links)
    assert 40 <= nodes <= 70, (domain, nodes)
    assert edges >= 100, (domain, edges)


def test_standalone_pages_remain_distinct_from_other_pages(manifest):
    standalone = {item["display_name"] for item in manifest if not item["tables"]}
    curated = {item["display_name"] for item in manifest if item["tables"]}
    assert len(standalone) == 8
    assert not standalone & curated


def test_every_parcel_is_delivered_one_to_five_days_after_shipping(generated):
    shipments = generated["data"]["supply_chain.shipments"].as_posix() + "/*.parquet"
    total, bad = duckdb.sql(
        "SELECT count(*), count(*) FILTER (WHERE delivered_at < shipped_at + INTERVAL 1 DAY"
        " OR delivered_at > shipped_at + INTERVAL 5 DAY)"
        f" FROM read_parquet('{shipments}')"
    ).fetchall()[0]
    assert total == 80
    assert bad == 0


# Well-known sample brands from vendor documentation, and real companies an
# earlier name pool echoed. The showcase's names are invented instead.
KNOWN_BRANDS = (
    "Adventure Works",
    "Alpine Ski House",
    "Blue Yonder",
    "Coho",
    "Contoso",
    "Fabrikam",
    "Fourth Coffee",
    "Humongous Insurance",
    "Litware",
    "Lucerne",
    "Margie's Travel",
    "Northline",
    "Northwind",
    "Parcelhub",
    "Proseware",
    "Relecloud",
    "Tailspin",
    "Trey Research",
    "Wide World Importers",
    "Wingtip",
    "Woodgrove",
)


def test_no_known_brand_names_in_the_generated_files(generated):
    texts = [path.read_text(encoding="utf-8") for path in generated["wiki"].rglob("*.md")]
    texts.append(generated["pages"].read_text(encoding="utf-8"))
    for name, location in generated["data"].items():
        rows = duckdb.sql(f"SELECT * FROM read_parquet('{location.as_posix()}/*.parquet')")
        texts.append(f"{name}: {rows.fetchall()}")
    corpus = "\n".join(texts).lower()
    for pool in ("COMPANIES", "SUPPLIERS", "CARRIERS"):
        assert showcase.POOLS[pool][1].lower() in corpus, f"{pool} is not in the scanned data"
    found = [
        brand for brand in KNOWN_BRANDS if re.search(rf"\b{re.escape(brand.lower())}\b", corpus)
    ]
    assert found == []
