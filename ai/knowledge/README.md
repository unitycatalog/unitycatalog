# unitycatalog-knowledge

A Python client for the Unity Catalog knowledge layer: domains (bound to a
free-form tag key), knowledge pages with their asset links, and the admin-only
knowledge sources, snippet reads and Turtle export.

```python
from unitycatalog.knowledge import KnowledgeClient

client = KnowledgeClient("http://localhost:8080", token="...")
client.create_domain("finance", tag_key="finance")

# Pages: any principal who can read the domain may create a draft.
page = client.create_page("domains/finance", "Net revenue", body="Revenue minus returns.")
client.create_page_asset_link(
    page["name"], "RELATED_ASSETS", "ASSET_TYPE_UC_TABLE", "main.sales.orders"
)

# Sources, snippet reads and the export need a metastore admin (403 otherwise).
source = client.create_source("My wiki")["name"]
run = client.start_run(source)
client.merge(
    source,
    run["run_id"],
    [
        {
            "external_id": "term-1",
            "snippet": {
                "display_name": "Net revenue",
                "body": "Revenue minus returns and discounts.",
                "asset_links": [
                    {
                        "category": "RELATED_ASSETS",
                        "asset_type": "ASSET_TYPE_UC_TABLE",
                        "asset_id": "main.sales.orders",
                    }
                ],
            },
        }
    ],
)
client.finish_run(source, run["run_id"])

turtle = client.export_turtle(filter='domain = "domains/finance"')
```

Merges carry snippets only: one `{external_id, source_update_time?, snippet}`
item per record, matched on the producer's external ID. Connectors that walk an
external system, batch and retry are documented in
`CONTRIBUTING-connectors.md`.

## Install

```bash
uv sync --all-extras   # in this directory
```

Extras: `demo` (DuckDB for the example SQL tool), `anthropic` (snippet
generation), `dev` (pytest and ruff), `rdf` (the RDF import connector).


## Import an RDF ontology

Install the `rdf` extra, then use the Pages API importer:

```sh
uc-knowledge-import-rdf --file ontology.ttl --domain customers --dry-run
uc-knowledge-import-rdf --file ontology.ttl --domain customers
uc-knowledge-import-rdf --file ontology.ttl --domain customers --publish
```

The importer accepts Turtle, N-Triples, RDF/XML and self-contained JSON-LD.
A domain may instead be specified in the file. It creates classes before
properties and relationships, resolves table and page references, and reports
created, updated, unchanged and dropped records or links with reasons. It does
not import snippets or function links. A dry run makes no API writes. New pages
are drafts unless `--publish` is given; that option also publishes matched drafts
and requires the appropriate domain privilege.

Reimports match domain, page type, name and typed scope: DEFAULT and CLASS share the domain-wide name scope,
properties use their class, and relationships use origin and destination. Published pages are
preferred; otherwise a single visible draft is matched. Multiple matching drafts
are ambiguous and are dropped rather than arbitrarily selected. Only changed
fields are patched. Missing links are added, and existing links no longer in the
file are retained and reported. No other existing page is deleted.

## Derive an ontology from catalog metadata

```sh
uc-knowledge-derive-ontology --catalog my_catalog --domain customers --dry-run
uc-knowledge-derive-ontology --catalog my_catalog --domain customers --publish
```

Use `--schema` to narrow the scope (repeatable), or `--emit-ttl PATH` to retain
the generated Turtle. Classes, properties and relationships are inferred from
tables, columns and foreign-key-like column names, then passed to the same
importer. Join-hint snippets are not read. Catalogs reserved for evaluation are
refused. Same-name pages that the importer can't match in place are reported as
name collisions.

## Connector framework

```python
from unitycatalog.knowledge import KnowledgeClient
from unitycatalog.knowledge.connectors import SnippetItem, sync

client = KnowledgeClient("http://localhost:8080", token="...", max_retries=1)
source = client.create_source("My wiki")["name"]


class MyConnector:
    """A connector yields the snippets to publish, with stable external IDs."""

    name = "my_connector"
    description = "my content, as snippets"

    def items(self):
        return [
            SnippetItem(
                "term-1",
                "Net revenue",
                body="Revenue minus returns and discounts.",
                asset_links=[
                    {
                        "category": "RELATED_ASSETS",
                        "asset_type": "ASSET_TYPE_UC_TABLE",
                        "asset_id": "main.sales.orders",
                    }
                ],
            )
        ]


summary = sync(client, source, MyConnector())
print(summary.counts)
```

`sync` starts a run, merges the items in batches of at most the source's
`max_merge_items`, retries transient errors (transport errors, 429 and 5xx)
with backoff, re-sends items the server answers NOT_ATTEMPTED, finishes the
run, and returns the counts per outcome plus the failures. A fail-safe refusal
raises `FailedSafeError` — pass `force=True` to drop a large share of the
source's records on purpose. The `uc-knowledge` CLI runs a registered
connector: `uc-knowledge connectors list`, then
`uc-knowledge sync my_connector --create-source "My wiki" --option root=...`.

Two connectors ship with the package: `markdown_folder` (a folder of Markdown
files, one snippet per section) and `csv_glossary` (a CSV of terms). See
`CONTRIBUTING-connectors.md` for how to write, test and register one, and
`unitycatalog.knowledge.testing.FakeKnowledgeServer` for testing without a
server.

