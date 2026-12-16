# unitycatalog-knowledge

`unitycatalog-knowledge` is the Python package for the ontology's APIs: the client, the connectors and the `uc-knowledge` commands. For the concepts (domains, pages, snippets and sources), read the [ontology page](../../docs/usage/ontology.md). The package contains:

- `KnowledgeClient`, which calls the knowledge APIs: domains, pages and their links, sources, sync runs, snippet reads and the Turtle export.
- The `uc-knowledge` command, which lists connectors and runs them as syncs.
- Two built-in connectors: `markdown_folder`, for a folder of Markdown files, and `csv_glossary`, for a CSV glossary.
- The importer and the generators, which turn an RDF ontology or a catalog's metadata into pages and snippets: `uc-knowledge-import-rdf`, `uc-knowledge-generate` and `uc-knowledge-derive-ontology`.
- `unitycatalog.knowledge.testing.FakeKnowledgeServer`, an in-memory server for connector tests.

## Install

From this directory, install the package and every extra:

```sh
uv sync --all-extras
```

The package needs Python 3.11 or later. Its only dependency is httpx. Each extra adds one feature:

- `rdf` installs rdflib. `uc-knowledge-import-rdf` and `uc-knowledge-derive-ontology` need it.
- `demo` installs DuckDB, for the demo's SQL tool.
- `anthropic` installs the Anthropic SDK, for the demo eval's `--backend anthropic`.
- `dev` installs pytest and ruff.

To install one extra, use `uv sync --extra rdf`.

## The client

A `KnowledgeClient` takes the server's URI and a token. The token is sent as a bearer token. Leave it out when the server runs without authorization.

```python
import os

from unitycatalog.knowledge import KnowledgeClient

client = KnowledgeClient("http://localhost:8080", token=os.environ.get("UC_TOKEN"))
```

Every call raises `KnowledgeApiError` when the server answers with an error. The error has `status`, `error_code`, `message` and `headers` attributes.

### Domains

A domain is bound to a tag key. An asset belongs to the domain when it carries a tag with that key. Set the tag with `set_tag`, which takes the asset's type (`catalog`, `schema`, `table` or `function`), its full name, the tag key and an optional value.

```python
client.create_domain("finance", tag_key="finance")
client.set_tag("schema", "main.sales", "finance")
```

`create_domain` needs `CREATE DOMAIN` on the metastore, or the admin role. The domain ID is optional, and the server assigns one when you leave it out. `update_domain` changes the subtitle, description, icon and draft flag. The server refuses a change to the tag key, and the client rejects it before sending.

### Pages and links

Pages belong to a domain, and the domain is addressed as `domains/{id}`. A new page is a draft that you own.

```python
page = client.create_page("domains/finance", "Net revenue", body="Revenue minus returns.")
client.create_page_asset_link(
    page["name"], "RELATED_ASSETS", "ASSET_TYPE_UC_TABLE", "main.sales.orders"
)
```

A link has a category, an asset type and an asset ID. The common categories are `RELATED_ASSETS` and `SOURCE`, plus `DATA_MAPPING` on class pages. Typed pages accept a few more, so see [api/all.yaml](../../api/all.yaml). Tables are named by their full name, and URLs by their absolute address. The client fills in the metastore ID when you leave out `asset_scope_id`.

Publishing needs `MODIFY` or `MANAGE` on the domain:

```python
client.update_page(page["name"], {"state": "PUBLISHED"})
```

Typed pages are classes, properties and relationships, the shape that formal ontology formats such as RDF and OWL use. A class needs a description:

```python
customer = client.create_page(
    "domains/customers",
    "Customer",
    page_type="CLASS",
    description="A person or company that buys goods through any channel.",
)
client.create_page_asset_link(
    customer["name"], "DATA_MAPPING", "ASSET_TYPE_UC_TABLE", "main.sales.customers"
)
```

A property needs `datatype` and `applies_to`, and a relationship needs `origin` and `destination`. The server checks the references, and the client passes them through. Use `list_pages` to read pages, with a filter and the typed fields as keyword arguments:

```python
for page in client.list_pages('domain = "domains/customers"', page_type="CLASS"):
    print(page["display_name"])
```

### Sources and sync runs

Sources, snippet reads and the export need a metastore admin. A source holds snippets, and a run is one sync of a source. The lifecycle is: start a run, merge items into it, then finish it. Finishing replaces the source's earlier output, so the snippets that the run did not send are removed.

```python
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
```

Each merge item has an `external_id`, an optional `source_update_time` and a `snippet`. `merge` returns one result per item, in request order. Most code should use `sync`, which runs this lifecycle for you and handles batches and retries. The next section shows it.

### Export

`export_turtle` returns the domains, pages and page links as Turtle text. The optional filter takes the same expression as the `filter` argument of `list_pages`.

```python
turtle = client.export_turtle(filter='domain = "domains/customers"')
```

## Connectors and sync

A connector turns content into snippets. `sync` publishes a connector's snippets to a source as one run. It starts the run, merges the items in batches, finishes the run and returns the counts for each outcome.

```python
import os

from unitycatalog.knowledge import KnowledgeClient
from unitycatalog.knowledge.connectors import sync
from unitycatalog.knowledge.connectors.markdown_folder import MarkdownFolderConnector

client = KnowledgeClient(
    "http://localhost:8080", token=os.environ.get("UC_TOKEN"), max_retries=1
)
source = client.create_source("Team wiki")["name"]
connector = MarkdownFolderConnector("./team-wiki", base_url="https://wiki.example.com")
summary = sync(client, source, connector)
print(summary.counts)
```

`sync` raises `FailedSafeError` when finishing the run would remove too many of the source's snippets. Pass `force=True` to remove them anyway. Build the client with `max_retries=1`, as the CLI does. The [connector guide](CONTRIBUTING-connectors.md) explains why.

The built-in connectors are these:

- `markdown_folder` reads each `.md` file under `root`. Each `##` section becomes one snippet, and any text before the first section, if there is any, becomes one more snippet. Options: `root` (required), `base_url` (adds a SOURCE link to each snippet) and `backtick_tables` (default `true`, which links backticked table names).
- `csv_glossary` reads a CSV file with `term` and `definition` columns, and optional `synonyms` and `tables` columns. Each row becomes one snippet. Option: `path` (required).

To write your own connector, read [CONTRIBUTING-connectors.md](CONTRIBUTING-connectors.md).

## Commands

### uc-knowledge

`uc-knowledge connectors list` prints each registered connector's name and description, separated by a tab.

`uc-knowledge sync CONNECTOR` publishes a connector's snippets. It takes one of these:

- `--source sources/{id}` (or `{id}`), an existing source;
- `--create-source "NAME"`, which creates a source. The items are read and checked before the source is created, so a bad run leaves no source behind.

Other options:

- `--option KEY=VALUE`, repeatable, passes an option to the connector.
- `--dry-run` prints each item's ID and name, and sends nothing.
- `--batch-size N` caps the number of items in each merge.
- `--force` skips the fail-safe check, and lets a run that merged no items finish.
- `--uri URI` sets the server, which defaults to `http://localhost:8080`.
- `--token TOKEN` sets the token. It defaults to `$UC_TOKEN`. Prefer the variable, because other users on the machine can read a token on the command line.

The exit status is 0 on success. It is 1 when an item failed or the sync stopped on an error, and 2 for a bad option or a run that the fail-safe refused.

### uc-knowledge-import-rdf

`uc-knowledge-import-rdf --file FILE [--domain NAME]` imports an ontology as typed pages. RDF is a standard format for describing things and the relationships between them. Turtle is one text syntax for RDF. The importer accepts Turtle, N-Triples, RDF/XML and JSON-LD. The format comes from the file suffix (`.ttl`, `.nt`, `.rdf` or `.xml`, and `.jsonld`), or you can set it with `--format`. The domain is the default for nodes that name none.

Classes are written first, and cross-page links are added once their targets exist. The importer resolves the table and page references. It reports every record and link that it created, updated, left unchanged or dropped, with the reason for each drop. It does not import snippets or function links.

- `--dry-run` reads the file and the server, and makes no writes.
- New pages are drafts. `--publish` publishes the new pages and the matched drafts. It needs `MODIFY` or `MANAGE` on the domain.

On a rerun, the importer works like this:

- **Matching.** A page matches on domain, page type, name and typed scope. A published page is preferred. Otherwise a single draft that you can see matches. When several drafts match, the importer drops them and reports them as ambiguous.
- **Updates.** Only the fields that changed are patched, and missing links are added.
- **Deletions.** A link that is no longer in the file is kept, and the importer reports it. No page the file does not mention is deleted.

### uc-knowledge-generate

`uc-knowledge-generate --catalog NAME` writes snippets from a catalog's comments, views and metric views. Each table or view comment becomes a snippet, and so does each column comment and each metric view measure. Each snippet links its own table as SOURCE, and the tables it depends on as RELATED_ASSETS.

The snippets go to the catalog's own generator source. The command creates that source when it is missing. It refuses any other source. It also refuses the catalog `acme`, which the demo reserves for its eval. Running it again over unchanged metadata leaves every item `UNCHANGED`.

Options: `--source` names the catalog's generator source, `--dry-run` checks everything and writes nothing, `--force` skips the fail-safe check, and `--uri` and `--token` work as in `sync`.

### uc-knowledge-derive-ontology

`uc-knowledge-derive-ontology --catalog NAME --domain NAME` derives typed pages from a catalog's tables and columns, and imports them into the domain:

- each table becomes a class;
- each column becomes a property;
- each column with a foreign-key-like name becomes a relationship.

It reads tables and columns only, and it skips the join-hint snippets. Options: `--schema NAME` limits the scope and can repeat, `--dry-run` plans the import without writing, `--publish` publishes the pages, and `--emit-ttl PATH` writes the derived Turtle to a file. Same-name pages that the importer cannot match in place are reported as name collisions. The command refuses the catalog `acme`.

## Testing

Install the `dev` extra with `uv sync --all-extras`, then run:

```sh
uv run pytest
```

The tests in `tests/` need no server. Connector tests can use `FakeKnowledgeServer` from `unitycatalog.knowledge.testing`, which implements the source and sync API in memory on top of an `httpx` mock transport. The walkthrough test, `tests/test_contributing_walkthrough.py`, runs the examples in the connector guide, so the guide stays in step with the code.

The acceptance tests for the demo run against a live server. From `examples/knowledge-demo`, run `./run_demo.sh test all`.
