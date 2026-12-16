# Ontology

The ontology is a knowledge layer in Unity Catalog. Domains group catalog assets, such as schemas and tables, by a free-form tag key. Pages hold curated knowledge, and typed pages (classes, properties and relationships) model an ontology on top of them. Snippets are raw knowledge that a sync brings in from a source, which an admin reviews and promotes to a page. Agents read all of it through an MCP endpoint, as the caller, and can save drafts back.

![Browsing a domain graph and class page, viewing the domain's Pages tab, and opening an admin snippet](../assets/images/ontology/ontology-tour.gif)

The tour follows Customer's Places relationship to Order, opens Order's class page from the graph, and uses its Domain link to open the domain's pages. It ends on a snippet that an admin can promote to a draft page.

## What this adds

| Piece | What it does |
|---|---|
| Domains on free-form tags | A domain binds an immutable tag key. Catalogs, schemas, tables (views and metric views included) and functions belong to the domain when they carry that key, directly or through their schema or catalog. |
| Pages and asset links | Markdown pages in a domain, in `DRAFT` or `PUBLISHED` state, linked to tables, account pages and external URLs. |
| Typed pages | Pages with `page_type` `CLASS`, `PROPERTY` or `RELATIONSHIP`, with their fields, filters and link categories. |
| Snippets and knowledge sources | Admin-only sources that sync snippets in batches, and admin-only snippet reads. |
| Ontology MCP endpoint | Streamable HTTP, with five tools: `ontology_search`, `ontology_get_asset_info`, `ontology_create_page`, `ontology_submit_feedback` and `ontology_list_domains`. |
| Turtle export | Admin-only export of domains, pages and page links as Turtle. |
| RDF import connector | Imports OWL Turtle as typed pages through the Pages and links APIs. It never writes snippets. |
| Python package (`ai/knowledge`) | The REST client, the connector framework and the `uc-knowledge` CLI, a test kit, the `markdown_folder` and `csv_glossary` connectors, the snippet generator and ontology derivation. |
| Ontology Manager UI | Domains, pages, drafts, search and table knowledge panels for everyone. Snippets and Sources views for metastore admins. |

## How the pieces fit

```mermaid
flowchart LR
  Assets["Catalogs, schemas, tables"]
  Tags["Free-form tags"]
  Domains["Domains"]
  Pages["Pages: draft or published, typed"]
  Links["Page asset links"]
  Sources["Knowledge sources"]
  Snippets["Snippets"]
  Export["Turtle export"]
  MCP["Ontology MCP endpoint"]
  Agents["Agents"]
  Curators["Curators"]
  Admins["Metastore admins"]

  Tags -->|"tag key bound to domain"| Domains
  Tags -->|"tagged asset"| Assets
  Assets -->|"member of"| Domains
  Pages -->|"in domain"| Domains
  Pages --> Links
  Links -->|"table or URL"| Assets
  Admins -->|"run sync"| Sources
  Sources --> Snippets
  Snippets -->|"table links"| Assets
  Admins -->|"promote to draft"| Pages
  Curators -->|"review and publish"| Pages
  Agents -->|"search, read, create drafts"| MCP
  MCP --> Snippets
  MCP --> Pages
  Admins -->|"export"| Export
  Export --> Pages
```

Tag reads return direct tags only. Domain membership includes tags on the enclosing schema or catalog.

## Quickstart

The demo runs a server, a UI bridge and a web app. Run these commands from `examples/knowledge-demo`. You need a JDK, Rust with cargo, Bun, uv and buf (the UI code generation and the bridge build run buf). If your network needs a Maven mirror for the server build, set `MAVEN_PROXY_URL`; the README's build section describes it.

```sh
./run_demo.sh up
./run_demo.sh showcase
```

`up` builds and starts the server on port 8080, the UI bridge on 8081 and the web app on 5173. It loads a retail catalog, `acme.sales`. The first run takes a while. Use `up --server-only` to skip the UI bridge and web app (Rust and Bun are then not needed).

`showcase` loads a larger catalog, `acme_enterprise`, with five domains, glossary snippets and curated pages. It needs a running server. Run it again without harm.

To turn on authorization, run `./run_demo.sh up --auth` instead of `up`. It creates an analyst who can read `orders` and `customers` but not `refunds`, and writes the analyst's token to `.data/analyst.token`. Run `./run_demo.sh reset` before you switch between the two modes.

On an authorization-enabled server, set `UC_TOKEN` to the admin's token for `showcase`, `generate`, `typed-pages-ui`, `ontology`, `derive-ontology`, `sync` and `export`. Read the admin token from the server's home directory:

```sh
UC_TOKEN="$(cd .data/home && ../../../../bin/uc-admin-token)"
export UC_TOKEN
./run_demo.sh showcase
```

Open the UI at http://localhost:5173. On an authorization-enabled server, sign in with the analyst's token or the admin's token.

### Connect an agent to the MCP endpoint

The endpoint is `http://localhost:8080/api/2.1/unity-catalog/mcp/ontology`. It speaks MCP over Streamable HTTP, with JSON-RPC 2.0 and `application/json` responses. Send the caller's bearer token in the `Authorization` header. A generic client configuration looks like this:

```json
{
  "mcpServers": {
    "ontology": {
      "type": "http",
      "url": "http://localhost:8080/api/2.1/unity-catalog/mcp/ontology",
      "headers": {
        "Authorization": "Bearer <token from the UC_TOKEN environment variable>"
      }
    }
  }
}
```

Keep the token out of files you commit. Your client may need the token value filled in from `$UC_TOKEN` at start-up. With authorization off, the default demo server, no token is needed and the `Authorization` header is ignored.

### Sync a Markdown folder

The `ai/knowledge` package provides the `uc-knowledge` command. Install it with `uv sync --all-extras` in `ai/knowledge`. Then run:

```sh
uc-knowledge sync markdown_folder \
  --create-source "Acme wiki" \
  --option root=./wiki \
  --option base_url=https://wiki.acme.example \
  --uri http://localhost:8080
```

Pass `--source sources/<id>` in place of `--create-source` to sync to a source that already exists. Add `--dry-run` to print the snippets' IDs and titles without sending them. The token comes from `UC_TOKEN` or `--token`. Options are repeatable with `--option key=value`. `markdown_folder` takes `root` (required), `base_url` and `backtick_tables` (`true` by default). List the installed connectors with `uc-knowledge connectors list`.

## UI tour

The Knowledge navigation has Domains, Pages and Search. Metastore admins also see Snippets and Sources.

### Domains

![The domains list](../assets/images/ontology/domains.png)

The Domains list shows each domain. Create a domain from here. The tag key defaults to the domain ID and can be changed before you create the domain.

### Domain members

![A domain's members](../assets/images/ontology/domain-members.png)

The Assets tab lists the assets that carry the domain's tag key. Tagged schemas expand to their tables. The Pages tab lists the domain's pages.

![Tagging a schema adds its tables to the domain](../assets/images/ontology/tag-schema-members.gif)

### Domain graph

![Selecting Customer in the domain graph, following Places, and previewing the related Order class](../assets/images/ontology/graph-browse.gif)

Select the Customer class node to see its details, follow the Places relationship edge to its page, then select the destination class, Order, to preview its details. Browsing the graph does not change its assets or pages.

### Page editor

![The page editor](../assets/images/ontology/page-editor.png)

Edit the title, synonyms, body and asset links of a page. Any signed-in user can create a draft they own. Publishing needs domain curation rights.

### Typed pages

![Typed pages, with a class and its properties](../assets/images/ontology/typed-pages.png)

A typed page is a `CLASS`, `PROPERTY` or `RELATIONSHIP`. A class page lists its properties and relationships. A property maps to a table column, and a relationship has an origin class, a destination class and a cardinality. The page type is fixed when the page is created.

![Creating Shipment and Warehouse classes, adding a Tracking number property and a Ships from relationship, then viewing the domain graph](../assets/images/ontology/typed-pages-build.gif)

### Drafts

![The drafts view](../assets/images/ontology/drafts.png)

The Pages link opens the drafts view, which lists pages in `DRAFT` state. Curators review drafts here and publish them.

### Snippets (admin)

![Admin snippets, filtered to a source](../assets/images/ontology/snippets-admin.png)

Admins filter snippets by source, domain and table. The detail panel shows the body, asset links, domains and provenance. Promote a snippet to a draft page from this view.

### Sources (admin)

![Admin knowledge sources](../assets/images/ontology/sources.png)

Each source shows its latest sync run, with the counts for each outcome.

### Table knowledge

![The Knowledge tab on a table](../assets/images/ontology/table-knowledge.png)

A table's Knowledge tab lists the published pages linked to the table. The API has no reverse filter from a table to its pages, so the panel checks ten pages at a time. Select "Check more pages" to continue the scan.

### Promote a snippet

![Promoting a snippet to a draft page](../assets/images/ontology/promote-publish.gif)

Promote a snippet to a draft page, then publish the draft.

## API at a glance

Paths are relative to `/api/2.1/unity-catalog`. The full definitions are in [api/all.yaml](../../api/all.yaml). The "Who may call" column comes from the server's authorization annotations.

| Method | Path | Who may call |
|---|---|---|
| PUT | `/catalogs/{full_name}/tags/{tag_key}` (also `schemas`, `tables`, `functions`) | Metastore admin, or the owner of the asset, or `APPLY_TAG` on it |
| DELETE | `/catalogs/{full_name}/tags/{tag_key}` (also `schemas`, `tables`, `functions`) | Same as PUT |
| GET | `/catalogs/{full_name}/tags` (also `schemas`, `tables`, `functions`) | Anyone who can read the asset |
| GET | `/tags` | Any caller; results limited to assets the caller can read |
| POST | `/domains` | Metastore admin, or `CREATE_DOMAIN` on the metastore |
| GET | `/domains`, `/domains/{domain_id}` | Any caller; draft domains only to metastore admins |
| PATCH, DELETE | `/domains/{domain_id}` | Metastore admin, or `MANAGE` on the domain |
| POST | `/knowledge/pages` | Any caller. A published page, or one owned by someone else, needs `MODIFY` or `MANAGE` on the domain |
| GET | `/knowledge/pages`, `/knowledge/pages/{page_id}` | Any caller, limited by the read rule for pages |
| PATCH, DELETE | `/knowledge/pages/{page_id}` | The owner of a draft they own, to keep it a draft. Anyone else needs `MODIFY` or `MANAGE` on the domain |
| POST, DELETE | `/knowledge/pages/{page_id}/asset-link-categories/{category}/asset-links[/{link_id}]` | Same rule as editing the page |
| GET | `/knowledge/pages/{page_id}/asset-link-categories/{category}/asset-links[/{link_id}]` | Anyone who can read the page |
| POST | `/knowledge/sources` | Metastore admin |
| GET | `/knowledge/sources`, `/knowledge/sources/{source_id}` | Metastore admin |
| PATCH, DELETE | `/knowledge/sources/{source_id}` | Metastore admin |
| POST | `/knowledge/sources/{source_id}/runs` | Metastore admin |
| POST | `/knowledge/sources/{source_id}/merge` | Metastore admin |
| POST | `/knowledge/sources/{source_id}/runs/{run_id}/finish` | Metastore admin |
| GET | `/knowledge/snippets` | Metastore admin |
| GET | `/knowledge/snippets/{snippet_id}` | Metastore admin |
| GET | `/knowledge/export?format=TURTLE` | Metastore admin |
| POST | `/mcp/ontology` | Any authenticated caller; each tool runs as the caller |
| GET, DELETE | `/mcp/ontology` | Returns 405. The endpoint has no SSE stream and no sessions |

A metastore admin is the owner of the metastore. With authorization off, every call is allowed.

The MCP endpoint is not in `api/all.yaml`. Its contract is in this page and in the server's `mcp` package.

## MCP tools

All five tools run as the caller. Each one returns `structuredContent` and the same JSON as a text block. A failed tool call returns a result with `isError: true` and a text message.

| Tool | Parameters | Returns |
|---|---|---|
| `ontology_search` | `search_query` (required, at most 1000 characters); `user_question` (optional, at most 2000, does not affect ranking); `max_results` (1 to 10, default 5) | `results`, ranked across the snippets and pages the caller can read. Each result has `kind` (`snippet` or `page`), `id`, `title`, `rank` and `domains`. A snippet adds `body`, `synonyms`, `source` and `links`. A page adds `description`, `synonyms`, `state` and `page_type`, but not its body. `partial` is true when the candidate cap cut the search short. Every term must match. Send 1 to 3 keywords (the key nouns, not a sentence). When nothing matches, the result carries a `hint` to retry with fewer or broader keywords. |
| `ontology_get_asset_info` | `asset_type` (`catalog`, `schema`, `table` or `knowledge_page`); `asset_id`; `page_offset` (0 to 10000, default 0); `page_size` (1 to 100, default 50) | For a page: `name`, `display_name`, `description`, `synonyms`, `body`, `state`, `page_type`, typed fields, `domain`, `owner_ids` and `asset_links` (each with `asset_scope_id`, the metastore ID). For a table: `full_name`, `table_type`, `comment`, `columns` (`name`, `type`, `comment`), `tags` (`tag_key`, `tag_value`) and `domains`. For a catalog or schema: `comment`, `tags`, `domains` and a page of `children`, with `next_page_offset` or `truncated`. Snippets are not readable here. |
| `ontology_create_page` | `title` (required, 1 to 200 UTF-16 code units); `content` (required, Markdown, at most 1 MiB); `domain` (required); `description` (at most 4096 UTF-16 code units); `synonyms` (at most 50, each 1 to 200); `linked_assets` (at most 20; `asset_type` `table`, `url` or `page`; `asset_id`; `category` `RELATED_ASSETS` by default or `SOURCE`); `request_id` (a UUID v4, for retries) | `name`, `display_name`, `state` (always `DRAFT`), `domain` and `asset_link_errors`. Link errors are reported per link. The tool never publishes. |
| `ontology_submit_feedback` | `user_question`, `search_query`, `citations` (at most 50, each with `id`, `kind`, `rank`, optional `usefulness_score` from 0 to 1 and optional `category`), `feedback` (at most 50, each with `id`, `kind`, `rating` `positive` or `negative`, and `reason` of at most 2000 characters), and `outcome` (a free string of 1 to 200 characters) | `{"accepted": true}`. The server validates the input and writes one log line on the logger `io.unitycatalog.server.mcp.feedback`. Nothing is stored. |
| `ontology_list_domains` | `page_token` (optional); `page_size` (1 to 100, default 50) | `domains`, each with `name`, `tag_key`, `subtitle` and `description`, and `next_page_token`. Lists only the domains the caller can see. |

Protocol behavior:

- `initialize` answers with protocol version `2025-06-18` or `2025-03-26` when the client asks for one of them. Otherwise it answers with `2025-06-18`.
- Requests without an `id` (notifications) return `202` with no body.
- A parse error, an invalid request or a JSON-RPC batch returns HTTP 400 with `-32700` or `-32600`.
- An unknown method returns `-32601`. Invalid parameters return `-32602`, with a message naming the field and its limit (for example `Invalid params: max_results must be an integer from 1 to 10`); `error.data` repeats the detail.
- GET and DELETE return 405 (there is no SSE stream).
- The server is stateless and issues no `Mcp-Session-Id`.
- A request with an `Origin` header is accepted only from a loopback origin (`localhost`, `127.0.0.0/8` or `[::1]`) and is otherwise refused with 403. Clients that don't send `Origin`, such as CLI and server-side agents, are unaffected.

Example `tools/call` request:

```json
{
  "jsonrpc": "2.0",
  "id": 1,
  "method": "tools/call",
  "params": {
    "name": "ontology_search",
    "arguments": {
      "search_query": "net revenue",
      "max_results": 2
    }
  }
}
```

The result from the demo stack, trimmed to two of the snippet's table links:

```json
{
  "jsonrpc": "2.0",
  "id": 1,
  "result": {
    "structuredContent": {
      "results": [
        {
          "kind": "snippet",
          "id": "snippets/8d582a35-4b77-42f2-bcd2-ebda9613b127",
          "title": "Net invoiced revenue",
          "rank": 1,
          "domains": ["domains/customers", "domains/revenue", "domains/supply-chain"],
          "body": "Net invoiced revenue is invoice amounts due, less refunds on the same orders. Invoices in VOID status are excluded before the subtraction.",
          "synonyms": [],
          "source": "Acme enterprise wiki",
          "links": [
            {"category": "RELATED_ASSETS", "asset_type": "ASSET_TYPE_UC_TABLE", "asset_id": "acme_enterprise.sales.invoices"},
            {"category": "RELATED_ASSETS", "asset_type": "ASSET_TYPE_UC_TABLE", "asset_id": "acme_enterprise.sales.returns"},
            {"category": "SOURCE", "asset_type": "ASSET_TYPE_EXTERNAL_URL", "asset_id": "https://wiki.acme-enterprise.example/metrics/net-invoiced-revenue"}
          ]
        }
      ],
      "partial": false
    },
    "content": [
      {"type": "text", "text": "{\"results\":[...],\"partial\":false}"}
    ]
  }
}
```

The same results come back twice: as `structuredContent`, and as JSON text in `content` for clients that read only text. This search returned one result, although the call allowed two.

## Writing a connector

A connector turns a source document into `SnippetItem`s, and the framework syncs them. Read [CONTRIBUTING-connectors.md](../../ai/knowledge/CONTRIBUTING-connectors.md) for the steps: write, test and register. Start from the copyable template in `ai/knowledge/connectors/template.py`. The two built-in connectors are `markdown_folder`, which emits one snippet per Markdown section plus one for each document's preamble, and `csv_glossary`, which emits one snippet per CSV row with `term`, `definition`, `synonyms` and `tables` columns. Test a connector without a server by using the in-memory fake in `unitycatalog.knowledge.testing`.

## Authorization

- **Tags.** Writing a tag needs `APPLY_TAG` on the asset, ownership of it, or a metastore admin. Reads return direct tags only.
- **Domains.** Creating a domain needs `CREATE_DOMAIN` on the metastore, or a metastore admin. Changing or deleting a domain needs `MANAGE` on it, or a metastore admin. Any caller can read domains, and only metastore admins see draft domains.
- **Pages.** Any signed-in user can create a draft they own. Publishing, unpublishing, assigning another owner, or changing someone else's page needs `MODIFY` or `MANAGE` on the domain. Readers see published pages. Drafts are visible to their owner and to the domain's curators.
- **Snippets and sources.** Sources, source runs, snippet reads and the export need a metastore admin.
- **MCP.** Every tool runs as the caller, so the caller's grants decide what it sees. A snippet with table links is readable only when the caller can read every linked table. A snippet with no table links is readable by any signed-in user.

With authorization off, every call is allowed.

## Known limitations

- Verified on H2 only. The PostgreSQL and MySQL schema-effect files for migrations V33 and later are missing, so the server refuses to start on those databases.
- No subdomains. Domains are flat.
- Draft domains are visible only to metastore admins, not to all of the domain's MANAGE holders.
- No function links. Page links and snippet links accept tables, account pages and external URLs. Function tags still work.
- Domain membership covers catalogs, schemas, tables (views and metric views included) and functions. Volumes and registered models can't carry tags and aren't members, though the Assets tab lists them under an expanded tagged schema.
- The MCP feedback tool only logs. Nothing is stored.
- Tag reads return direct tags only, so a table does not list its schema's tags.
- The domain count is capped by `server.domains.max-count`, which defaults to 100.
- The table Knowledge panel checks pages in batches of ten, because there is no reverse filter from a table to its pages.
- The page list takes a `filter` parameter holding a filter expression, for example `filter=page_type = "CLASS"` (URL-encode the expression in a query string). The expression supports `domain`, `state` and `page_type`, plus the typed-field terms `applies_to`, `origin` and `destination`, joined with AND.
- Sync brings in snippets only. Pages come from the Pages API, the RDF import and ontology derivation.
- The domain graph is read-only.
- The UI doesn't edit or delete domains, and doesn't remove page links. Use the API for those (PATCH and DELETE /domains/{domain_id}, and DELETE on a page's asset link).
- The OKF and Apache Ossie converters are not built.

## Next steps

- Governed tags, which are out of scope for this branch. The governed-tags code lives on its own branch.
- Subdomains.
- Function links for pages, mappings and snippets.
- Persisted MCP feedback, in place of the log line.
- The OKF and Apache Ossie converters.
