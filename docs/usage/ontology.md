# Ontology

An agent answers a business question with whatever context it can find. That context is usually spread across Jira tickets, Slack and Teams threads, slide decks, wikis and data catalogs. The agent rarely sees most of it, so it guesses. Ask two agents how many customers churned last month and one may count test accounts while the other leaves them out. Only one of them matches what the business means.

The rule that settles the question usually exists. It sits in a wiki the agent never opened, or in a glossary that nobody linked to the table it is asking about.

![Browsing the demo's ontology-demo domain graph and a class page, opening the domain's pages, and viewing a snippet](../assets/images/ontology/ontology-tour.gif)

## What the ontology is

The ontology is a context layer for agents and people. The Unity Catalog server stores it, governs it and serves it over MCP. It holds what a term means, which rule applies, how two things relate, and where the data behind them lives. The knowledge does not have to be about Unity Catalog assets (catalogs, schemas, tables and functions). A travel policy, the definition of churn for a warehouse outside Unity Catalog, or a link to a dashboard in another tool all belong here. Linking knowledge to a table is optional.

The ontology has two layers of knowledge, and domains group both of them:

- **Pages form the modeled knowledge layer, the gold layer.** A page is curated, governed knowledge: an authoritative definition of one business concept, such as a term, an entity, an acronym or a rule. Curators review it before it is published.
- **Snippets form the learned knowledge layer, the bronze layer.** A snippet is bite-sized knowledge that a sync brings in from a wiki, a glossary or a folder of Markdown files. It has a shorter lifecycle than a page. Nobody curates or edits a snippet, and each sync replaces the snippets from its source.

Knowledge moves from the learned layer into the modeled layer by promotion. Today an admin promotes a snippet by hand, as [How knowledge flows](#how-knowledge-flows) describes. More ways to promote knowledge, including automatic promotion, are planned.

## Concepts

### Domains

A domain is a business area, such as *finance*, *marketing* or *customers*, and it acts as the knowledge container for that area. A domain has an ID and a tag key. You can choose the ID, a lowercase name such as `finance`, or let the server assign one. A subtitle, description, icon and draft flag are optional. Domains are flat, so there are no subdomains. Every page belongs to exactly one domain.

A domain can also collect assets. An asset belongs to a domain when it carries a tag whose key matches the domain's tag key. The tag's value does not matter, and a tag on a schema counts for every table in it. A table can belong to several domains.

The demo tags the whole `acme.sales` schema with the *finance* tag key, so every table in it is in finance. It tags only the `acme.sales.customers` table with *marketing*, so that one table is in both domains.

### Pages

A page is a governed, authoritative definition of a business concept. It has a title, a description, a Markdown body, and optional synonyms (other names for the same thing) and owners. Its state is `DRAFT` or `PUBLISHED`. A new page is a draft until a curator publishes it. A page with no type is a default page.

Anyone who is signed in can write a draft they own. A curator, meaning anyone with `MODIFY` or `MANAGE` on the domain, reviews drafts and publishes them.

The demo's *Churn* page is a published default page in the *customers* domain. Its body reads "Measured on the first of each month against the last order date; test accounts are excluded." Its synonym is *attrition*.

### Typed pages

Typed pages describe how the business is put together, in the shape that formal ontologies use: classes, properties and relationships. That shape lets the ontology support open ontology formats. RDF and OWL import and export work today, and Ossie and OKF are planned. There are three kinds of typed page, and each has fields the others don't.

- **Class.** A kind of thing, such as Customer or Order. A class can map to the table that holds its rows.
- **Property.** A fact about a class. *Test account* is a boolean property of Customer that maps to the `is_test` column of `acme_enterprise.sales.customers`.
- **Relationship.** A link between two classes, with a cardinality. *placed by* runs from Order to Customer and is `MANY_TO_ONE`: many orders can belong to one customer, but each order has one customer.

![The customers domain graph](../assets/images/ontology/customers-graph.png)

Every domain can be viewed as a graph of its classes, properties, relationships, pages and tables. This one is the demo's *customers* domain.

### Snippets

A snippet is a short piece of knowledge that a connector reads from a source. A connector is a small Python class that turns one kind of source, such as a wiki export or a glossary file, into snippets. A snippet has a title, a body, optional synonyms and links to tables or URLs. It also records where it came from and when the source last changed it.

A sync replaces everything that a source sent before, and an item the source no longer sends is removed. Each sync is checked before it finishes. If one sync would remove more than 10 of a source's snippets and more than 75% of them, the server refuses to finish and removes nothing. An admin who has checked the change can rerun the sync with `--force`. The 75% share is a server setting, listed under [Learn more](#learn-more).

The demo wiki has a file, `data-quality/amounts-in-cents.md`, with the front matter `headline = "Amounts in cents"` and the tables `acme.sales.orders` and `acme.sales.refunds`. Its body says that every amount column holds integer cents and must be divided by 100 to report dollars. The connector turns it into one snippet linked to both tables.

## How access works

Access depends on the object, and the rules are these:

- **Domains.** Anyone can read a domain, except that a draft domain is visible only to metastore admins. Creating a domain needs `CREATE DOMAIN` on the metastore, or the admin role. Changing or deleting one needs `MANAGE` on it.
- **Pages.** A published page can be read by any signed-in user who can see its domain. A draft is visible to its owner, to the domain's curators and to metastore admins, and admins can read every page. A page's read rule depends only on its domain and its state.
- **Links on a page.** Each link is filtered for the reader. A link to a table is hidden from a reader who cannot read that table. A link to another page follows that page's read rule. A link to a URL always shows. Pages are not filtered by tables when you list or open them. Only their links and column mappings are. [Search](#agents-and-mcp) can omit a page.
- **Snippets.** Only metastore admins can list or read snippets directly. Through MCP search, a snippet shows only to a caller who can read every table it links. A snippet with no table links shows to any signed-in user.
- **Sources, syncs and export.** These need a metastore admin.
- **Agents.** Every MCP tool runs as the caller. No tool changes or publishes an existing page.

With authorization off, every call is allowed. For the permission behind each endpoint, see the operation descriptions in [api/all.yaml](../../api/all.yaml).

## How knowledge flows

```mermaid
flowchart LR
  W["Wiki, glossary or Markdown folder"] -->|connector and sync| S["Snippets: learned layer"]
  S -->|promote| D["Draft page"]
  F["RDF or OWL file"] -->|import| D
  D -->|curator publishes| P["Published page: modeled layer"]
  P -->|export| T["Turtle, with OWL for typed pages"]
  S -->|search| A["Agents and readers"]
  P -->|search and read| A
```

Knowledge starts in a source, which a connector reads. The sync stores the result as snippets, in the learned layer. An admin can promote a useful snippet to a draft page, which starts with the snippet's content and links. A curator reviews the draft and publishes it, and the published page becomes the authoritative answer in the modeled layer. Automatic promotion from the learned layer to the modeled layer is planned.

Formal ontologies go straight into the modeled layer. `uc-knowledge-import-rdf` imports an RDF or OWL file as pages, and the export writes domains and pages back out as Turtle, with OWL for typed pages. Ossie and OKF support is planned.

Agents search both layers, and they are asked to prefer a published page when a snippet says something different.

## Agents and MCP

Agents connect over MCP, the Model Context Protocol, at one endpoint:

```
http://localhost:8080/api/2.1/unity-catalog/mcp/ontology
```

The endpoint uses Streamable HTTP, the MCP transport in which the client sends each JSON-RPC 2.0 message as an HTTP POST and reads an `application/json` response. Send the user's token in an `Authorization: Bearer` header. A client that supports HTTP servers can be configured like this:

```json
{
  "mcpServers": {
    "ontology": {
      "type": "http",
      "url": "http://localhost:8080/api/2.1/unity-catalog/mcp/ontology",
      "headers": {
        "Authorization": "Bearer <your token>"
      }
    }
  }
}
```

The endpoint offers five tools:

| Tool | What it does |
|---|---|
| `ontology_search` | Finds pages and snippets by keyword, for the caller |
| `ontology_get_asset_info` | Reads a Unity Catalog asset: a table with its columns, or a catalog or schema with its children, tags and domains. It also returns a page's full body and links |
| `ontology_create_page` | Saves a draft page for a curator to review. It never publishes |
| `ontology_submit_feedback` | Records which results helped. The server logs it and stores nothing |
| `ontology_list_domains` | Lists the domains the caller can see |

A `tools/list` request returns each tool's parameters. The tool descriptions ask agents to prefer published pages when sources disagree, to cite what they use, and to send feedback once.

`ontology_search` returns at most `max_results` pages and snippets together, 5 by default and 10 at most. `partial` is a separate signal: `true` means that the search reached the server's limit on matching pages or on matching snippets, so it may have missed some. `partial` stays `false` when only `max_results` shortens the list, so a list with `max_results` entries may still leave out matches. The limit is `server.knowledge.search-candidate-cap` in [Server configuration](../server/configuration.md).

When `partial` is `true`, keep two things in mind:

- **The best match can be missing.** The server cuts each kind to the limit in record ID order, before it ranks the matches.
- **The list can be short or empty even when readable matches exist.** Unreadable snippets can use up slots. So can pages that stop matching after search removes terms from hidden tables or columns. The server checks permission to open the page itself before applying the limit.

More specific keywords can bring the matches under the limit.

Table permissions do not hide an otherwise visible page when the caller lists or opens it. In search, a page is omitted if any keyword matches only the name of a linked table or mapped column that the caller cannot see. This can happen even when `partial` is `false`.

## A worked agent session

Suppose a user asks an agent, "How many customers churned last month?" With the demo loaded, the agent can work like this:

1. **Search.** It calls `ontology_search` with `churn`. The *Churn* page comes back, with its description.
2. **Read.** It calls `ontology_get_asset_info` on the page. The body adds that test accounts are excluded.
3. **Check the model.** It searches for `test account` and finds the property that maps to `is_test`. Then it calls `ontology_get_asset_info` on the customers table to see its columns.
4. **Find the join.** It searches for `orders customers` and gets the join snippet. Searches take one to three keywords, and every keyword must match.
5. **Query.** It writes SQL that leaves out test accounts and runs it with its own SQL tool.
6. **Report back.** It calls `ontology_submit_feedback` once.
7. **Save a rule.** If the user explains a rule the ontology lacks, it saves a draft with `ontology_create_page`, and a curator reviews it.

Here is a real result from the demo for another search, `net revenue`, trimmed. The body is cut after its first sentence, the SQL example is left out, and the link list keeps only the orders table and the SOURCE link:

```json
{"kind": "snippet", "title": "Net revenue", "rank": 1,
 "domains": ["domains/finance", "domains/marketing"],
 "body": "Net revenue for a period is the sum of `orders.amount` over `COMPLETED` orders placed in the period by non-test customers, minus all refunds on those orders, divided by 100 (USD). ...",
 "links": [
   {"category": "RELATED_ASSETS", "asset_type": "ASSET_TYPE_UC_TABLE", "asset_id": "acme.sales.orders"},
   {"category": "SOURCE", "asset_type": "ASSET_TYPE_EXTERNAL_URL", "asset_id": "https://wiki.acme.example/metrics/net-revenue"}
 ]}
```

The body excludes test accounts and divides cents by 100, the same rule as the *Amounts in cents* snippet.

## Try it

The demo needs a JDK, Rust with cargo, Bun, uv and buf. With `up --server-only`, Rust and Bun are not needed. If your network needs a Maven mirror for the server build, set `MAVEN_PROXY_URL`, as the repository README describes. Run these commands from `examples/knowledge-demo`, in order:

```sh
./run_demo.sh up
./run_demo.sh sync
./run_demo.sh showcase
./run_demo.sh ontology
```

- `up` starts the server on port 8080, the UI bridge on 8081 and the web app on 5173. The first `up` compiles the server, so it is the slowest run. It loads a small catalog, `acme.sales`, and creates the *finance* and *marketing* domains.
- `sync` loads the demo wiki into a source called *Acme wiki*.
- `showcase` loads a larger catalog, `acme_enterprise`, with more domains, snippets and curated pages.
- `ontology` imports `ontology/acme-enterprise.ttl`, a Turtle file (a text format for linked data), into the *customers* domain and publishes it. It adds five classes, such as Customer, Order and Product, with their properties and relationships, and the *Churn* page.
- `typed-pages-ui`, after `showcase`, adds the invented *ontology-demo* domain, with typed pages over the `acme_enterprise` tables.

The web app at http://localhost:5173 lets you explore domains, pages and each domain's graph, and lets metastore admins review snippets and sources.

To try authorization, run `./run_demo.sh reset`, then `./run_demo.sh up --auth`. This creates an analyst who can read `orders` and `customers` but not `refunds`, and writes the analyst's token to `.data/analyst.token`. Set the admin's token for admin commands such as `sync`, `showcase` and `ontology`, and send it as a bearer token:

```sh
UC_TOKEN="$(cd .data/home && ../../../../bin/uc-admin-token)"
curl -s http://localhost:8080/api/2.1/unity-catalog/domains -H "Authorization: Bearer $UC_TOKEN"
```

Every command, its options and the eval that compares agents with and without the ontology are in the [demo README](../../examples/knowledge-demo/README.md). The [walkthrough](../../examples/knowledge-demo/WALKTHROUGH.md) goes through the same steps in order.

## Bringing in knowledge

You can load the demo wiki with `./run_demo.sh sync`. To sync a folder of your own, install the `uc-knowledge` command with `uv sync --all-extras` in `ai/knowledge` (it lands in `ai/knowledge/.venv/bin`), then run:

```sh
uc-knowledge sync markdown_folder \
  --create-source "Team wiki" \
  --option root=./team-wiki \
  --option base_url=https://wiki.example.com \
  --uri http://localhost:8080
```

Each `##` section of a Markdown file becomes one snippet, and a file with no sections becomes one snippet. TOML front matter between `+++` lines can set a title, the tables a file is about, and synonyms. `base_url` makes each snippet link back to its page. Set `UC_TOKEN` to the admin's token when authorization is on. The built-in connectors are `markdown_folder` and `csv_glossary`, which reads one snippet per row of a glossary CSV. Write your own by copying `ai/knowledge/connectors/template.py`; the [connector guide](../../ai/knowledge/CONTRIBUTING-connectors.md) walks through it.

To import a formal ontology, `uc-knowledge-import-rdf --file F [--domain D] [--dry-run] [--publish]` reads Turtle, N-Triples, RDF/XML or JSON-LD into pages. OWL classes and properties become typed pages, and SKOS concepts become default pages. New pages are drafts unless you pass `--publish`. To export domains and pages, a metastore admin calls `GET /knowledge/export?format=TURTLE`.

## FAQ

**Do I need Unity Catalog tables to use the ontology?** No. Pages and snippets stand on their own, and a travel policy needs no table. Table links add context and help an agent find the data behind a concept.

**Can a table permission hide a page?** Not when you list or open it. A table a reader cannot see only hides the link to that table and its column mappings. The page stays visible. [Search](#agents-and-mcp) can omit the page if a keyword matches only through that table.

**Can an agent publish a page?** No. An agent can save a draft, and a curator decides whether to publish it.

**What happens when the wiki drops a page?** The next sync removes its snippet, unless that sync would remove too many snippets at once. The rule is in [Snippets](#snippets).

**Can I edit a snippet?** No. Change the source and sync again, or promote the snippet to a draft page and edit that page.

## Learn more

| Topic | Where |
|---|---|
| Running the demo, every command and the eval | [Demo README](../../examples/knowledge-demo/README.md), [walkthrough](../../examples/knowledge-demo/WALKTHROUGH.md) |
| The Python package and its commands | [ai/knowledge README](../../ai/knowledge/README.md) |
| Writing a connector | [Connector guide](../../ai/knowledge/CONTRIBUTING-connectors.md) |
| Every REST operation, with its permissions | [api/all.yaml](../../api/all.yaml) |
| Server settings, such as `server.knowledge.fail-safe-share` and `server.knowledge.search-candidate-cap` | [Server configuration](../server/configuration.md) |
