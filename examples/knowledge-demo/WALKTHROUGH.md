# Knowledge demo walkthrough

This walkthrough runs the demo in order. Run every command from `examples/knowledge-demo`. The [demo README](README.md) lists every command, and the [ontology page](../../docs/usage/ontology.md) explains the concepts.

## 1. Start the stack

```sh
./run_demo.sh up
```

The script starts the server, the UI bridge and the web app. It loads the `acme.sales` catalog, with the tables `customers`, `orders` and `refunds`. It creates two domains. *finance* tags the whole `acme.sales` schema, and *marketing* tags only `acme.sales.customers`.

List the domains from the server:

```sh
curl -s http://localhost:8080/api/2.1/unity-catalog/domains
```

The response lists *finance* and *marketing*.

## 2. Sync the wiki and search it

```sh
./run_demo.sh sync
```

The sync writes the 15 Markdown files of the demo wiki into a source called *Acme wiki*. None of the files has a `##` section, so each file becomes one snippet. The output is `CREATED 15`. A second run reports `UNCHANGED 15`.

One of the 15 snippets is *Net revenue*, from `wiki/metrics/net-revenue.md`.

Each MCP call is a JSON-RPC request. List the endpoint's tools with curl:

```sh
curl -s http://localhost:8080/api/2.1/unity-catalog/mcp/ontology \
  -H "Content-Type: application/json" \
  -d '{"jsonrpc": "2.0", "id": 1, "method": "tools/list"}'
```

The response lists five tools: `ontology_search`, `ontology_get_asset_info`, `ontology_list_domains`, `ontology_create_page` and `ontology_submit_feedback`.

Search for the same term:

```sh
curl -s http://localhost:8080/api/2.1/unity-catalog/mcp/ontology \
  -H "Content-Type: application/json" \
  -d '{"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {"name": "ontology_search", "arguments": {"search_query": "net revenue", "max_results": 3}}}'
```

The results include the *Net revenue* snippet, with its body and its links. Other wiki files match too, so the list has more than one entry.

## 3. Load the showcase

```sh
./run_demo.sh showcase
```

The command loads the `acme_enterprise` catalog, which has 30 tables. It also loads five more domains (*revenue*, *customers*, *operations*, *people* and *supply-chain*), a glossary, wiki snippets and curated pages. It is safe to run again.

Listing the domains again now returns seven.

## 4. Import the sample ontology

```sh
./run_demo.sh ontology
```

The script runs a dry run, then imports `ontology/acme-enterprise.ttl` into *customers* and publishes it. The import creates 16 pages: five classes, five properties, five relationships and the *Churn* page. Running it again leaves all 16 unchanged. The import report lists anything it skips.

The *Test account* property maps to the `is_test` column of `acme_enterprise.sales.customers`. The *Churn* page's body excludes test accounts.

Search for churn over MCP:

```sh
curl -s http://localhost:8080/api/2.1/unity-catalog/mcp/ontology \
  -H "Content-Type: application/json" \
  -d '{"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {"name": "ontology_search", "arguments": {"search_query": "churn", "max_results": 3}}}'
```

The results include the *Churn* page.

## 5. Generate snippets and derive pages

These two commands are optional.

```sh
./run_demo.sh generate
```

The generator reads the comments, views and metric views of `acme_fixture`, and writes them as snippets into that catalog's own source. Running it again returns `UNCHANGED` for every item. The generator refuses `acme`.

```sh
./run_demo.sh derive-ontology --catalog acme_enterprise --domain revenue --dry-run
```

This reads the tables and columns of `acme_enterprise` and plans typed pages for them. `--dry-run` writes nothing.

## 6. Export the ontology

```sh
./run_demo.sh export --format turtle
```

The command writes the domains and pages to `.data/export.ttl`.

## 7. Try authorization

Run this step last, because `reset` deletes the data from the steps above.

```sh
./run_demo.sh reset
./run_demo.sh up --auth
```

The script creates `analyst@acme.example` and writes its token to `.data/analyst.token`. The analyst can read `acme.sales.orders` and `acme.sales.customers`, but not `acme.sales.refunds`. Ask for the refunds table with the analyst's token:

```sh
curl -s http://localhost:8080/api/2.1/unity-catalog/mcp/ontology \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer $(cat .data/analyst.token)" \
  -d '{"jsonrpc": "2.0", "id": 4, "method": "tools/call", "params": {"name": "ontology_get_asset_info", "arguments": {"asset_type": "table", "asset_id": "acme.sales.refunds"}}}'
```

The tool result has `isError` set to `true` and reads "Not found or not readable: table acme.sales.refunds". The same request for `acme.sales.orders` returns the table.

## 8. Stop the stack

```sh
./run_demo.sh down
./run_demo.sh reset
```

`down` stops the server, the UI bridge and the web app, and keeps the data. `reset` stops them too, then deletes `.data`, including `export.ttl`. Copy any file you want to keep before you run `reset`.
