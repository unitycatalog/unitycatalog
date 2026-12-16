# Knowledge demo

This folder runs the ontology on your machine. The demo starts a Unity Catalog server, a UI bridge and a web app. It loads sample catalogs, a sample wiki and a sample ontology, and gives you commands to sync, search, import and export them. The concepts are explained in the [ontology page](../../docs/usage/ontology.md). For a guided run, follow the [walkthrough](WALKTHROUGH.md).

## Folder contents

- `run_demo.sh`: the entry point for every command in this document.
- `data/`: generators for the sample retail and showcase catalogs, and the showcase glossary.
- `wiki/`: 15 Markdown files, the sample wiki that `sync` loads.
- `ontology/`: `acme-enterprise.ttl`, the sample ontology that `ontology` imports.
- `setup/`: scripts that load catalogs, domains, the wiki and pages into a running server, and a helper that signs the analyst's token.
- `eval/`: the eval, which asks an LLM agent the questions in `questions.toml` and scores its answers.
- `tests/`: unit tests for the demo scripts, and the acceptance tests in `tests/acceptance`.

## Prerequisites

- A JDK, for building the server with sbt.
- Rust with cargo, and Bun, for the UI bridge and the web app. `up --server-only` does not need them.
- uv, for the Python environment in `ai/knowledge`.
- buf, which the web app's code generation runs.
- `MAVEN_PROXY_URL`, if your network needs a Maven mirror for the server build. The [repository README](../../README.md) describes it.

## Ports and data directory

- The server listens on port 8080 (`UC_PORT`), the UI bridge on 8081 (`UI_BRIDGE_PORT`) and the web app on 5173 (`UI_WEB_PORT`). Change a port when another program already uses it.
- The demo keeps its state in `examples/knowledge-demo/.data`. Set `UC_DEMO_DATA_DIR` to use another directory. The server's home is `.data/home`. The wiki copy, the MCP configs, the analyst token and the export are also in `.data`. `reset` deletes the whole directory.

## Authorization

By default the server runs without authorization, so every call is allowed. `./run_demo.sh up --auth` turns authorization on. It creates `analyst@acme.example`, who can read `acme.sales.orders` and `acme.sales.customers` but not `acme.sales.refunds`. The analyst's token is written to `.data/analyst.token`, and `eval` uses it.

The data remembers the mode it was created with. `up` refuses to start data from the other mode, so run `reset` before you switch.

With authorization on, the commands that change data need the admin's token. Set it from `examples/knowledge-demo`:

```sh
UC_TOKEN="$(cd .data/home && ../../../../bin/uc-admin-token)"
export UC_TOKEN
```

The commands that need it are `showcase`, `generate`, `typed-pages-ui`, `ontology`, `derive-ontology`, `sync` and `export`.

## Commands

| Command | What it does |
|---|---|
| `up [--auth] [--server-only]` | Starts the server, the UI bridge and the web app, and loads the `acme.sales` catalog with the *finance* and *marketing* domains. `--auth` turns on authorization. `--server-only` skips the UI. |
| `down` | Stops the server, the UI bridge and the web app. Keeps the data. |
| `reset` | Runs `down`, then deletes `.data`. |
| `load` | Generates the retail data and loads it into the catalog. `up` runs it for you. |
| `sync [--root DIR] [--force]` | Syncs the wiki into the *Acme wiki* source. The default folder is the copy in `.data/wiki`. `--force` finishes the run even when the fail-safe would refuse it. |
| `showcase` | Loads the `acme_enterprise` catalog (30 tables), five more domains, the glossary, wiki snippets and curated pages. Safe to run again. |
| `generate [--catalog NAME]` | Generates snippets from a catalog's comments, views and metric views into that catalog's own source. The default catalog is `acme_fixture`. Refuses `acme`. |
| `typed-pages-ui` | Loads the *ontology-demo* domain, with typed pages over the `acme_enterprise` tables. Run `showcase` first. |
| `derive-ontology --catalog NAME [args]` | Derives classes, properties and relationships from a catalog's tables and columns, and imports them as typed pages. Takes `--schema`, `--domain`, `--dry-run`, `--publish` and `--emit-ttl PATH`. Refuses `acme`. |
| `ontology` | Runs a dry run, then imports `ontology/acme-enterprise.ttl` into *customers* and publishes it. Run `showcase` first. |
| `eval <arm> [args]` | Asks the demo questions to an LLM agent. `arm` is `baseline`, `knowledge` or `knowledge-nohint`. Other arguments go to `eval/run_eval.py`. |
| `export [--format turtle] [--filter EXPR]` | Writes domains and pages to `.data/export.ttl`. `--filter` takes an expression on `domain` or `page_type`. |
| `test <group>` | Runs the acceptance tests for `knowledge-loop`, `domains-pages-ui`, `authorization`, `ontology` or `all`. |

## Choosing the eval agent

`eval` passes its arguments to `eval/run_eval.py`. Its `--backend` option picks the agent:

- `claude-cli`, the default, runs the `claude` command-line tool.
- `anthropic` calls the Anthropic API with the `anthropic` package, which the `anthropic` extra installs. The package reads its key from the environment.
- `gold` and `scripted` need no model. `gold` answers with the expected SQL for each question, and `scripted --replies FILE` runs the SQL in a TOML file. Use them to check the scorer.

For example:

```sh
./run_demo.sh eval knowledge --backend anthropic
```

In every run, the agent gets a read-only SQL tool that runs DuckDB over the catalog. `eval/questions.toml` holds eight questions, and each one has an expected answer that the eval computes at run time. The model receives the question text, not the expected SQL.

`showcase` adds pages and snippets that the eval's agent could find through search. The eval therefore refuses to run while showcase data is loaded. Pass `--allow-showcase` to run it anyway.
