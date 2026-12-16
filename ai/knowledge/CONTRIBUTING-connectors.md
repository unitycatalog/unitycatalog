# Contributing a knowledge connector

A connector turns content you already have — a wiki export, a glossary file, a
catalog's own metadata — into knowledge snippets, and publishes them to one
knowledge source in Unity Catalog. This guide covers writing one, testing it,
registering it and running it.

## The contract

A connector is a subclass of `unitycatalog.knowledge.connectors.Connector` with
two class attributes and one method:

- `name`: the value users type on the command line, `snake_case`;
- `description`: one line, printed by `uc-knowledge connectors list`;
- `items()`: returns (or yields) `SnippetItem` values, in a stable order.

`SnippetItem` mirrors the merge item's `snippet` fields:

| Field | Rules |
|---|---|
| `external_id` | required. Your stable key for the snippet, at most 512 UTF-16 code units, unique within one sync. |
| `display_name` | required, 1-200 UTF-16 code units. |
| `body` | optional Markdown, at most 32 KiB. Put any SQL in fenced code blocks, for example ` ```sql `. |
| `synonyms` | optional, at most 50, each 1-200 UTF-16 code units. |
| `asset_links` | optional, 0-50 links (see below). |
| `source_update_time` | optional RFC 3339 UTC time (the framework's `rfc3339_utc` helps). |

Construct your connector from the command line's `--option key=value` strings
with a `from_options(**options)` classmethod. The base class provides one that
accepts no options; override it when yours takes `root`, `path`, and so on.
Raise `ValueError` with an actionable message for a missing or bad option —
the CLI prints it and exits 2.

## Stable external IDs and source_update_time

`external_id` names the same content across runs. A run replaces the stored
snippet with the new content, leaves identical content alone, and drops stored
snippets the run does not resend — so an external_id derived from something
volatile (a timestamp, a row position) makes every run rewrite and drop
records. Derive it from the content's own stable identity: the file path, the
term, the table's full name.

`source_update_time` is when the content changed upstream. The server answers
`STALE` for an item whose time is older than the stored one, which protects
against an older export overwriting a newer one. When your source has no
per-item time, the file's modification time (through `rfc3339_utc`) is an
honest fallback; leave it `None` when even that would mislead.

## Asset links

Each link is a dict with `category`, `asset_type` and `asset_id`:

- `category`: `SOURCE` for what the content was extracted from (a document
  URL), `RELATED_ASSETS` for what it describes or names. Either asset type may
  pair with either category.
- `asset_type`: `ASSET_TYPE_UC_TABLE` or `ASSET_TYPE_EXTERNAL_URL`. Functions
  cannot be linked.
- `asset_id`: for UC tables, the **full name** (`catalog.schema.table`) — the
  server resolves it and stores the current full name; for URLs, an absolute
  http(s) URL.

Omit `asset_scope_id`: the server fills in the metastore ID. A snippet may
link no assets at all.

## What the bundled `markdown_folder` reads

A Markdown document's TOML front matter (between `+++` lines) may carry:

- `title` (or the older `headline`): the document's display name, falling
  back to its first `# ` heading, then its file name;
- `tables`: UC table full names, linked on every snippet of the document;
- `synonyms` and `updated`, as above;
- a `[sql]` table or string: the expression renders into the document's title
  snippet as a fenced ` ```sql ` block, with the alias as a lead-in when there
  is one;
- a `[join]` table (`left`, `right`, `keys`, `cardinality`, and an explicit
  `condition` or `on`): renders as a one-line join description plus the join
  SQL in the title snippet when the join has a condition; a join without one
  is recorded on the connector's `skipped` list.

Any other front-matter key is ignored, so a wiki export may carry whatever it
carries. Backticked three-part names in a snippet's text link as tables (a
name whose parts are all numbers does not; `backtick_tables=false` turns the
reading off), and a `base_url` option adds the document's URL as a SOURCE
link.

## Testing

`unitycatalog.knowledge.testing.FakeKnowledgeServer` is the source and sync
API in memory, on `httpx.MockTransport`, so your tests need no server:

```python
from unitycatalog.knowledge.connectors.framework import sync
from unitycatalog.knowledge.testing import FakeKnowledgeServer


def test_my_connector_publishes(tmp_path, MyConnector):
    (tmp_path / "lines.txt").write_text("First\nSecond\nThird\n")
    fake = FakeKnowledgeServer()
    client = fake.client()
    source = client.create_source("My content")["name"]
    summary = sync(client, source, MyConnector(root=tmp_path))
    assert summary.counts["CREATED"] == 3
```

`MyConnector` above is your connector, built as the template shows (the
walkthrough test in `tests/test_contributing_walkthrough.py` runs this very
block against a template-based connector, so the example cannot drift from
the code).

The fake implements the S5 shapes: sources CRUD, runs (a new run supersedes
the running one), merge with the per-item outcomes, the per-run counts and the
fail-safe finish, and it rejects malformed items the way the API does. Its
`error_queue` answers the next merges with a server error (for retry tests;
status `0` is a transport error, and a fourth element gives response headers,
such as `Retry-After`), its `not_attempt_calls` answers the next merges with
NOT_ATTEMPTED for every item (the server stopped at its time budget; those
items count as not sent), and `outcome_overrides` forces an item's outcome.
Its `sources`, `runs`, `merges`, `requests` and `source_snippets()` attributes
are there for assertions.

`sync` checks every external_id for duplicates before starting the run, merges
in batches of at most the source's `max_merge_items` (and 8 MiB of JSON per
request), retries transient errors — transport errors, 429 and 5xx, honoring a
server-provided `Retry-After` up to 30 s, else 0.5 s x 2^n — and re-sends
items the server answers NOT_ATTEMPTED, with backoff while a merge makes no
progress (each sleep at most 30 s, 300 s in total); an item still not
attempted after the retry bound — counted within one no-progress streak, so a
slow server that keeps making progress never fails — raises
`NotAttemptedError` with the run left unfinished, so the source's records
survive it. A run that merged no items is not finished without `--force`, and
finish is refused the same way by a fail-safe refusal — a 400 whose message
starts `Finishing would drop`, or a run ended FAILED_SAFE (`--force` skips the
check). An item finally answered `FAILED` is counted and reported in
`summary.failures`; the exit code of `uc-knowledge sync` is 1 when any item
failed.

The CLI and the generator build their client with `max_retries=1`, so the
framework is the only retry layer; if you pass your own client, do the same or
a persistent 503 makes `max_retries` squared requests. Calls outside `sync`
can use the framework's `transient` helper for the same retry policy — the
CLI's source creation and the generator's catalog reads do.

## Registering

Add your connector to the `unitycatalog.knowledge.connectors` entry-point
group in `pyproject.toml`:

```toml
[project.entry-points."unitycatalog.knowledge.connectors"]
my_connector = "my_package.my_module:MyConnector"
```

Then `uc-knowledge connectors list` shows it and
`uc-knowledge sync my_connector --source sources/<id>` runs it. You can also
create the source in the same command with `--create-source "<display name>"`,
and pass connector options with `--option key=value` (repeatable).

## Security and hygiene

- **No secrets in code.** Tokens, cookies and passwords belong in the
  environment (`UC_TOKEN` is read by the CLI), never in connector sources,
  options or tests.
- Don't fetch remote content during `items()` unless your connector is
  explicitly a remote one; a connector that reads credentials or private
  material should take its input as a local file path.
- No vendor or product names in code, descriptions or error messages.

## A connector to copy

`connectors/template.py` (next to this file) is a complete, commented
connector with its test. Copy it as a starting point.
