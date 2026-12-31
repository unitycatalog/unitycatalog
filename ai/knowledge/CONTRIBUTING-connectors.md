# Writing a knowledge connector

A connector reads a source and turns its content into snippets. The source might be a wiki export, a glossary file or a catalog's own metadata. A sync publishes the snippets to a knowledge source in Unity Catalog. Snippets form the ontology's learned knowledge layer, its bronze layer. Nobody curates or edits a snippet, and each sync replaces the snippets from its source. Knowledge in a snippet can be promoted into the modeled layer of pages. The [ontology page](../../docs/usage/ontology.md) explains how snippets relate to pages.

This guide covers how to write a connector, test it, register it and run it. To start quickly, copy `connectors/template.py`, in the `connectors/` folder of this directory. It is a working connector with its own test.

## The connector

A connector is a subclass of `unitycatalog.knowledge.connectors.Connector`. It has two class attributes and one method:

- `name` is the value you type on the command line. Use `snake_case`.
- `description` is one line, which `uc-knowledge connectors list` prints.
- `items()` returns or yields `SnippetItem` values, in a stable order.

The base class provides `from_options(**options)`. The CLI calls it with the `--option key=value` pairs. The base version accepts no options, so override it when your connector takes some. For a missing or bad option, raise `ValueError` with a message that says what to pass. The CLI prints the message and exits with status 2.

## Snippet items

A `SnippetItem` holds the content of one snippet. Its fields, in order, are these:

| Field | Rules |
|---|---|
| `external_id` | Required. Your stable key for the snippet. At most 512 UTF-16 code units, and unique within one sync. |
| `display_name` | Required, 1 to 200 UTF-16 code units. The snippet's title. |
| `body` | Optional Markdown, at most 32 KiB. Put any SQL in fenced code blocks, such as ` ```sql `. |
| `synonyms` | Optional, at most 50, each 1 to 200 UTF-16 code units. |
| `asset_links` | Optional, 0 to 50 links. See [Asset links](#asset-links). |
| `source_update_time` | Optional RFC 3339 UTC time. `rfc3339_utc` emits whole seconds. To preserve milliseconds, use `moment.astimezone(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")` with a timezone-aware `moment`. |

The framework sends each item as a merge item. `external_id` and `source_update_time` sit at the top of the item, and the other fields sit under `snippet`. A field left as `None` is not sent.

## External IDs

`external_id` names the same content across runs. A sync replaces the stored snippet when the content changes, leaves it alone when the content is the same, and drops any stored snippet that the run does not send.

Build the ID from the content's own identity: the file path, the glossary term or the table's full name. An ID made from a timestamp or a row position changes between runs. Every run then rewrites the snippets and drops the old ones.

`source_update_time` is the time the content changed upstream. The server answers `STALE` for an item strictly older than the stored snippet, so an old export cannot overwrite a newer one; see [Test a decision that changes across sessions](#test-a-decision-that-changes-across-sessions). When the source has no per-item time, the file's modification time, converted with `rfc3339_utc`, is a reasonable fallback. Leave the field `None` when even that would mislead.

## Asset links

Each link is a dictionary with three keys: `category`, `asset_type` and `asset_id`.

- `category` is `SOURCE` for the place the content came from, such as a document URL. It is `RELATED_ASSETS` for the assets the content describes or names. Either asset type can use either category.
- `asset_type` is `ASSET_TYPE_UC_TABLE` or `ASSET_TYPE_EXTERNAL_URL`. Functions cannot be linked.
- `asset_id` is the full name of a table, such as `catalog.schema.table`. The server resolves the name and stores the current one. For a URL, use an absolute http or https address.

Leave out `asset_scope_id`, because the server fills in the metastore ID. A snippet can link no assets at all.

A table link also decides who can see the snippet. Unlike a page, a snippet with table links is hidden from callers who can't read those tables. Link the tables that the content depends on. Do not link tables just because the content mentions them.

## What the bundled `markdown_folder` reads

The bundled `markdown_folder` connector shows the conventions in practice. Each `.md` file under the root is a document. Its TOML front matter, between `+++` lines, can set these keys:

- `title` (or `headline`), for the document's display name.
- `tables`, which are linked as RELATED_ASSETS on every snippet of the document.
- `synonyms` and `updated`.
- `[sql]` and `[join]` tables, which render SQL into the document's title snippet.

Other front-matter keys are ignored. Each `##` section becomes one snippet, and any text before the first section, if there is any, becomes one more snippet. A file with no sections becomes one snippet. Backticked three-part table names in a snippet's text become links, unless `backtick_tables=false` is set. The `base_url` option adds a SOURCE link to each document.

## How a sync runs

`sync` runs in three steps:

1. It checks the items before it sends anything. Duplicate external IDs are refused, and an empty run is refused unless you force it.
2. It asks the server for the source's `max_merge_items`, starts a run, and merges the items in batches. The server answers each item with one outcome.
3. It finishes the run. Finishing replaces the source's earlier output, so the snippets the run did not send are removed.

The outcomes are these:

- `CREATED`: a new snippet.
- `UNCHANGED`: the same content as the stored snippet.
- `REPLACED`: new content for an existing external ID.
- `STALE`: an item strictly older than the stored snippet, which the server kept as it was; see [Test a decision that changes across sessions](#test-a-decision-that-changes-across-sessions).
- `NOT_ATTEMPTED`: the server did not reach the item. This is not a final outcome. The framework sends the item again.
- `FAILED`: the server rejected the item. The summary lists it with its message, and the CLI exits with status 1.

## Replace semantics and the safety check

Finishing a run removes every snippet of the source that the run did not send. Two checks stop a run that sends far less than before, such as a run made from a broken export:

- A run that merged no items is refused. Finishing it would remove every snippet the source holds.
- A finish is refused when it would remove more than 10 of the source's snippets and more than 75% of them. The run ends as `FAILED_SAFE`, and nothing is removed. The share is set by `server.knowledge.fail-safe-share`, described in the [server configuration](../../docs/server/configuration.md).

The `--force` option on `uc-knowledge sync`, or `force=True` in `sync`, skips both checks. The finish then removes everything the run did not send.

## Merge limits and NOT_ATTEMPTED retries

- A batch holds at most the source's `max_merge_items`, which the server reports.
- Transient errors, such as a dropped connection or a 5xx answer, are retried with backoff.
- An item that stays `NOT_ATTEMPTED` for too long makes `sync` raise `NotAttemptedError`. The run is then left unfinished, so the source keeps its snippets, and the next sync sends those items again.
- The CLI and the generator build their clients with `max_retries=1`, so the framework is the only layer that retries. Build your own client the same way.

The exact limits and backoff rules are in `src/unitycatalog/knowledge/connectors/framework.py`.

## Testing

`unitycatalog.knowledge.testing.FakeKnowledgeServer` runs the source and sync API in memory, so a test needs no server. Its `client()` method returns a `KnowledgeClient` that talks to the fake. This is the testing example:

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

The test takes your connector class as an argument. `tests/test_contributing_walkthrough.py` runs this block as written, so the example stays in step with the code.

The fake follows the server's API. It rejects malformed items the way the server does, and it supports the cases that a connector's tests usually need:

- `error_queue` makes the next merges answer with a server error. A status of `0` is a transport error. A fourth element gives response headers, such as `Retry-After`.
- `not_attempt_calls` makes the next merges answer `NOT_ATTEMPTED` for every item, as if the server had stopped at its time budget.
- `outcome_overrides` forces the outcome of an item.
- `sources`, `runs`, `merges`, `requests` and `source_snippets()` let a test check what was stored and sent.

### Test a decision that changes across sessions

Suppose one session records a churn rule and a later session revises it. Use the
rule's stable key for `external_id` and put the revision reference in the body.
Use the time of the decision as `source_update_time`. The server only marks an
update `STALE` when both the stored snippet and the incoming item have a
`source_update_time` and the incoming timestamp is strictly older; if either
timestamp is missing or both are equal, identical content returns `UNCHANGED`
and changed content returns `REPLACED` (note that `rfc3339_utc` drops
fractional seconds, so same-second decisions can tie). Using the export time
instead would let a late replay of the first session overwrite the revision.

This example syncs a source that holds two rules, `churn` and `renewal`.
A stale check only protects keys present in the input. If you replay only
`churn`, finishing the sync removes `renewal` (unless the
[safety check](#replace-semantics-and-the-safety-check) stops the run) even
when the server keeps the stored `churn` snippet. Send the current full
snapshot on every run, including unchanged rules. An older export can still
drop rules added since then or restore rules deleted since then (both keys
survive below only because the key set didn't change, and the final partial
replay shows what not to send).

```python
from unitycatalog.knowledge.connectors.framework import Connector, SnippetItem, sync
from unitycatalog.knowledge.testing import FakeKnowledgeServer


class DecisionSnapshot(Connector):
    name = "decision_snapshot"
    description = "Reviewed decisions from a complete project snapshot"

    def __init__(self, rows):
        self.rows = rows

    def items(self):
        for key, rule, reference, decided_at in self.rows:
            yield SnippetItem(
                external_id=key,
                display_name=key,
                body=f"{rule}\n\nEvidence: {reference}",
                source_update_time=decided_at,
            )


def test_decision_replay():
    fake = FakeKnowledgeServer()
    client = fake.client()
    source = client.create_source("Retention decisions")["name"]
    first = ("churn", "Include trials.", "review-7", "2026-03-01T12:00:00Z")
    revised = ("churn", "Exclude trials.", "review-9", "2026-03-02T12:00:00Z")
    other = ("renewal", "Count extensions.", "review-8", "2026-03-01T12:00:00Z")

    def publish(*rows):
        return sync(client, source, DecisionSnapshot(rows)).counts

    assert publish(first, other)["CREATED"] == 2
    assert publish(revised, other)["REPLACED"] == 1
    assert publish(revised, other)["UNCHANGED"] == 2
    assert publish(first, other)["STALE"] == 1
    stored = fake.source_snippets(source)
    assert set(stored) == {"churn", "renewal"}
    assert stored["churn"]["snippet"]["body"] == "Exclude trials.\n\nEvidence: review-9"

    # What not to send: this partial replay drops one key, below the safety check's limit.
    assert publish(first)["STALE"] == 1
    assert set(fake.source_snippets(source)) == {"churn"}
```

## Registering

Add the connector to the `unitycatalog.knowledge.connectors` entry-point group in `pyproject.toml`:

```toml
[project.entry-points."unitycatalog.knowledge.connectors"]
my_connector = "my_package.my_module:MyConnector"
```

Install your package in the environment that runs `uc-knowledge`, because the command reads entry points from installed package metadata. Then:

- `uc-knowledge connectors list` shows your connector.
- `uc-knowledge sync my_connector --source sources/<id>` syncs it into a source that already exists.
- `uc-knowledge sync my_connector --create-source "<display name>"` creates the source in the same command.

Pass connector options with `--option key=value`. You can repeat the option.

## Conventions

- **No secrets in code.** Tokens, cookies and passwords belong in the environment. The CLI reads `UC_TOKEN`. Keep credentials out of connector code, options and tests.
- **Local input.** Do not fetch remote content in `items()`, unless the connector exists to read a remote system. A connector that reads credentials or private material should take a local file path.
- **No vendor or product names** in code, descriptions or error messages.

## Starting from the template

`connectors/template.py` is a complete connector with a test. It is not part of the package. It reads a text file and makes one snippet for each line. To write your own:

1. Copy the file into your package, then rename the class and its `name`.
2. Change `items()` to read your content.
3. Replace the line-number IDs with a key from the content. A sync breaks when lines move, which is the problem that [External IDs](#external-ids) describes.
4. Adapt the test at the bottom of the file.
5. Register the connector, as described in [Registering](#registering).
