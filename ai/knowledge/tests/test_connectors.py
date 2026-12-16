"""Tests for the connector framework: sync, discovery, and the uc-knowledge CLI."""

import httpx
import pytest

from unitycatalog.knowledge import cli
from unitycatalog.knowledge.client import KnowledgeClient
from unitycatalog.knowledge.connectors import (
    Connector,
    FailedSafeError,
    NotAttemptedError,
    SnippetItem,
    iter_connectors,
    load_connector,
    sync,
)
from unitycatalog.knowledge.connectors.csv_glossary import CsvGlossaryConnector
from unitycatalog.knowledge.connectors.markdown_folder import MarkdownFolderConnector
from unitycatalog.knowledge.errors import KnowledgeApiError
from unitycatalog.knowledge.testing import FakeKnowledgeServer


class Fixed(Connector):
    """A connector over a fixed list of items."""

    name = "fixed"
    description = "fixed items, for tests"

    def __init__(self, items):
        self.items_list = items

    def items(self):
        return self.items_list


def snippets(count, body="text"):
    return [SnippetItem(f"t{i}", f"Item {i}", body=f"{body} {i}") for i in range(count)]


def names(count):
    return Fixed(snippets(count))


def fresh(max_merge_items=100):
    fake = FakeKnowledgeServer(max_merge_items=max_merge_items)
    client = fake.client(max_retries=1)  # the framework retries, not the client
    source = client.create_source("Test")["name"]
    return fake, client, source


# Batching (max_merge_items, batch_size, bytes).


def test_batches_are_capped_at_the_sources_max_merge_items():
    fake, client, source = fresh(max_merge_items=3)
    summary = sync(client, source, names(7))
    assert [len(batch) for batch in fake.merges] == [3, 3, 1]
    assert summary.counts["CREATED"] == 7
    assert summary.counts["UNCHANGED"] == 0
    assert summary.failures == []
    assert summary.source == source
    assert summary.run["state"] == "FINISHED"


def test_batch_size_caps_below_max_merge_items():
    fake, client, source = fresh(max_merge_items=100)
    sync(client, source, names(5), batch_size=2)
    assert [len(batch) for batch in fake.merges] == [2, 2, 1]


def test_batch_size_above_max_merge_items_is_capped_by_it():
    fake, client, source = fresh(max_merge_items=3)
    sync(client, source, names(7), batch_size=500)
    assert [len(batch) for batch in fake.merges] == [3, 3, 1]


def test_batches_are_capped_by_bytes():
    fake, client, source = fresh()
    wide = [SnippetItem(f"t{i}", "Item", body="x" * 4096) for i in range(5)]
    sync(client, source, Fixed(wide), max_batch_bytes=8 * 1024)
    assert [len(batch) for batch in fake.merges] == [1, 1, 1, 1, 1]
    # A cap that fits two items fits two.
    fake, client, source = fresh()
    sync(client, source, Fixed(wide), max_batch_bytes=9 * 1024)
    assert [len(batch) for batch in fake.merges] == [2, 2, 1]


# Transient errors and backoff.


def test_retries_transient_errors_with_backoff():
    fake, client, source = fresh()
    fake.error_queue = [(503, "UNAVAILABLE"), (503, "UNAVAILABLE")]
    sleeps = []
    summary = sync(client, source, names(2), sleep=sleeps.append)
    assert summary.counts["CREATED"] == 2
    assert sleeps == [0.5, 1.0]
    assert len(fake.merges) == 1


def test_retries_transport_errors_with_backoff():
    fake, client, source = fresh()
    fake.error_queue = [(0, "TRANSPORT")]
    sleeps = []
    summary = sync(client, source, names(2), sleep=sleeps.append)
    assert summary.counts["CREATED"] == 2
    assert sleeps == [0.5]


def test_retries_429_with_the_servers_retry_after_capped():
    fake, client, source = fresh()
    fake.error_queue = [(429, "RESOURCE_EXHAUSTED", {"Retry-After": "120"})]
    sleeps = []
    assert sync(client, source, names(1), sleep=sleeps.append).counts["CREATED"] == 1
    assert sleeps == [30.0]  # capped, not 120
    fake, client, source = fresh()
    fake.error_queue = [(429, "RESOURCE_EXHAUSTED", {"Retry-After": "2"})]
    sleeps = []
    assert sync(client, source, names(1), sleep=sleeps.append).counts["CREATED"] == 1
    assert sleeps == [2.0]
    # A Retry-After that is not a number falls back to the exponential backoff.
    fake, client, source = fresh()
    fake.error_queue = [(429, "RESOURCE_EXHAUSTED", {"Retry-After": "soon"})]
    sleeps = []
    assert sync(client, source, names(1), sleep=sleeps.append).counts["CREATED"] == 1
    assert sleeps == [0.5]


def test_a_4xx_is_not_retried():
    fake, client, source = fresh()
    fake.error_queue = [(400, "INVALID_ARGUMENT")]
    sleeps = []
    with pytest.raises(KnowledgeApiError):
        sync(client, source, names(2), sleep=sleeps.append)
    assert sleeps == []
    assert fake.merges == []
    # The run is left unfinished.
    assert [run["state"] for run in fake.runs.values()] == ["RUNNING"]


def test_retries_stop_after_max_retries():
    fake, client, source = fresh()
    fake.error_queue = [(503, "UNAVAILABLE")] * 3
    sleeps = []
    with pytest.raises(KnowledgeApiError):
        sync(client, source, names(2), max_retries=2, sleep=sleeps.append)
    assert sleeps == [0.5]


def test_the_cli_builds_the_client_with_one_retry_layer(monkeypatch):
    """The CLI's client leaves retrying to the framework, so a persistent 503
    makes max_retries requests, not max_retries squared."""
    seen = {}

    def factory(uri, token, max_retries):
        seen["max_retries"] = max_retries
        raise AssertionError("reached only to inspect the construction")

    monkeypatch.setattr(cli, "KnowledgeClient", factory)
    try:
        cli.main(["sync", "csv_glossary", "--source", "sources/s1", "--option", "path=x"])
    except AssertionError:
        pass
    assert seen["max_retries"] == 1


# NOT_ATTEMPTED: re-sent, and the stored snippet survives (C1).


def test_not_attempted_items_are_resent_until_they_succeed():
    fake, client, source = fresh()
    sync(client, source, names(3))
    fake.not_attempt_calls = 1  # the server's time budget stops the next merge
    sleeps = []
    summary = sync(client, source, names(3), sleep=sleeps.append)
    assert summary.counts["UNCHANGED"] == 3
    assert summary.failures == []
    # Nothing was dropped at the second finish: the re-send covered every item.
    assert sorted(fake.source_snippets(source)) == ["t0", "t1", "t2"]
    assert summary.run["state"] == "FINISHED"


def test_a_stored_snippet_survives_a_not_attempted_merge_and_a_resend():
    fake, client, source = fresh()
    sync(client, source, names(1))
    run_id = client.start_run(source)["run_id"]
    fake.not_attempt_calls = 1
    client.merge(source, run_id, [SnippetItem("t0", "Item 0").to_merge_item()])
    # The NOT_ATTEMPTED item was not sent: it does not protect t0 at finish.
    client.merge(source, run_id, [SnippetItem("t0", "Item 0").to_merge_item()])
    assert client.finish_run(source, run_id)["state"] == "FINISHED"
    assert sorted(fake.source_snippets(source)) == ["t0"]
    # But a finish right after the NOT_ATTEMPTED merge would have dropped it.
    run_id = client.start_run(source)["run_id"]
    fake.not_attempt_calls = 1
    client.merge(source, run_id, [SnippetItem("t0", "Item 0").to_merge_item()])
    finished = client.finish_run(source, run_id, force=True)
    assert finished["dropped_count"] == 1
    assert fake.source_snippets(source) == {}


def test_not_attempted_items_back_off_when_no_merge_makes_progress():
    fake, client, source = fresh()
    fake.not_attempt_calls = 3
    sleeps = []
    with pytest.raises(NotAttemptedError, match="t0"):
        sync(client, source, names(1), max_retries=3, sleep=sleeps.append)
    assert sleeps == [0.5, 1.0]  # one sleep per no-progress merge, escalating
    assert [run["state"] for run in fake.runs.values()] == ["RUNNING"]
    assert fake.merges  # the items were sent, just never attempted


def test_failures_are_counted_and_reported():
    fake, client, source = fresh()
    fake.outcome_overrides = {"t1": "FAILED"}
    summary = sync(client, source, names(3))
    assert summary.counts["CREATED"] == 2
    assert summary.counts["FAILED"] == 1
    assert summary.failures == [("t1", "INVALID_ARGUMENT forced FAILED by the test kit")]


def test_a_result_with_no_outcome_counts_as_failed():
    """A server result with no outcome field reads as FAILED, with its message."""

    class NoOutcomeClient:
        """Serves one source whose merge results carry no outcome."""

        def get_source(self, source):
            return {"name": source, "max_merge_items": 10}

        def start_run(self, source):
            return {"run_id": "1"}

        def merge(self, source, run_id, items):
            return [
                {"external_id": item["external_id"], "message": "no outcome given"}
                for item in items
            ]

        def finish_run(self, source, run_id, force=False):
            return {"run_id": run_id, "state": "FINISHED"}

    summary = sync(NoOutcomeClient(), "sources/s1", names(2))
    assert summary.counts["FAILED"] == 2
    assert summary.failures == [("t0", "no outcome given"), ("t1", "no outcome given")]


# The fail-safe at finish.


def many(count):
    return Fixed([SnippetItem(f"t{i}", f"Item {i}") for i in range(count)])


def test_a_fail_safe_refusal_raises_failed_safe_error():
    """The server's form: a 400 FAILED_PRECONDITION whose message starts with
    'Finishing would drop', with the run left FAILED_SAFE."""
    fake, client, source = fresh()
    sync(client, source, many(20))
    with pytest.raises(FailedSafeError) as error:
        sync(client, source, many(1))
    assert error.value.message == "Finishing would drop 19 of 20 records"
    assert fake.runs["2"]["state"] == "FAILED_SAFE"
    assert len(fake.source_snippets(source)) == 20  # nothing was dropped


def test_a_fail_safe_run_state_also_raises_failed_safe_error(monkeypatch):
    """The yaml's form: a 200 reply whose run ended FAILED_SAFE. Accepted as a
    fallback, in case the server changes to it."""
    fake, client, source = fresh()
    monkeypatch.setattr(
        client,
        "finish_run",
        lambda source, run_id, force=False: {
            "run_id": run_id,
            "state": "FAILED_SAFE",
            "dropped_count": 19,
        },
    )
    with pytest.raises(FailedSafeError) as error:
        sync(client, source, many(20))
    assert "Finishing would drop 19 records" in error.value.message


def test_a_fail_safe_finish_error_that_is_not_a_refusal_stays_an_api_error(monkeypatch):
    fake, client, source = fresh()
    monkeypatch.setattr(
        client,
        "finish_run",
        lambda source, run_id, force=False: (_ for _ in ()).throw(
            KnowledgeApiError(400, "FAILED_PRECONDITION", "run expired")
        ),
    )
    with pytest.raises(KnowledgeApiError) as error:
        sync(client, source, many(1))
    assert not isinstance(error.value, FailedSafeError)


def test_sync_passes_force_to_finish():
    fake, client, source = fresh()
    sync(client, source, many(20))
    summary = sync(client, source, many(1), force=True)
    assert summary.run["state"] == "FINISHED"
    assert summary.run["dropped_count"] == 19
    assert sorted(fake.source_snippets(source)) == ["t0"]


def test_a_run_that_merged_nothing_is_not_finished_without_force():
    fake, client, source = fresh()
    sync(client, source, many(3))
    with pytest.raises(FailedSafeError, match="merged no items"):
        sync(client, source, Fixed([]))
    # No run was started, and the source's records survive.
    assert [run["state"] for run in fake.runs.values()] == ["FINISHED"]
    assert len(fake.source_snippets(source)) == 3
    summary = sync(client, source, Fixed([]), force=True)
    assert summary.run["state"] == "FINISHED"
    assert fake.source_snippets(source) == {}


def test_a_run_that_ends_in_another_state_is_an_api_error(monkeypatch):
    fake, client, source = fresh()
    monkeypatch.setattr(
        client,
        "finish_run",
        lambda source, run_id, force=False: {"run_id": run_id, "state": "EXPIRED"},
    )
    with pytest.raises(KnowledgeApiError, match="run 1 ended EXPIRED"):
        sync(client, source, names(1))


# Duplicates.


def test_duplicate_external_ids_are_refused_before_the_run_starts():
    fake, client, source = fresh(max_merge_items=2)
    duplicated = Fixed(snippets(3) + [SnippetItem("t1", "Again")])
    with pytest.raises(ValueError, match="Duplicate external_id: t1"):
        sync(client, source, duplicated)
    # No run was started: the duplicate sits in a later batch.
    assert fake.runs == {} and fake.merges == []


def test_argument_validation():
    fake, client, source = fresh()
    with pytest.raises(ValueError, match="max_retries"):
        sync(client, source, names(1), max_retries=0)
    with pytest.raises(ValueError, match="batch_size"):
        sync(client, source, names(1), batch_size=0)


def test_snippet_item_omits_optional_fields():
    bare = SnippetItem("t1", "A name").to_merge_item()
    assert bare == {"external_id": "t1", "snippet": {"display_name": "A name"}}
    full = SnippetItem(
        "t2",
        "B name",
        body="text",
        synonyms=["b"],
        asset_links=[
            {"category": "SOURCE", "asset_type": "ASSET_TYPE_UC_TABLE", "asset_id": "c.s.t"}
        ],
        source_update_time="2027-01-01T00:00:00Z",
    ).to_merge_item()
    assert full == {
        "external_id": "t2",
        "source_update_time": "2027-01-01T00:00:00Z",
        "snippet": {
            "display_name": "B name",
            "body": "text",
            "synonyms": ["b"],
            "asset_links": [
                {"category": "SOURCE", "asset_type": "ASSET_TYPE_UC_TABLE", "asset_id": "c.s.t"}
            ],
        },
    }


def test_clip_utf16_falls_on_a_character_boundary():
    """A supplementary character is two UTF-16 units; clipping must not cut
    between its surrogates (ported from the deleted wiki-connector tests)."""
    from unitycatalog.knowledge.connectors.framework import clip_utf16

    text = "a" * 98 + "\U0001f600" * 10  # 98 units of 'a', then 2-unit emoji
    clipped = clip_utf16(text, 99)
    assert len(clipped.encode("utf-16-le")) // 2 == 99
    assert clipped.endswith("…")
    # No lone surrogate: the clipped text round-trips.
    assert clipped.encode("utf-16-le").decode("utf-16-le") == clipped


# Discovery.


def test_the_builtin_connectors_are_registered():
    registered = dict(iter_connectors())
    assert registered == {
        "csv_glossary": CsvGlossaryConnector,
        "markdown_folder": MarkdownFolderConnector,
    }


def test_the_removed_markdown_wiki_shim_is_gone():
    """The removed compatibility shim is neither shipped nor discoverable."""
    import importlib

    with pytest.raises(ModuleNotFoundError):
        importlib.import_module("unitycatalog.knowledge.connectors.markdown_wiki")
    assert [name for name, _ in iter_connectors()] == [
        "csv_glossary",
        "markdown_folder",
    ]


def test_load_connector_and_the_default_from_options():
    assert load_connector("csv_glossary") is CsvGlossaryConnector
    with pytest.raises(ValueError, match="unknown connector: nope"):
        load_connector("nope")

    class NoOptions(Connector):
        name = "none"
        description = "no options"

        def items(self):
            return []

    assert isinstance(NoOptions.from_options(), NoOptions)
    with pytest.raises(ValueError, match="takes no options"):
        NoOptions.from_options(root=".")


def test_connectors_list_reports_a_connector_that_fails_to_load(monkeypatch, capsys):
    import unitycatalog.knowledge.connectors.framework as framework

    class FakePoint:
        """An entry point: broken ones raise on load."""

        def __init__(self, name, error=None, cls=None):
            self.name, self._error, self._cls = name, error, cls

        def load(self):
            if self._error is not None:
                raise self._error
            return self._cls

    points = [
        FakePoint("broken", error=ImportError("no module named gone")),
        FakePoint("csv_glossary", cls=CsvGlossaryConnector),
    ]
    monkeypatch.setattr(
        framework,
        "entry_points",
        lambda **kwargs: [p for p in points if "name" not in kwargs or p.name == kwargs["name"]],
    )
    assert cli.main(["connectors", "list"]) == 0
    captured = capsys.readouterr()
    assert "error: connector broken failed to load: no module named gone" in captured.err
    assert captured.out == f"csv_glossary\t{CsvGlossaryConnector.description}\n"


# The CLI.


def run_cli(argv, monkeypatch, fake=None):
    if fake is not None:
        monkeypatch.setattr(
            cli,
            "KnowledgeClient",
            lambda uri, token, max_retries=1: fake.client(max_retries=1),
        )
    return cli.main(argv)


def write_wiki(folder, count=1):
    (folder / "rules").mkdir(parents=True)
    for i in range(count):
        (folder / "rules" / f"no-sharing-{i}.md").write_text(
            "+++\ntitle = 'No sharing'\ntables = ['a.b.c']\n"
            "synonyms = ['no share']\nupdated = 2026-11-30T00:00:00Z\n+++\n\n"
            "# No sharing\n\nAccounts must never share `a.b.c` rows.\n"
        )


def test_connectors_list(capsys):
    assert run_cli(["connectors", "list"], None) == 0
    out = capsys.readouterr().out.splitlines()
    assert out == [
        f"csv_glossary\t{CsvGlossaryConnector.description}",
        f"markdown_folder\t{MarkdownFolderConnector.description}",
    ]


def test_sync_creates_a_source_and_publishes(tmp_path, capsys, monkeypatch):
    fake, client, source = fresh()
    write_wiki(tmp_path)
    code = run_cli(
        [
            "sync",
            "markdown_folder",
            "--create-source",
            "Test wiki",
            "--option",
            f"root={tmp_path}",
        ],
        monkeypatch,
        fake,
    )
    assert code == 0
    out = capsys.readouterr().out.splitlines()
    # The new source is printed at once, so the operator holds it even when
    # the sync that follows fails.
    assert out == ["source sources/s2", "CREATED 1"]
    assert list(fake.sources) == [source.removeprefix("sources/"), "s2"]
    assert sorted(fake.source_snippets("sources/s2")) == ["rules/no-sharing-0"]


def test_the_created_source_is_printed_before_a_failing_sync(tmp_path, capsys, monkeypatch):
    fake, client, source = fresh()
    write_wiki(tmp_path)
    fake.outcome_overrides = {"rules/no-sharing-0": "FAILED"}
    code = run_cli(
        ["sync", "markdown_folder", "--create-source", "Test wiki", "--option", f"root={tmp_path}"],
        monkeypatch,
        fake,
    )
    assert code == 1
    out = capsys.readouterr().out.splitlines()
    assert out == ["source sources/s2", "FAILED 1"]


def test_sync_publishes_to_an_existing_source(tmp_path, capsys, monkeypatch):
    fake, client, source = fresh()
    write_wiki(tmp_path)
    code = run_cli(
        ["sync", "markdown_folder", "--source", source, "--option", f"root={tmp_path}"],
        monkeypatch,
        fake,
    )
    assert code == 0
    assert capsys.readouterr().out.splitlines() == ["CREATED 1"]


def test_sync_needs_exactly_one_of_source_and_create_source(capsys):
    for extra in ([], ["--source", "sources/s1", "--create-source", "Wiki"]):
        assert run_cli(["sync", "csv_glossary", *extra], None) == 2
        assert "exactly one of --source and --create-source" in capsys.readouterr().err


def test_sync_refuses_unknown_connectors_and_bad_options(capsys, monkeypatch, tmp_path):
    assert run_cli(["sync", "nope", "--source", "sources/s1"], monkeypatch) == 2
    assert "unknown connector" in capsys.readouterr().err
    assert run_cli(["sync", "csv_glossary", "--source", "sources/s1"], monkeypatch) == 2
    assert "path option is required" in capsys.readouterr().err
    assert (
        run_cli(
            ["sync", "markdown_folder", "--source", "sources/s1", "--option", "root"], monkeypatch
        )
        == 2
    )
    assert "malformed option" in capsys.readouterr().err


def test_an_unknown_option_lists_the_accepted_options(capsys, monkeypatch, tmp_path):
    code = run_cli(
        [
            "sync",
            "markdown_folder",
            "--source",
            "sources/s1",
            "--option",
            f"root={tmp_path}",
            "--option",
            "nope=1",
        ],
        monkeypatch,
    )
    assert code == 2
    error = capsys.readouterr().err
    assert "accepts the options root, base_url, backtick_tables" in error
    assert "got: nope" in error


def test_dry_run_prints_the_items_and_sends_nothing(tmp_path, capsys, monkeypatch):
    def fail(uri, token, max_retries=1):
        raise AssertionError("a dry run must not build a client")

    monkeypatch.setattr(cli, "KnowledgeClient", fail)
    write_wiki(tmp_path)
    code = run_cli(
        [
            "sync",
            "markdown_folder",
            "--source",
            "sources/s1",
            "--dry-run",
            "--option",
            f"root={tmp_path}",
        ],
        monkeypatch,
    )
    assert code == 0
    out = capsys.readouterr().out.splitlines()
    assert out == ["rules/no-sharing-0\tNo sharing", "1 snippets"]


def test_sync_exit_code_is_1_when_items_fail(tmp_path, capsys, monkeypatch):
    fake, client, source = fresh()
    write_wiki(tmp_path)
    fake.outcome_overrides = {"rules/no-sharing-0": "FAILED"}
    code = run_cli(
        ["sync", "markdown_folder", "--source", source, "--option", f"root={tmp_path}"],
        monkeypatch,
        fake,
    )
    assert code == 1
    captured = capsys.readouterr()
    assert captured.out == "FAILED 1\n"
    assert "failed rules/no-sharing-0:" in captured.err


def test_sync_reports_a_fail_safe_refusal_with_exit_2(tmp_path, capsys, monkeypatch):
    fake, client, source = fresh()
    write_wiki(tmp_path, count=20)
    assert (
        run_cli(
            ["sync", "markdown_folder", "--source", source, "--option", f"root={tmp_path}"],
            monkeypatch,
            fake,
        )
        == 0
    )
    capsys.readouterr()
    for i in range(1, 20):
        (tmp_path / "rules" / f"no-sharing-{i}.md").unlink()
    code = run_cli(
        ["sync", "markdown_folder", "--source", source, "--option", f"root={tmp_path}"],
        monkeypatch,
        fake,
    )
    assert code == 2
    assert capsys.readouterr().out.startswith("FAILED_SAFE: Finishing would drop")


def test_sync_reports_api_errors_with_exit_1(tmp_path, capsys, monkeypatch):
    def refuse(request):
        return httpx.Response(403, json={"error_code": "PERMISSION_DENIED", "message": "no"})

    client = KnowledgeClient("http://refused.test", transport=httpx.MockTransport(refuse))
    monkeypatch.setattr(cli, "KnowledgeClient", lambda uri, token, max_retries=1: client)
    write_wiki(tmp_path)
    code = run_cli(
        ["sync", "markdown_folder", "--source", "sources/s1", "--option", f"root={tmp_path}"],
        monkeypatch,
    )
    assert code == 1
    assert "PERMISSION_DENIED" in capsys.readouterr().err


def test_sync_reports_transport_errors_with_exit_1(tmp_path, capsys, monkeypatch):
    def gone(request):
        raise httpx.ConnectError("connection refused", request=request)

    client = KnowledgeClient("http://gone.test", transport=httpx.MockTransport(gone))
    monkeypatch.setattr(cli, "KnowledgeClient", lambda uri, token, max_retries=1: client)
    write_wiki(tmp_path)
    code = run_cli(
        ["sync", "markdown_folder", "--source", "sources/s1", "--option", f"root={tmp_path}"],
        monkeypatch,
    )
    assert code == 1
    assert "connection refused" in capsys.readouterr().err


# Round 2: bounded backoff, progress-clearing strikes, and the empty-run guard.


def test_not_attempted_backoff_is_capped_and_bounded():
    """The reviewer's case: every item NOT_ATTEMPTED, 100 items in batches of
    10. Each sleep is at most 30 s and the total wait is bounded by
    max_backoff, whatever the batch count."""
    fake, client, source = fresh(max_merge_items=10)
    fake.not_attempt_calls = 10_000
    sleeps = []
    with pytest.raises(NotAttemptedError):
        sync(client, source, names(100), max_backoff=60, sleep=sleeps.append)
    assert len(fake.merges) >= 2  # several batches were tried first
    assert sleeps, "the framework must have backed off"
    assert all(delay <= 30 for delay in sleeps)
    assert sum(sleeps) <= 60
    assert [run["state"] for run in fake.runs.values()] == ["RUNNING"]


def test_strikes_clear_when_a_merge_makes_progress():
    """The reviewer's case: 1000 items, 300 per merge, and every merge has one
    item answered NOT_ATTEMPTED while the rest merge. Progress clears the
    strikes, so the sync finishes instead of failing on the third merge."""
    fake, client, source = fresh(max_merge_items=300)
    fake.not_attempt_last = 1
    sleeps = []
    summary = sync(client, source, names(1000), sleep=sleeps.append)
    assert summary.counts["CREATED"] == 1000
    assert summary.failures == []
    assert summary.run["state"] == "FINISHED"
    assert sleeps == []  # every merge progressed, so no backoff
    assert len(fake.merges) > 4  # the four batches plus the re-sends


def test_create_source_does_not_leave_an_orphan_source(tmp_path, capsys, monkeypatch):
    """--create-source with a connector that yields nothing refuses before the
    source is created; --force creates it and finishes the empty run."""
    fake, client, source = fresh()
    empty = tmp_path / "empty"
    empty.mkdir()
    code = run_cli(
        ["sync", "markdown_folder", "--create-source", "Empty", "--option", f"root={empty}"],
        monkeypatch,
        fake,
    )
    assert code == 2
    captured = capsys.readouterr()
    assert captured.out.startswith("FAILED_SAFE: the run merged no items")
    assert "source sources/" not in captured.out
    assert list(fake.sources) == [source.removeprefix("sources/")]  # nothing created

    code = run_cli(
        [
            "sync",
            "markdown_folder",
            "--create-source",
            "Empty",
            "--option",
            f"root={empty}",
            "--force",
        ],
        monkeypatch,
        fake,
    )
    assert code == 0
    out = capsys.readouterr().out.splitlines()
    assert out == ["source sources/s2"]


def test_dry_run_errors_exit_2_without_a_traceback(tmp_path, capsys, monkeypatch):
    code = run_cli(
        [
            "sync",
            "csv_glossary",
            "--source",
            "sources/s1",
            "--option",
            "path=/no/such/file.csv",
            "--dry-run",
        ],
        monkeypatch,
    )
    assert code == 2
    assert "error:" in capsys.readouterr().err

    path = tmp_path / "bad.csv"
    path.write_text("term,notes\nX,a note\n")
    code = run_cli(
        ["sync", "csv_glossary", "--source", "sources/s1", "--option", f"root={path}", "--dry-run"],
        monkeypatch,
    )
    assert code == 2
    err = capsys.readouterr().err
    assert "error:" in err and "Traceback" not in err


def test_sync_errors_from_the_connector_exit_2_without_a_traceback(tmp_path, capsys, monkeypatch):
    """A ValueError from connector.items() during a real sync (here: a CSV
    with a missing header) exits 2, not with a traceback."""
    fake, client, source = fresh()
    path = tmp_path / "bad.csv"
    path.write_text("term,notes\nX,a note\n")
    code = run_cli(
        ["sync", "csv_glossary", "--source", source, "--option", f"path={path}"],
        monkeypatch,
        fake,
    )
    assert code == 2
    err = capsys.readouterr().err
    assert "missing the columns" in err and "Traceback" not in err


def test_a_not_attempted_bound_exits_1_without_a_traceback(tmp_path, capsys, monkeypatch):
    fake, client, source = fresh()
    write_wiki(tmp_path)
    fake.not_attempt_calls = 10_000
    code = run_cli(
        ["sync", "markdown_folder", "--source", source, "--option", f"root={tmp_path}"],
        monkeypatch,
        fake,
    )
    assert code == 1
    err = capsys.readouterr().err
    assert "error:" in err and "NOT_ATTEMPTED" in err and "Traceback" not in err


# Round 3: progress clears strikes before any raise; the create path is safe.


def test_a_recovering_merge_never_raises_for_earlier_strikes():
    """The reviewer's probe: two stalled merges, then a recovery merge that
    finalizes 5 of 10 while the rest answer NOT_ATTEMPTED. The recovery
    clears the strikes, so no earlier strike raises and the run finishes."""
    calls = {"merges": 0}

    class StalledThenRecovering:
        """First two merges stall; after that the first half of each merge
        finalizes and the rest answer NOT_ATTEMPTED."""

        name = "stalled"
        description = "a stalled server that recovers"

        def get_source(self, source):
            return {"name": source, "max_merge_items": 100}

        def start_run(self, source):
            return {"run_id": "1"}

        def merge(self, source, run_id, items):
            calls["merges"] += 1
            if calls["merges"] <= 2:
                return [
                    {"external_id": i["external_id"], "outcome": "NOT_ATTEMPTED"} for i in items
                ]
            return [
                {
                    "external_id": item["external_id"],
                    "outcome": "NOT_ATTEMPTED" if number >= 5 else "CREATED",
                }
                for number, item in enumerate(items)
            ]

        def finish_run(self, source, run_id, force=False):
            return {"run_id": run_id, "state": "FINISHED"}

    sleeps = []
    summary = sync(
        StalledThenRecovering(), "sources/s1", names(10), max_retries=3, sleep=sleeps.append
    )
    assert summary.counts["CREATED"] == 10
    assert summary.run["state"] == "FINISHED"
    assert sleeps == [0.5, 1.0]  # the two stalls only; the recovery waits none


def test_a_lost_create_reply_does_not_orphan_a_second_source(tmp_path, capsys, monkeypatch):
    """--create-source mints one request_id for every retry, so a create whose
    reply is lost returns the same source instead of creating a second one."""
    fake, client, source = fresh()
    write_wiki(tmp_path)
    fake.lose_replies = 1
    code = run_cli(
        [
            "sync",
            "markdown_folder",
            "--create-source",
            "Test wiki",
            "--option",
            f"root={tmp_path}",
        ],
        monkeypatch,
        fake,
    )
    assert code == 0
    out = capsys.readouterr().out.splitlines()
    # The pre-created source, the lost create (retried, not repeated), the run.
    assert fake.lose_replies == 0
    assert len(fake.sources) == 2
    assert out[0] == "source sources/s2"
    assert "CREATED 1" in out


def test_create_source_does_not_orphan_a_source_on_duplicates(monkeypatch, capsys):
    """A connector whose items repeat an external_id is refused before the
    source is created, so no orphan source is left behind."""

    class Duplicated(Connector):
        name = "duplicated"
        description = "two items with the same external_id"

        def items(self):
            return [SnippetItem("t1", "A"), SnippetItem("t1", "B")]

    fake = FakeKnowledgeServer()
    monkeypatch.setattr(
        cli, "KnowledgeClient", lambda uri, token, max_retries=1: fake.client(max_retries=1)
    )
    monkeypatch.setattr(cli, "load_connector", lambda name: Duplicated)
    code = cli.main(["sync", "duplicated", "--create-source", "Test"])
    assert code == 2
    err = capsys.readouterr().err
    assert "Duplicate external_id: t1" in err and "Traceback" not in err
    assert fake.sources == {}  # nothing was created


# A token on the command line warns; one from the environment does not.


def test_the_cli_warns_when_a_token_is_passed_on_the_command_line(capsys, monkeypatch):
    monkeypatch.delenv("UC_TOKEN", raising=False)
    run_cli(
        [
            "sync",
            "csv_glossary",
            "--source",
            "sources/s1",
            "--option",
            "path=x",
            "--token",
            "abc",
        ],
        monkeypatch,
    )
    assert "warning: --token is visible to other local users" in capsys.readouterr().err

    monkeypatch.setenv("UC_TOKEN", "abc")
    run_cli(
        ["sync", "csv_glossary", "--source", "sources/s1", "--option", "path=x"],
        monkeypatch,
    )
    assert "warning" not in capsys.readouterr().err


def test_the_generator_warns_when_a_token_is_passed_on_the_command_line(capsys, monkeypatch):
    from unitycatalog.knowledge.generators import catalog_metadata

    monkeypatch.delenv("UC_TOKEN", raising=False)
    catalog_metadata.main(["--catalog", "acme", "--token", "abc"])
    assert "warning: --token is visible to other local users" in capsys.readouterr().err

    monkeypatch.setenv("UC_TOKEN", "abc")
    catalog_metadata.main(["--catalog", "acme"])
    assert "warning" not in capsys.readouterr().err


def test_the_derive_tool_warns_when_a_token_is_passed_on_the_command_line(capsys, monkeypatch):
    from unitycatalog.knowledge.generators import derive_ontology

    monkeypatch.delenv("UC_TOKEN", raising=False)
    assert derive_ontology.main(["--catalog", "acme", "--domain", "x", "--token", "abc"]) == 2
    assert "warning: --token is visible to other local users" in capsys.readouterr().err

    monkeypatch.setenv("UC_TOKEN", "abc")
    assert derive_ontology.main(["--catalog", "acme", "--domain", "x"]) == 2
    assert "warning" not in capsys.readouterr().err
