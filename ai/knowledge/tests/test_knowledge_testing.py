"""Tests for the connector test kit itself (the in-memory fake server)."""

import pytest

from unitycatalog.knowledge.connectors.framework import transient
from unitycatalog.knowledge.errors import KnowledgeApiError
from unitycatalog.knowledge.testing import (
    ASSET_TYPES,
    CATEGORIES,
    FakeKnowledgeServer,
)


def item(external_id, display_name="A name", **extra):
    return {"external_id": external_id, "snippet": {"display_name": display_name, **extra}}


def start(client, source):
    return client.start_run(source)["run_id"]


def test_create_source_returns_the_s5_shape():
    fake = FakeKnowledgeServer(max_merge_items=7)
    source = fake.client().create_source("Finance wiki", description="metrics")
    assert source == {
        "name": "sources/s1",
        "display_name": "Finance wiki",
        "description": "metrics",
        "max_merge_items": 7,
        "latest_run": None,
        "create_time": fake.now,
        "update_time": fake.now,
    }


def test_create_source_rejects_removed_and_unknown_fields():
    fake = FakeKnowledgeServer()
    client = fake.client()
    for body in (
        {"display_name": "x", "origin": "LEARNED"},
        {"display_name": "x", "domain": "domains/finance"},
        {"display_name": "x", "owner_id": "me"},
    ):
        with pytest.raises(KnowledgeApiError) as error:
            client.request("POST", "/knowledge/sources", json=body)
        assert error.value.status == 400
        assert error.value.error_code == "INVALID_ARGUMENT"
    assert fake.sources == {}


def test_create_source_is_idempotent_per_request_id():
    fake = FakeKnowledgeServer()
    client = fake.client()
    first = client.request(
        "POST", "/knowledge/sources", params={"request_id": "r-1"}, json={"display_name": "wiki"}
    )
    again = client.request(
        "POST", "/knowledge/sources", params={"request_id": "r-1"}, json={"display_name": "wiki"}
    )
    assert first == again
    assert list(fake.sources) == ["s1"]


def test_sources_crud():
    fake = FakeKnowledgeServer()
    client = fake.client()
    source = client.create_source("Glossary")["name"]
    assert client.get_source(source)["display_name"] == "Glossary"
    client.request("PATCH", f"/knowledge/{source}", json={"display_name": "Terms"})
    assert client.get_source(source)["display_name"] == "Terms"
    listed = list(client.list_sources())
    assert [record["name"] for record in listed] == [source]
    client.delete_source(source)
    with pytest.raises(KnowledgeApiError) as error:
        client.get_source(source)
    assert error.value.status == 404
    assert list(client.list_sources()) == []


def test_delete_source_removes_its_snippets():
    fake = FakeKnowledgeServer()
    client = fake.client()
    source = client.create_source("Glossary")["name"]
    run = start(client, source)
    client.merge(source, run, [item("t1")])
    assert set(fake.source_snippets(source)["t1"]) == {
        "name",
        "snippet",
        "source_update_time",
        "content_hash",
    }
    client.delete_source(source)
    with pytest.raises(KeyError):
        fake.source_snippets(source)


def test_a_new_run_supersedes_the_running_one():
    fake = FakeKnowledgeServer()
    client = fake.client()
    source = client.create_source("Glossary")["name"]
    first = client.start_run(source)
    second = client.start_run(source)
    assert first["run_id"] == "1" and second["run_id"] == "2"
    assert fake.runs["1"]["state"] == "SUPERSEDED"
    assert second["state"] == "RUNNING"
    with pytest.raises(KnowledgeApiError) as error:
        client.merge(source, first["run_id"], [item("t1")])
    assert error.value.status == 400
    assert "SUPERSEDED" in error.value.message


def test_merge_outcomes_created_unchanged_replaced_stale():
    fake = FakeKnowledgeServer()
    client = fake.client()
    source = client.create_source("Glossary")["name"]
    run = start(client, source)

    def merged(body, updated):
        return client.merge(
            source,
            run,
            [
                {
                    "external_id": "t1",
                    "source_update_time": updated,
                    "snippet": {"display_name": "A name", "body": body},
                }
            ],
        )

    outcomes = [
        merged(*pair)[0]["outcome"]
        for pair in (
            ("one", "2027-01-01T00:00:00Z"),
            ("one", "2027-01-01T00:00:00Z"),
            ("two", "2027-01-01T00:00:00Z"),
            ("two", "2026-01-01T00:00:00Z"),
        )
    ]
    assert outcomes == ["CREATED", "UNCHANGED", "REPLACED", "STALE"]


def test_merge_rejects_page_items_unknown_fields_and_duplicates():
    fake = FakeKnowledgeServer()
    client = fake.client()
    source = client.create_source("Glossary")["name"]
    run = start(client, source)
    for bad in (
        [{"external_id": "p", "page": {"display_name": "P"}}],
        [{"external_id": "s", "snippet": {"display_name": "S"}, "kind": "TABLE_SEMANTICS"}],
        [{"external_id": "s", "snippet": {"display_name": "S", "headline": "H"}}],
        [{"external_id": "s", "snippet": {"display_name": "S"}, "confidence": 0.5}],
        [item("t1"), item("t1")],
    ):
        with pytest.raises(KnowledgeApiError) as error:
            client.merge(source, run, bad)
        assert error.value.status == 400, bad
        assert error.value.error_code == "INVALID_ARGUMENT"
    assert fake.merges == []


def test_merge_rejects_more_items_than_max_merge_items():
    fake = FakeKnowledgeServer(max_merge_items=2)
    client = fake.client()
    source = client.create_source("Glossary")["name"]
    run = start(client, source)
    with pytest.raises(KnowledgeApiError) as error:
        client.merge(source, run, [item(f"t{i}") for i in range(3)])
    assert error.value.status == 400
    assert "max_merge_items of 2" in error.value.message


def test_merge_of_an_unknown_or_foreign_run_is_not_found():
    fake = FakeKnowledgeServer()
    client = fake.client()
    other = client.create_source("Other")["name"]
    source = client.create_source("Glossary")["name"]
    run = start(client, source)
    with pytest.raises(KnowledgeApiError) as error:
        client.merge(other, run, [item("t1")])
    assert error.value.status == 404


def test_outcome_overrides_force_failed_and_not_attempted():
    fake = FakeKnowledgeServer()
    client = fake.client()
    source = client.create_source("Glossary")["name"]
    run = start(client, source)
    fake.outcome_overrides = {"t1": "FAILED", "t2": "NOT_ATTEMPTED"}
    results = client.merge(source, run, [item("t1"), item("t2")])
    assert results[0]["outcome"] == "FAILED"
    assert results[0]["error_code"] == "INVALID_ARGUMENT"
    assert results[0]["message"] == "forced FAILED by the test kit"
    assert results[1]["outcome"] == "NOT_ATTEMPTED"
    # Only FAILED carries error fields, per the API shape.
    assert "error_code" not in results[1] and "message" not in results[1]


def test_merge_results_carry_name_and_content_hash():
    fake = FakeKnowledgeServer()
    client = fake.client()
    source = client.create_source("Glossary")["name"]
    run = start(client, source)
    (result,) = client.merge(source, run, [item("t1")])
    assert result["name"].startswith("snippets/")
    assert len(result["content_hash"]) == 64


def test_finish_returns_the_run_counts():
    fake = FakeKnowledgeServer()
    client = fake.client()
    source = client.create_source("Glossary")["name"]
    run = start(client, source)
    client.merge(source, run, [item("t1"), item("t2", body="x")])
    client.merge(source, run, [item("t2", body="y")])
    fake.outcome_overrides = {"t3": "FAILED"}
    client.merge(source, run, [item("t3")])
    finished = client.finish_run(source, run)
    assert finished["state"] == "FINISHED"
    assert finished["created_count"] == 2
    assert finished["replaced_count"] == 1
    assert finished["unchanged_count"] == 0
    assert finished["failed_count"] == 1
    assert finished["dropped_count"] == 0


def test_finish_drops_records_the_run_did_not_resend():
    fake = FakeKnowledgeServer()
    client = fake.client()
    source = client.create_source("Glossary")["name"]
    first = start(client, source)
    client.merge(source, first, [item(f"t{i}") for i in range(20)])
    client.finish_run(source, first)
    second = start(client, source)
    client.merge(source, second, [item("t1")])
    finished = client.finish_run(source, second, force=True)
    assert finished["state"] == "FINISHED"
    assert finished["dropped_count"] == 19
    assert sorted(fake.source_snippets(source)) == ["t1"]


def test_finish_ends_failed_safe_when_it_would_drop_a_large_share():
    fake = FakeKnowledgeServer()
    client = fake.client()
    source = client.create_source("Glossary")["name"]
    first = start(client, source)
    client.merge(source, first, [item(f"t{i}") for i in range(20)])
    client.finish_run(source, first)
    second = start(client, source)
    client.merge(source, second, [item("t1")])
    # The server's fail-safe: more than 10 dropped, and more than 0.75 of
    # the keys - a 400 FAILED_PRECONDITION whose message names the drop, with
    # the run left FAILED_SAFE.
    with pytest.raises(KnowledgeApiError) as error:
        client.finish_run(source, second)
    assert error.value.status == 400
    assert error.value.error_code == "FAILED_PRECONDITION"
    assert error.value.message == "Finishing would drop 19 of 20 records"
    assert fake.runs[second]["state"] == "FAILED_SAFE"
    # Nothing was dropped.
    assert len(fake.source_snippets(source)) == 20
    third = start(client, source)
    client.merge(source, third, [item("t1")])
    finished = client.finish_run(source, third, force=True)
    assert finished["state"] == "FINISHED" and finished["dropped_count"] == 19
    assert sorted(fake.source_snippets(source)) == ["t1"]


def test_the_fake_records_every_request():
    fake = FakeKnowledgeServer()
    client = fake.client()
    source = client.create_source("Glossary")["name"]
    run = start(client, source)
    client.merge(source, run, [item("t1")])
    client.finish_run(source, run)
    paths = [request.split(" ", 1)[1] for request in fake.requests]
    assert paths == [
        "/api/2.1/unity-catalog/knowledge/sources",
        f"/api/2.1/unity-catalog/knowledge/{source}/runs",
        f"/api/2.1/unity-catalog/knowledge/{source}/merge",
        f"/api/2.1/unity-catalog/knowledge/{source}/runs/{run}/finish",
    ]


# The merge-item shape, enforced as the API specifies.


def test_replaced_mints_a_new_name_and_stale_keeps_the_stored_one():
    fake = FakeKnowledgeServer()
    client = fake.client()
    source = client.create_source("Glossary")["name"]
    run = start(client, source)

    def merged(body, updated="2027-01-01T00:00:00Z"):
        return client.merge(
            source,
            run,
            [
                {
                    "external_id": "t1",
                    "source_update_time": updated,
                    "snippet": {"display_name": "A name", "body": body},
                }
            ],
        )[0]

    created = merged("one")
    replaced = merged("two")
    unchanged = merged("two")
    stale = merged("two", updated="2026-01-01T00:00:00Z")
    assert created["name"] != replaced["name"]  # new content, new name
    assert unchanged["name"] == replaced["name"]
    assert unchanged["content_hash"] == replaced["content_hash"]
    # A stale item is answered with the currently stored snippet's name and hash.
    assert stale["name"] == replaced["name"]
    assert stale["content_hash"] == replaced["content_hash"]
    assert fake.source_snippets(source)["t1"]["name"] == replaced["name"]


def test_failed_and_not_attempted_results_carry_no_name_or_hash():
    fake = FakeKnowledgeServer()
    client = fake.client()
    source = client.create_source("Glossary")["name"]
    run = start(client, source)
    fake.outcome_overrides = {"t1": "FAILED"}
    (failed,) = client.merge(source, run, [item("t1")])
    assert failed == {
        "external_id": "t1",
        "outcome": "FAILED",
        "error_code": "INVALID_ARGUMENT",
        "message": "forced FAILED by the test kit",
    }
    fake.not_attempt_calls = 1
    (not_attempted,) = client.merge(source, run, [item("t2")])
    assert not_attempted == {"external_id": "t2", "outcome": "NOT_ATTEMPTED"}


def test_not_attempted_items_are_not_sent_and_would_be_dropped_at_finish():
    fake = FakeKnowledgeServer()
    client = fake.client()
    source = client.create_source("Glossary")["name"]
    first = start(client, source)
    client.merge(source, first, [item("t1")])
    client.finish_run(source, first)
    second = start(client, source)
    fake.not_attempt_calls = 1
    client.merge(source, second, [item("t1")])  # the server's time budget ran out
    finished = client.finish_run(source, second, force=True)
    assert finished["dropped_count"] == 1  # the not-attempted item did not protect it
    assert fake.source_snippets(source) == {}


def test_unknown_request_fields_fail_the_whole_merge():
    fake = FakeKnowledgeServer()
    client = fake.client()
    source = client.create_source("Glossary")["name"]
    run = start(client, source)
    with pytest.raises(KnowledgeApiError) as error:
        client.request(
            "POST",
            f"/knowledge/{source}/merge",
            json={"run_id": run, "items": [item("t1")], "page_token": "x"},
        )
    assert error.value.status == 400
    assert "unknown request fields" in error.value.message
    assert fake.merges == []


def test_unknown_link_fields_fail_the_whole_merge():
    """Structure - an unknown field anywhere, link keys included - fails the
    whole request, as the parser's request-level checks do."""
    fake = FakeKnowledgeServer()
    client = fake.client()
    source = client.create_source("Glossary")["name"]
    run = start(client, source)
    cases = {
        # A link carrying display_name: link display names are gone.
        "display_name": {
            "category": "SOURCE",
            "asset_type": "ASSET_TYPE_UC_TABLE",
            "asset_id": "a.b.c",
            "display_name": "Table",
        },
        "columns": {
            "category": "SOURCE",
            "asset_type": "ASSET_TYPE_UC_TABLE",
            "asset_id": "a.b.c",
            "columns": ["x"],
        },
        "update_time": {
            "category": "SOURCE",
            "asset_type": "ASSET_TYPE_UC_TABLE",
            "asset_id": "a.b.c",
            "update_time": "2026-01-01T00:00:00Z",
        },
    }
    for what, link in cases.items():
        with pytest.raises(KnowledgeApiError) as error:
            client.merge(
                source,
                run,
                [{"external_id": "t1", "snippet": {"display_name": "A", "asset_links": [link]}}],
            )
        assert error.value.status == 400, what
        assert error.value.error_code == "INVALID_ARGUMENT"
    assert fake.merges == []


def test_bad_link_values_fail_only_that_item():
    """Value problems - a bad category or asset_type, a missing asset_id, or
    more than 50 links - fail the item as FAILED, while the rest merge."""
    fake = FakeKnowledgeServer()
    client = fake.client()
    source = client.create_source("Glossary")["name"]
    run = start(client, source)
    messages = {
        "function": f"an asset link asset_type must be one of {sorted(ASSET_TYPES)}",
        "category": f"an asset link category must be one of {sorted(CATEGORIES)}",
        "asset_id": "an asset link needs an asset_id",
    }
    cases = {
        # Function links are not part of snippet links.
        "function": {
            "category": "RELATED_ASSETS",
            "asset_type": "ASSET_TYPE_UC_FUNCTION",
            "asset_id": "a.b.f",
        },
        "category": {
            "category": "DATA_MAPPING",
            "asset_type": "ASSET_TYPE_UC_TABLE",
            "asset_id": "a.b.c",
        },
        "asset_id": {"category": "SOURCE", "asset_type": "ASSET_TYPE_UC_TABLE"},
    }
    for number, (what, link) in enumerate(cases.items()):
        results = client.merge(
            source,
            run,
            [
                item(f"good{number}"),
                {"external_id": "t1", "snippet": {"display_name": "A", "asset_links": [link]}},
            ],
        )
        assert results[0]["outcome"] == "CREATED", what
        assert results[1] == {
            "external_id": "t1",
            "outcome": "FAILED",
            "error_code": "INVALID_ARGUMENT",
            "message": messages[what],
        }, what
    links = [
        {"category": "SOURCE", "asset_type": "ASSET_TYPE_UC_TABLE", "asset_id": f"c.s.t{i}"}
        for i in range(51)
    ]
    (failed,) = client.merge(
        source,
        run,
        [{"external_id": "t2", "snippet": {"display_name": "A", "asset_links": links}}],
    )
    assert failed == {
        "external_id": "t2",
        "outcome": "FAILED",
        "error_code": "INVALID_ARGUMENT",
        "message": "asset_links must be a list of at most 50 links",
    }


def test_bad_content_values_fail_only_that_item():
    fake = FakeKnowledgeServer()
    client = fake.client()
    source = client.create_source("Glossary")["name"]
    run = start(client, source)
    cases = [
        {"external_id": "t1", "snippet": {"display_name": "x" * 201}},
        {"external_id": "t1", "snippet": {"display_name": "A", "body": "x" * (32 * 1024 + 1)}},
        {"external_id": "t1", "snippet": {"display_name": "A", "synonyms": [""]}},
        {
            "external_id": "t1",
            "snippet": {"display_name": "A", "synonyms": [f"s{i}" for i in range(51)]},
        },
        {"external_id": "t1", "snippet": {"display_name": "A", "synonyms": ["x" * 201]}},
        {"external_id": "t1", "snippet": {}},  # no display_name
    ]
    for number, bad in enumerate(cases):
        results = client.merge(source, run, [item(f"good{number}"), bad])
        assert results[0]["outcome"] == "CREATED", bad
        assert results[1]["outcome"] == "FAILED", bad
        assert results[1]["error_code"] == "INVALID_ARGUMENT"
    # The request itself succeeded, so the good item merged every time.
    assert len(fake.merges) == len(cases)
    # A 32 KiB body and 50 synonyms are fine.
    (result,) = client.merge(
        source,
        run,
        [
            {
                "external_id": "t3",
                "snippet": {
                    "display_name": "A",
                    "body": "x" * (32 * 1024),
                    "synonyms": [f"s{i}" for i in range(50)],
                },
            }
        ],
    )
    assert result["outcome"] == "CREATED"


def test_a_per_item_failure_reaches_the_summary_while_the_run_finishes():
    """A per-item FAILED merge failure shows up in SyncSummary.failures while
    the other items merge and the run finishes."""
    from unitycatalog.knowledge.connectors.framework import SnippetItem, sync

    class OneBadName:
        name = "one bad name"
        description = "one bad display name, one good item"

        def items(self):
            return [SnippetItem("t0", "A name"), SnippetItem("t9", "x" * 300)]

    fake = FakeKnowledgeServer()
    client = fake.client()
    source = client.create_source("Glossary")["name"]
    summary = sync(client, source, OneBadName())
    assert summary.counts["CREATED"] == 1
    assert summary.counts["FAILED"] == 1
    assert summary.failures == [
        ("t9", "INVALID_ARGUMENT display_name must be 1-200 UTF-16 code units")
    ]
    assert summary.run["state"] == "FINISHED"
    assert sorted(fake.source_snippets(source)) == ["t0"]


# Round 3: per-item item structure, and lost create replies.


def test_item_structure_problems_fail_only_that_item():
    """Per MergeRequestParser.parseItem: a missing or empty external_id, a
    missing or non-object snippet, a non-string source_update_time and an
    over-long external_id fail the item, not the request."""
    fake = FakeKnowledgeServer()
    client = fake.client()
    source = client.create_source("Glossary")["name"]
    run = start(client, source)
    cases = [
        ({"snippet": {"display_name": "S"}}, "external_id is required"),
        ({"external_id": "", "snippet": {"display_name": "S"}}, "external_id is required"),
        ({"external_id": "s"}, "snippet is required"),
        ({"external_id": "s", "snippet": "text"}, "snippet is required"),
        (
            {"external_id": "s", "snippet": {"display_name": "S"}, "source_update_time": 123},
            "source_update_time must be a string",
        ),
        (
            {"external_id": "e" * 513, "snippet": {"display_name": "S"}},
            "external_id must be at most 512 UTF-16 code units",
        ),
    ]
    for number, (bad, message) in enumerate(cases):
        results = client.merge(source, run, [item(f"good{number}"), bad])
        assert results[0]["outcome"] == "CREATED", bad
        assert results[1]["outcome"] == "FAILED", bad
        assert results[1]["message"] == message
        assert results[1]["error_code"] == "INVALID_ARGUMENT"


def test_a_lost_create_reply_returns_the_same_source_on_the_retry():
    """The server created the source but lost the reply; the retry, under the
    same request_id, returns that source, so no orphan with a duplicate name
    exists."""
    fake = FakeKnowledgeServer()
    fake.lose_replies = 1
    client = fake.client(max_retries=1)  # transient does the retrying
    # The first attempt is a lost reply; transient retries with the same
    # request_id and gets the source the lost reply was for.
    source = transient(
        lambda: client.create_source("Wiki", request_id="stable-id"), sleep=lambda seconds: None
    )
    assert source["name"] == "sources/s1"
    assert fake.lose_replies == 0  # the lost reply happened
    assert len(fake.sources) == 1  # ...and created only one source
    # A bare retry with a fresh request_id would have made a second source.
    assert fake.client().create_source("Wiki")["name"] == "sources/s2"
    assert len(fake.sources) == 2
