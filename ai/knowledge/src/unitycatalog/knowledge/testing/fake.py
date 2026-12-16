"""An in-memory fake of the knowledge source and sync API, for connector tests.

``FakeKnowledgeServer`` implements the endpoints the connector framework uses
— sources CRUD, runs, merge and finish, with the snippet merge-item shape and
per-item outcomes — on :class:`httpx.MockTransport`, so a connector and its
merge items can be tested without a server::

    from unitycatalog.knowledge.testing import FakeKnowledgeServer

    fake = FakeKnowledgeServer()
    client = fake.client()
    source = client.create_source("Finance wiki")["name"]
    summary = sync(client, source, my_connector)

Set ``error_queue`` to answer the next merge calls with server errors (for
retry tests; status ``0`` is a transport error, and a fourth element gives the
response headers, such as ``Retry-After``), ``not_attempt_calls`` to answer the
next merge calls with NOT_ATTEMPTED for every item (the server stopped at its
time budget), and ``outcome_overrides`` to force an item's outcome. A merge
that fails the request's shape fails the whole request with INVALID_ARGUMENT,
as the API specifies; an item's own failures come per item, as FAILED.
"""

import hashlib
import json
import uuid as uuids
from datetime import datetime
from pathlib import PurePosixPath

import httpx

from unitycatalog.knowledge.client import BASE_PATH, KnowledgeClient

KNOWLEDGE = BASE_PATH + "/knowledge"
_CREATE_FIELDS = {"display_name", "description"}
_PATCH_FIELDS = {"display_name", "description"}
_REQUEST_FIELDS = {"run_id", "items"}
_ITEM_FIELDS = {"external_id", "source_update_time", "snippet"}
_SNIPPET_FIELDS = {"display_name", "body", "synonyms", "asset_links"}
LINK_FIELDS = {"category", "asset_type", "asset_scope_id", "asset_id"}
CATEGORIES = {"SOURCE", "RELATED_ASSETS"}  # snippet links accept only these
ASSET_TYPES = {"ASSET_TYPE_UC_TABLE", "ASSET_TYPE_EXTERNAL_URL"}
_MAX_LINKS = 50
_MAX_SYNONYMS = 50
_COUNTS = ("created_count", "replaced_count", "unchanged_count", "failed_count")


def _json(status: int, body: dict | list) -> httpx.Response:
    return httpx.Response(status, json=body)


def _error(status: int, code: str, message: str) -> httpx.Response:
    return _json(status, {"error_code": code, "message": message})


def _instant(moment: str) -> datetime:
    return datetime.fromisoformat(moment.replace("Z", "+00:00"))


def _utf16_units(text: str) -> int:
    return len(text.encode("utf-16-le")) // 2


class FakeKnowledgeServer:
    """The knowledge source and sync API, in memory, on httpx.MockTransport.

    Attributes:
        max_merge_items: the ``max_merge_items`` every source reports.
        error_queue: (status, error_code) or (status, error_code, headers)
            answered, in order, by the next merge calls before any item is
            processed.
        not_attempt_calls: when above zero, the next merge calls answer every
            item NOT_ATTEMPTED (the server stopped at its time budget), and
            the count drops by one per call. The items count as not sent.
        outcome_overrides: external_id -> outcome, forced on every item with
            that id, for failure reporting.
        sources: source id -> source record.
        runs: run_id -> run record, with the run's items under ``items``.
        merges: every merge's item list, in order.
        requests: "METHOD path" for every request handled, in order.
    """

    def __init__(
        self,
        *,
        max_merge_items: int = 100,
        metastore_id: str = "11111111-1111-1111-1111-111111111111",
    ) -> None:
        self.max_merge_items = max_merge_items
        self.metastore_id = metastore_id
        self.sources: dict[str, dict] = {}
        self.snippets: dict[str, dict[str, dict]] = {}  # source id -> external_id -> record
        self.runs: dict[str, dict] = {}
        self.merges: list[list[dict]] = []
        self.requests: list[str] = []
        self.error_queue: list[tuple] = []
        self.not_attempt_calls = 0
        #: When above zero, the next source creations succeed on the server
        #: but lose their reply (a ReadTimeout); a retry with the same
        #: request_id returns the source the lost reply was for.
        self.lose_replies = 0
        #: Answer the last N items of every merge NOT_ATTEMPTED (a busy server
        #: that still merges the rest), for progress-with-requeue tests.
        self.not_attempt_last = 0
        self.outcome_overrides: dict[str, str] = {}
        self._by_request_id: dict[str, dict] = {}
        self._source_count = 0
        self._run_count = 0
        self.now = "2026-12-01T00:00:00Z"
        self.transport = httpx.MockTransport(self._handle)

    def client(self, **kwargs) -> KnowledgeClient:
        """A client on this fake; never sleeps through the client's retries."""
        kwargs.setdefault("sleep", lambda seconds: None)
        return KnowledgeClient("http://knowledge.test", transport=self.transport, **kwargs)

    # The fake's own state, for assertions.

    def source_snippets(self, source: str) -> dict[str, dict]:
        """The snippets stored for ``source`` (``sources/{id}`` or ``{id}``)."""
        return self.snippets[self._source_id(source)]

    def _handle(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(f"{request.method} {request.url.path}")
        method, path = request.method, request.url.path
        body = json.loads(request.read()) if request.content else {}
        if path == KNOWLEDGE + "/sources":
            if method == "POST":
                return self._create_source(request, body)
            if method == "GET":
                return self._list_sources(request)
        if path.startswith(KNOWLEDGE + "/sources/"):
            rest = path[len(KNOWLEDGE + "/sources/") :]
            parts = PurePosixPath(rest).parts
            if len(parts) == 1:
                if method == "GET":
                    return self._get_source(parts[0])
                if method == "PATCH":
                    return self._patch_source(parts[0], body)
                if method == "DELETE":
                    return self._delete_source(parts[0])
            elif method == "POST" and len(parts) == 2 and parts[1] == "runs":
                return self._start_run(parts[0])
            elif method == "POST" and len(parts) == 2 and parts[1] == "merge":
                return self._merge(parts[0], body)
            elif (
                method == "POST" and len(parts) == 4 and parts[1] == "runs" and parts[3] == "finish"
            ):
                return self._finish(parts[0], parts[2], request)
        return _error(404, "NOT_FOUND", f"no such endpoint: {method} {path}")

    # Sources.

    def _create_source(self, request: httpx.Request, body: dict) -> httpx.Response:
        unknown = sorted(set(body) - _CREATE_FIELDS)
        if unknown:
            return _error(400, "INVALID_ARGUMENT", f"unknown source fields: {unknown}")
        if not isinstance(body.get("display_name"), str) or not body["display_name"].strip():
            return _error(400, "INVALID_ARGUMENT", "display_name is required")
        request_id = request.url.params.get("request_id")
        if request_id in self._by_request_id:
            return _json(200, self._by_request_id[request_id])
        if self.lose_replies > 0:
            # The server created the source; the reply is lost. The record is
            # registered under its request_id, so a retry with the same id
            # returns the same source instead of creating a second one.
            self.lose_replies -= 1
            record = self._register_source(body)
            self._by_request_id[request_id] = record
            raise httpx.ReadTimeout("lost reply", request=None)
        record = self._register_source(body)
        if request_id:
            self._by_request_id[request_id] = record
        return _json(200, record)

    def _register_source(self, body: dict) -> dict:
        self._source_count += 1
        source_id = f"s{self._source_count}"
        record = {
            "name": f"sources/{source_id}",
            "display_name": body["display_name"],
            "max_merge_items": self.max_merge_items,
            "latest_run": None,
            "create_time": self.now,
            "update_time": self.now,
        }
        if "description" in body:
            record["description"] = body["description"]
        self.sources[source_id] = record
        self.snippets[source_id] = {}
        return record

    def _list_sources(self, request: httpx.Request) -> httpx.Response:
        records = [self._with_latest_run(record) for record in self.sources.values()]
        return _json(200, {"sources": records})

    def _get_source(self, source_id: str) -> httpx.Response:
        record = self.sources.get(source_id)
        if record is None:
            return _error(404, "NOT_FOUND", f"no such source: sources/{source_id}")
        return _json(200, self._with_latest_run(record))

    def _patch_source(self, source_id: str, body: dict) -> httpx.Response:
        record = self.sources.get(source_id)
        if record is None:
            return _error(404, "NOT_FOUND", f"no such source: sources/{source_id}")
        unknown = sorted(set(body) - _PATCH_FIELDS)
        if unknown:
            return _error(400, "INVALID_ARGUMENT", f"unknown source fields: {unknown}")
        record.update(body)
        record["update_time"] = self.now
        return _json(200, record)

    def _delete_source(self, source_id: str) -> httpx.Response:
        if source_id not in self.sources:
            return _error(404, "NOT_FOUND", f"no such source: sources/{source_id}")
        del self.sources[source_id]
        self.snippets.pop(source_id, None)
        return _json(200, {})

    # Runs, merge and finish.

    def _start_run(self, source_id: str) -> httpx.Response:
        """Starts a run; a newer run supersedes the source's running one."""
        if source_id not in self.sources:
            return _error(404, "NOT_FOUND", f"no such source: sources/{source_id}")
        for run in self.runs.values():
            if run["source_id"] == source_id and run["state"] == "RUNNING":
                run["state"] = "SUPERSEDED"
        self._run_count += 1
        run = {
            "name": f"sources/{source_id}/runs/{self._run_count}",
            "run_id": str(self._run_count),
            "source_id": source_id,
            "state": "RUNNING",
            "create_time": self.now,
            "finish_time": None,
            "dropped_count": 0,
            "items": {},
            **{count: 0 for count in _COUNTS},
        }
        self.runs[run["run_id"]] = run
        return _json(200, self._run_view(run))

    def _run_view(self, run: dict) -> dict:
        """The SyncRun the API returns: the record without its private items."""
        return {key: value for key, value in run.items() if key != "items"}

    def _run_outcome_count(self, outcome: str) -> str:
        return f"{outcome.split('_')[0].lower()}_count"

    def _merge(self, source_id: str, body: dict) -> httpx.Response:
        if source_id not in self.sources:
            return _error(404, "NOT_FOUND", f"no such source: sources/{source_id}")
        if self.error_queue:
            queued = self.error_queue.pop(0)
            status, code = queued[0], queued[1]
            if status == 0:
                raise httpx.ConnectError("injected by the test kit", request=None)
            response = _error(status, code, "injected by the test kit")
            if len(queued) > 2:
                response.headers.update(queued[2])
            return response
        run = self.runs.get(str(body.get("run_id", "")))
        if run is None or run["source_id"] != source_id:
            return _error(404, "NOT_FOUND", f"no such run: {body.get('run_id')}")
        if run["state"] != "RUNNING":
            return _error(400, "FAILED_PRECONDITION", f"run {run['run_id']} is {run['state']}")
        items = body.get("items")
        if not isinstance(items, list):
            return _error(400, "INVALID_ARGUMENT", "items is required")
        unknown = sorted(set(body) - _REQUEST_FIELDS)
        if unknown:
            return _error(400, "INVALID_ARGUMENT", f"unknown request fields: {unknown}")
        if len(items) > self.max_merge_items:
            return _error(
                400,
                "INVALID_ARGUMENT",
                f"{len(items)} items exceed the source's max_merge_items of {self.max_merge_items}",
            )
        for item in items:
            problem = self._check_item(item)
            if problem is not None:
                return problem
        usable = [
            item["external_id"]
            for item in items
            if isinstance(item.get("external_id"), str) and item["external_id"]
        ]
        if len(set(usable)) != len(usable):
            return _error(400, "INVALID_ARGUMENT", "an external_id appears twice in the request")
        if self.not_attempt_calls > 0:
            self.not_attempt_calls -= 1
            self.merges.append(items)
            return _json(
                200,
                {
                    "results": [
                        {"external_id": external_id, "outcome": "NOT_ATTEMPTED"}
                        for external_id in usable
                    ]
                },
            )
        stored = self.snippets[source_id]
        results = []
        for position, item in enumerate(items):
            raw_id = item.get("external_id")
            external_id = raw_id if isinstance(raw_id, str) else ""
            snippet = item.get("snippet")
            incoming = snippet if isinstance(snippet, dict) else {}
            update_time = item.get("source_update_time")
            value_problem = self._value_problem(item)
            outcome = self.outcome_overrides.get(external_id) or None
            if (
                self.not_attempt_last
                and len(items) > self.not_attempt_last
                and position >= len(items) - self.not_attempt_last
            ):
                results.append({"external_id": external_id, "outcome": "NOT_ATTEMPTED"})
                continue
            if value_problem is not None and outcome is None:
                outcome = "FAILED"
            if outcome is None:
                existing = stored.get(external_id)
                if existing is None:
                    outcome = "CREATED"
                elif _older(update_time, existing["source_update_time"]):
                    outcome = "STALE"
                elif incoming == existing["snippet"]:
                    outcome = "UNCHANGED"
                else:
                    outcome = "REPLACED"
            result = {"external_id": external_id, "outcome": outcome}
            if outcome in ("FAILED", "NOT_ATTEMPTED"):
                # No name and no content_hash, per the API's MergeResult.
                if outcome == "FAILED":
                    result["error_code"] = "INVALID_ARGUMENT"
                    result["message"] = value_problem or "forced FAILED by the test kit"
                results.append(result)
                run["items"][external_id] = outcome == "FAILED"
                if outcome == "FAILED":
                    run["failed_count"] += 1
                continue
            existing = stored.get(external_id)
            if outcome in ("CREATED", "REPLACED"):
                # New content gets a new name.
                name = f"snippets/{uuids.uuid4().hex}"
                content_hash = _content_hash(incoming)
            else:  # UNCHANGED or STALE: the stored snippet, name and hash.
                name = existing["name"]
                content_hash = existing["content_hash"]
            result["name"] = name
            result["content_hash"] = content_hash
            results.append(result)
            run["items"][external_id] = True
            if outcome == "STALE":
                continue
            stored[external_id] = {
                "name": name,
                "snippet": incoming,
                "source_update_time": update_time,
                "content_hash": content_hash,
            }
            run[self._run_outcome_count(outcome)] += 1
        self.merges.append(items)
        return _json(200, {"results": results})

    def _check_item(self, item: object) -> httpx.Response | None:
        """The structure checks that fail the whole request: a non-object
        item, a page item, or an unknown field at any level (link keys
        included). A missing or malformed external_id or snippet, and every
        value problem, are per-item failures, answered by
        :meth:`_value_problem`."""
        if not isinstance(item, dict):
            return _error(400, "INVALID_ARGUMENT", "each item must be an object")
        if "page" in item:
            return _error(400, "INVALID_ARGUMENT", "page items are not part of a merge")
        unknown = sorted(set(item) - _ITEM_FIELDS)
        if unknown:
            return _error(400, "INVALID_ARGUMENT", f"unknown item fields: {unknown}")
        snippet = item.get("snippet")
        if isinstance(snippet, dict):
            unknown = sorted(set(snippet) - _SNIPPET_FIELDS)
            if unknown:
                return _error(400, "INVALID_ARGUMENT", f"unknown snippet fields: {unknown}")
            links = snippet.get("asset_links")
            if isinstance(links, list):
                for link in links:
                    if isinstance(link, dict):
                        unknown = sorted(set(link) - LINK_FIELDS)
                        if unknown:
                            return _error(
                                400, "INVALID_ARGUMENT", f"unknown asset link fields: {unknown}"
                            )
        return None

    @staticmethod
    def _value_problem(item: dict) -> str | None:
        """The value checks the parser answers per item, as FAILED: a missing
        or empty or over-long external_id, a missing or non-object snippet, a
        non-string source_update_time, the display_name, body and synonym
        limits, and the links' values - a bad category or asset_type, a
        missing asset_id, or more than 50 links."""
        external_id = item.get("external_id")
        if not isinstance(external_id, str) or not external_id:
            return "external_id is required"
        if _utf16_units(external_id) > 512:
            return "external_id must be at most 512 UTF-16 code units"
        snippet = item.get("snippet")
        if not isinstance(snippet, dict):
            return "snippet is required"
        if "source_update_time" in item and not isinstance(item["source_update_time"], str):
            return "source_update_time must be a string"
        name = snippet.get("display_name")
        if not isinstance(name, str) or not 1 <= _utf16_units(name) <= 200:
            return "display_name must be 1-200 UTF-16 code units"
        body = snippet.get("body")
        if body is not None and (not isinstance(body, str) or len(body.encode()) > 32 * 1024):
            return "body must be Markdown of at most 32 KiB"
        synonyms = snippet.get("synonyms")
        if synonyms is not None:
            if not isinstance(synonyms, list) or len(synonyms) > _MAX_SYNONYMS:
                return f"synonyms must be a list of at most {_MAX_SYNONYMS}"
            for synonym in synonyms:
                if not isinstance(synonym, str) or not 1 <= _utf16_units(synonym) <= 200:
                    return "each synonym must be 1-200 UTF-16 code units"
        links = snippet.get("asset_links")
        if links is not None:
            if not isinstance(links, list) or len(links) > _MAX_LINKS:
                return f"asset_links must be a list of at most {_MAX_LINKS} links"
            for link in links:
                if not isinstance(link, dict):
                    return "each asset link must be an object"
                if link.get("category") not in CATEGORIES:
                    return f"an asset link category must be one of {sorted(CATEGORIES)}"
                if link.get("asset_type") not in ASSET_TYPES:
                    return f"an asset link asset_type must be one of {sorted(ASSET_TYPES)}"
                if not isinstance(link.get("asset_id"), str) or not link["asset_id"]:
                    return "an asset link needs an asset_id"
        return None

    def _finish(self, source_id: str, run_id: str, request: httpx.Request) -> httpx.Response:
        run = self.runs.get(run_id)
        if run is None or run["source_id"] != source_id:
            return _error(404, "NOT_FOUND", f"no such run: {run_id}")
        if run["state"] != "RUNNING":
            return _error(400, "FAILED_PRECONDITION", f"run {run_id} is {run['state']}")
        force = request.url.params.get("force") == "true"
        stored = self.snippets[source_id]
        kept = {external_id for external_id, sent in run["items"].items() if sent}
        dropped = sorted(set(stored) - kept)
        total = len(stored)
        if not force and len(dropped) > 10 and len(dropped) > 0.75 * total:
            # The server's fail-safe: the run is left FAILED_SAFE, nothing
            # dropped, and the refusal is a 400 FAILED_PRECONDITION.
            run["state"] = "FAILED_SAFE"
            run["dropped_count"] = len(dropped)
            run["finish_time"] = self.now
            return _error(
                400,
                "FAILED_PRECONDITION",
                f"Finishing would drop {len(dropped)} of {total} records",
            )
        for external_id in dropped:
            del stored[external_id]
        run["state"] = "FINISHED"
        run["dropped_count"] = len(dropped)
        run["finish_time"] = self.now
        return _json(200, self._run_view(run))

    # Helpers.

    def _with_latest_run(self, record: dict) -> dict:
        source_id = record["name"].removeprefix("sources/")
        latest = None
        for run in self.runs.values():
            if run["source_id"] == source_id:
                latest = {"run_id": run["run_id"], "state": run["state"]}
        return {**record, "latest_run": latest}

    def _source_id(self, source: str) -> str:
        source_id = source.removeprefix("sources/")
        if source_id not in self.sources:
            raise KeyError(f"no such source: {source}")
        return source_id


def _older(incoming: str | None, stored: str | None) -> bool:
    """Whether the incoming update time is older than the stored one."""
    if incoming is None or stored is None:
        return False
    try:
        return _instant(incoming) < _instant(stored)
    except ValueError:
        return False


def _content_hash(snippet: dict) -> str:
    """A stand-in content hash: the SHA-256 of the snippet's fields, sorted."""
    payload = json.dumps(snippet, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(payload.encode()).hexdigest()
