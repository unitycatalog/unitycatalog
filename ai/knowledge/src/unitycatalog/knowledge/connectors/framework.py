"""The connector framework: a connector turns local content into snippet items,
and ``sync`` publishes them to one knowledge source as a single run.

A connector is discovered through the ``unitycatalog.knowledge.connectors``
entry-point group and yields :class:`SnippetItem` values; ``sync`` starts a run,
merges the items in batches of at most the source's ``max_merge_items``,
retries transient errors with backoff, re-sends items the server answered
NOT_ATTEMPTED, finishes the run, and returns a summary of the outcomes. See
``CONTRIBUTING-connectors.md`` for how to write, test and register a connector.
"""

import json
import time
from abc import ABC, abstractmethod
from collections import deque
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from importlib.metadata import entry_points

import httpx

from unitycatalog.knowledge.client import KnowledgeClient
from unitycatalog.knowledge.errors import KnowledgeApiError

#: The entry-point group connectors are discovered through.
ENTRY_POINT_GROUP = "unitycatalog.knowledge.connectors"

#: The merge outcomes, in report order.
OUTCOMES = ("CREATED", "UNCHANGED", "REPLACED", "STALE", "NOT_ATTEMPTED", "FAILED")

#: Used when a source record carries no ``max_merge_items``; the batch
#: stays within the source's limit otherwise.
DEFAULT_MAX_MERGE_ITEMS = 500

#: The byte cap on one merge request.
MAX_BATCH_BYTES = 8 << 20

#: The longest a retry waits on a server-provided ``Retry-After``.
RETRY_AFTER_CAP = 30.0

#: The longest sync waits on no-progress NOT_ATTEMPTED backoff in total.
MAX_BACKOFF = 300.0

_MAX_DISPLAY_NAME = 200  # UTF-16 code units


class FailedSafeError(KnowledgeApiError):
    """The run ended FAILED_SAFE: finish refused to drop a large share of the
    source's records (or the run merged no items), so nothing was dropped."""


class NotAttemptedError(RuntimeError):
    """An item was answered ``NOT_ATTEMPTED`` on ``max_retries`` attempts within
    one sync — a stretch of merges in which it never succeeded — so the run was
    left unfinished."""


@dataclass(frozen=True)
class SnippetItem:
    """One snippet to merge: the connector's content, in the merge item's shape.

    Attributes:
        external_id: the connector's stable identity for this snippet. It names
            the same content across runs, so a run replaces (or leaves alone)
            the record it names; it must be unique within one sync.
        display_name: 1-200 UTF-16 code units; the snippet's title.
        body: optional Markdown, at most 32 KiB. Any SQL belongs in fenced code
            blocks.
        synonyms: at most 50, each 1-200 characters.
        asset_links: 0-50 links, each ``{category, asset_type, asset_id}`` with
            ``category`` SOURCE or RELATED_ASSETS and ``asset_type``
            ASSET_TYPE_UC_TABLE or ASSET_TYPE_EXTERNAL_URL. UC tables are named
            by their full name; the server fills the scope.
        source_update_time: optional RFC 3339 time; when the content changed
            upstream. An item older than the stored snippet is answered STALE.
    """

    external_id: str
    display_name: str
    body: str | None = None
    synonyms: list[str] | None = None
    asset_links: list[dict] | None = None
    source_update_time: str | None = None

    def to_merge_item(self) -> dict:
        """The item as the merge endpoint takes it, optional fields omitted."""
        snippet: dict = {"display_name": self.display_name}
        if self.body is not None:
            snippet["body"] = self.body
        if self.synonyms is not None:
            snippet["synonyms"] = self.synonyms
        if self.asset_links is not None:
            snippet["asset_links"] = self.asset_links
        item: dict = {"external_id": self.external_id, "snippet": snippet}
        if self.source_update_time is not None:
            item["source_update_time"] = self.source_update_time
        return item


class Connector(ABC):
    """A source of snippet items, named for discovery through the entry-point
    group :data:`ENTRY_POINT_GROUP`.

    ``name`` and ``description`` are class attributes: the name is the value the
    CLI is called with, and the description is what ``connectors list`` prints.
    ``items`` may be a generator; it is consumed once per sync. ``from_options``
    builds a connector from the CLI's ``--option key=value`` strings; a connector
    that takes no options needs no override.
    """

    name: str
    description: str

    @abstractmethod
    def items(self) -> Iterable[SnippetItem]:
        """Every snippet the connector publishes, in a stable order."""

    @classmethod
    def from_options(cls, **options: str) -> "Connector":
        if options:
            raise ValueError(f"{cls.__name__} takes no options")
        return cls()


@dataclass
class SyncSummary:
    """What one sync run did.

    Attributes:
        source: the source the run belongs to, as ``sources/{id}``.
        counts: one entry per final merge outcome, zero-filled, in OUTCOMES
            order. A NOT_ATTEMPTED result is not final: the item is re-sent, and
            its final outcome is what the run reports.
        failures: (external_id, message) for every item finally answered
            FAILED, in merge order.
        run: the finished run.
    """

    source: str
    counts: dict[str, int]
    failures: list[tuple[str, str]]
    run: dict | None = None


def sync(
    client: KnowledgeClient,
    source: str,
    connector: Connector,
    *,
    batch_size: int | None = None,
    force: bool = False,
    max_retries: int = 3,
    max_batch_bytes: int = MAX_BATCH_BYTES,
    max_backoff: float = MAX_BACKOFF,
    sleep: Callable[[float], None] = time.sleep,
) -> SyncSummary:
    """Publish ``connector``'s items to ``source`` as one run, and return the summary.

    The items are merged in batches of at most the source's ``max_merge_items``
    (``batch_size`` caps them further) and ``max_batch_bytes`` of JSON per
    request. Every external_id is checked for duplicates before the run starts.
    A transient error — a transport error, a 429 or any 5xx — is retried with
    backoff: a server-provided ``Retry-After`` is honored up to
    :data:`RETRY_AFTER_CAP` seconds, else 0.5s x 2^n, up to ``max_retries``
    attempts in this layer; build the client with ``max_retries=1`` (as the CLI
    and the generator do) so this is the only retry layer, or a persistent 503
    makes up to ``max_retries`` x the client's own attempts requests. Any other
    error propagates with the run left unfinished.

    An item answered NOT_ATTEMPTED is re-queued into later merges. While a
    merge makes no progress the framework backs off — each sleep at most
    :data:`RETRY_AFTER_CAP` seconds, and at most ``max_backoff`` seconds in
    total — and an item answered NOT_ATTEMPTED ``max_retries`` times within
    one no-progress streak (progress clears the strikes) raises
    :class:`NotAttemptedError` with the run left unfinished, so the source's
    records survive it; that still terminates, because a progressing merge
    finalizes at least one item. A run that merged no items is not finished
    without ``force`` (it would drop every record the source holds); finish is
    refused the same way when the server refuses it with a fail-safe error or
    ends the run FAILED_SAFE, raising :class:`FailedSafeError`.
    """
    if max_retries < 1:
        raise ValueError("max_retries counts attempts in total, so it must be at least 1")
    if batch_size is not None and batch_size < 1:
        raise ValueError("batch_size must be at least 1")

    def attempt(what: Callable[[], object]) -> object:
        return transient(what, max_retries=max_retries, sleep=sleep)

    items = list(connector.items())
    validate_items(items)
    if not items and not force:
        # Finishing an empty run would drop every record the source holds, so
        # no run is started at all.
        raise FailedSafeError(
            400,
            "FAILED_PRECONDITION",
            "the run merged no items; finishing it would drop every record the "
            "source holds. Pass force to finish it anyway",
        )

    record = attempt(lambda: client.get_source(source))
    max_merge = record.get("max_merge_items") or DEFAULT_MAX_MERGE_ITEMS
    size = max_merge if batch_size is None else min(batch_size, max_merge)

    run = attempt(lambda: client.start_run(source))
    run_id = run["run_id"]
    payloads = [snippet.to_merge_item() for snippet in items]
    sizes = [len(json.dumps(payload).encode()) for payload in payloads]
    position = {snippet.external_id: index for index, snippet in enumerate(items)}

    pending: deque[int] = deque(range(len(items)))
    strikes: dict[str, int] = {}  # NOT_ATTEMPTED answers within the current streak
    backoff_level = 0
    waited = 0.0
    final: dict[str, dict] = {}
    while pending:
        batch: list[int] = []
        batch_bytes = 0
        while pending and len(batch) < size:
            index = pending[0]
            if batch and batch_bytes + sizes[index] > max_batch_bytes:
                break
            batch.append(pending.popleft())
            batch_bytes += sizes[index]
        results = attempt(
            lambda chosen=batch: client.merge(source, run_id, [payloads[i] for i in chosen])
        )
        not_attempted: list[str] = []
        progressed = False
        for result in results:
            external_id = result["external_id"]
            outcome = result.get("outcome") or "FAILED"
            if outcome == "NOT_ATTEMPTED":
                not_attempted.append(external_id)
            else:
                progressed = True
                final[external_id] = {**result, "outcome": outcome}
        if not_attempted:
            if progressed:
                # Progress clears the streak first: no strike is counted, no
                # earlier strike raises, and the retry goes at once without a
                # sleep. Termination holds, because each progressing merge
                # finalizes at least one item.
                backoff_level = 0
                waited = 0.0
                strikes.clear()
            else:
                for external_id in not_attempted:
                    strikes[external_id] = strikes.get(external_id, 0) + 1
                    if strikes[external_id] >= max_retries:
                        raise NotAttemptedError(
                            f"Server answered NOT_ATTEMPTED {strikes[external_id]} times for "
                            f"external_id {external_id}; the run was left unfinished"
                        )
                backoff_level += 1
                delay = min(0.5 * 2 ** (backoff_level - 1), RETRY_AFTER_CAP)
                if waited + delay > max_backoff:
                    raise NotAttemptedError(
                        f"the server answered NOT_ATTEMPTED for {len(not_attempted)} items and "
                        f"no merge made progress for {waited:.0f}s of backoff; the run was "
                        "left unfinished"
                    )
                waited += delay
                sleep(delay)
            pending.extend(position[external_id] for external_id in not_attempted)

    try:
        run = attempt(lambda: client.finish_run(source, run_id, force=force))
    except KnowledgeApiError as error:
        if is_fail_safe_refusal(error):
            raise FailedSafeError(error.status, error.error_code, error.message) from error
        raise
    state = run.get("state")
    if state == "FAILED_SAFE":
        # A server that ends the run FAILED_SAFE with a 200 reply, as the yaml
        # describes it; the server today answers 400 instead, handled above.
        dropped = run.get("dropped_count", "all")
        raise FailedSafeError(
            400,
            "FAILED_PRECONDITION",
            f"Finishing would drop {dropped} records; the run ended FAILED_SAFE",
        )
    if state != "FINISHED":
        raise KnowledgeApiError(409, "FAILED_PRECONDITION", f"run {run_id} ended {state}")
    return _summary(source, final, run)


def validate_items(items: list) -> None:
    """Rejects duplicate external_ids, before any run starts or any source is
    created."""
    seen: set[str] = set()
    for snippet in items:
        if snippet.external_id in seen:
            raise ValueError(f"Duplicate external_id: {snippet.external_id}")
        seen.add(snippet.external_id)


def _summary(source: str, final: dict[str, dict], run: dict) -> SyncSummary:
    counts = {outcome: 0 for outcome in OUTCOMES}
    failures: list[tuple[str, str]] = []
    for result in final.values():
        outcome = result["outcome"]
        counts[outcome] = counts.get(outcome, 0) + 1
        if outcome == "FAILED":
            message = f"{result.get('error_code', '')} {result.get('message', '')}".strip()
            failures.append((result["external_id"], message or "FAILED"))
    return SyncSummary(source=source, counts=counts, failures=failures, run=run)


def _delay(error: Exception, tries: int) -> float:
    """The backoff before the next attempt: the server's Retry-After, capped,
    else 0.5s x 2^n."""
    value = getattr(error, "headers", {}).get("Retry-After")
    if value is not None:
        try:
            return max(0.0, min(float(value), RETRY_AFTER_CAP))
        except ValueError:
            pass
    return 0.5 * 2**tries


def transient(
    what: Callable[[], object],
    *,
    max_retries: int = 3,
    sleep: Callable[[float], None] = time.sleep,
) -> object:
    """Run ``what`` with the framework's retry policy, for calls outside
    :func:`sync` — a client built with ``max_retries=1`` leaves retrying to
    this layer.

    A transport error, a 429 or any 5xx is retried with backoff — a
    server-provided ``Retry-After`` honored up to :data:`RETRY_AFTER_CAP`
    seconds, else 0.5s x 2^n — up to ``max_retries`` attempts in total; any
    other error propagates at once.
    """
    for tries in range(max_retries):
        try:
            return what()
        except (httpx.TransportError, KnowledgeApiError) as error:
            retry = (
                isinstance(error, httpx.TransportError)
                or error.status == 429
                or error.status >= 500
            )
            if not retry or tries == max_retries - 1:
                raise
            sleep(_delay(error, tries))


def is_fail_safe_refusal(error: KnowledgeApiError) -> bool:
    """Whether a finish error is the fail-safe refusal.

    The server refuses a fail-safe finish with 400 FAILED_PRECONDITION and a
    message that starts with "Finishing would drop". Finishing an expired or
    superseded run also returns FAILED_PRECONDITION, with a different message,
    so the message tells them apart.
    """
    return (
        error.status == 400
        and error.error_code == "FAILED_PRECONDITION"
        and error.message.startswith("Finishing would drop")
    )


def iter_connectors() -> Iterator[tuple[str, type[Connector]]]:
    """Every registered connector that loads, as (name, class), sorted by name."""
    for name, cls, error in registered_connectors():
        if error is None:
            yield name, cls


def registered_connectors() -> Iterator[tuple[str, type[Connector] | None, Exception | None]]:
    """Every registered connector as (name, class, error): a connector whose
    module fails to import comes back with its error instead of its class, so a
    listing can report it instead of stopping."""
    for point in sorted(entry_points(group=ENTRY_POINT_GROUP), key=lambda p: p.name):
        try:
            yield point.name, point.load(), None
        except Exception as error:
            # A broken connector is reported, not raised: a listing shows it.
            yield point.name, None, error


def load_connector(name: str) -> type[Connector]:
    """The connector class registered as ``name``.

    Raises:
        ValueError: no connector is registered under that name.
    """
    for point in entry_points(group=ENTRY_POINT_GROUP, name=name):
        return point.load()
    raise ValueError(f"unknown connector: {name}")


def clip_utf16(text: str, limit: int = _MAX_DISPLAY_NAME) -> str:
    """Clip ``text`` to ``limit`` UTF-16 code units, on a character boundary."""
    encoded = text.encode("utf-16-le")
    if len(encoded) <= 2 * limit:
        return text
    if limit <= 0:
        return ""
    # Dropping an incomplete final surrogate keeps the prefix valid.
    prefix = encoded[: 2 * (limit - 1)].decode("utf-16-le", errors="ignore")
    return prefix + "…"


def rfc3339_utc(moment: datetime) -> str:
    """An RFC 3339 UTC time string; naive datetimes are taken as UTC."""
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=UTC)
    return moment.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
