"""The ``uc-knowledge`` command line: connector discovery and sync.

``uc-knowledge connectors list`` prints every registered connector;
``uc-knowledge sync <connector> --source sources/<id> | --create-source
"<display name>" [--option key=value ...] [--dry-run]`` publishes a connector's
snippet items to one knowledge source. A dry run reads the connector and prints
its items without contacting the server.
"""

import argparse
import inspect
import os
import sys
import uuid

import httpx

from unitycatalog.knowledge.client import KnowledgeClient
from unitycatalog.knowledge.connectors.framework import (
    OUTCOMES,
    FailedSafeError,
    NotAttemptedError,
    load_connector,
    registered_connectors,
    sync,
    transient,
    validate_items,
)
from unitycatalog.knowledge.errors import KnowledgeApiError


def warn_visible_token(token: str | None, environment: str | None) -> None:
    """Warns when a token was passed as a command-line argument, which other
    local users can read from the process list; the environment variable is
    safer. No warning when the token came from the environment, or was not
    given. Every CLI that takes a token calls this; any other command can too.
    """
    if token is not None and token != environment:
        _err(
            "warning: --token is visible to other local users in the process list; prefer $UC_TOKEN"
        )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="uc-knowledge", description=__doc__.splitlines()[0])
    commands = parser.add_subparsers(dest="command", required=True)

    connectors = commands.add_parser("connectors", help="list the registered connectors")
    connector_commands = connectors.add_subparsers(dest="verb", required=True)
    connector_commands.add_parser("list", help="print each connector's name and description")

    run = commands.add_parser("sync", help="publish a connector's snippets to a source")
    run.add_argument("connector", help="the connector to run, as `connectors list` prints it")
    run.add_argument("--source", help="the knowledge source, sources/{id} or {id}")
    run.add_argument(
        "--create-source",
        dest="create_source",
        help="create a source with this display name and sync to it",
    )
    run.add_argument(
        "--option",
        dest="options",
        action="append",
        default=[],
        metavar="KEY=VALUE",
        help="an option for the connector, repeatable",
    )
    run.add_argument("--dry-run", action="store_true", help="print the items; send nothing")
    run.add_argument("--batch-size", type=int, help="cap the merge batch size")
    run.add_argument("--force", action="store_true", help="skip the fail-safe check at finish")
    run.add_argument("--uri", default="http://localhost:8080", help="the server URI")
    run.add_argument(
        "--token",
        default=os.environ.get("UC_TOKEN"),
        help="the auth token; prefer $UC_TOKEN, which is the default",
    )
    args = parser.parse_args(argv)
    if args.command == "sync":  # only this subcommand takes a token
        warn_visible_token(args.token, os.environ.get("UC_TOKEN"))

    if args.command == "connectors":
        return _list_connectors()
    return _sync(args)


def _list_connectors() -> int:
    listed = 0
    for name, cls, error in registered_connectors():
        if error is not None:
            _err(f"error: connector {name} failed to load: {error}")
        else:
            _out(f"{name}\t{cls.description}")
            listed += 1
    return 0 if listed else 2


def _sync(args: argparse.Namespace) -> int:
    if bool(args.source) == bool(args.create_source):
        _err("error: exactly one of --source and --create-source is required")
        return 2
    try:
        connector = _connector(args.connector, args.options)
    except (TypeError, ValueError) as error:
        _err(f"error: {error}")
        return 2
    if args.dry_run:
        return _dry_run(connector)
    try:
        # One retry layer: the framework's, not the client's. With
        # --create-source the items are read and validated first, so a bad
        # run never leaves an orphan source behind.
        client = KnowledgeClient(args.uri, args.token, max_retries=1)
        source = args.source
        if args.create_source:
            materialized = list(connector.items())
            validate_items(materialized)
            if not materialized and not args.force:
                raise FailedSafeError(
                    400,
                    "FAILED_PRECONDITION",
                    "the run merged no items; finishing it would drop every record the "
                    "source holds. Pass force to finish it anyway",
                )
            # One idempotency key across every retry, so a lost reply (the
            # source was created, the answer was not) returns the same source
            # instead of creating a second one with the same name.
            request_id = str(uuid.uuid4())
            created = transient(
                lambda: client.create_source(args.create_source, request_id=request_id)
            )["name"]
            # Printed at once, so the operator holds the new source even when
            # the sync that follows fails.
            _out(f"source {created}")
            source = created
        run_connector = connector
        if args.create_source:
            run_connector = _FixedItems(materialized)
        summary = sync(
            client,
            source,
            run_connector,
            batch_size=args.batch_size,
            force=args.force,
        )
    except FailedSafeError as error:
        _out(f"FAILED_SAFE: {error.message}")
        return 2
    except NotAttemptedError as error:
        _err(f"error: {error}")
        return 1
    except ValueError as error:
        _err(f"error: {error}")
        return 2
    except (KnowledgeApiError, httpx.TransportError, OSError) as error:
        _err(f"error: {error}")
        return 1
    return _report(connector, summary)


def _connector(name: str, options: list[str]) -> object:
    """The connector built from its accepted options; a bad option lists them."""
    cls = load_connector(name)
    parsed = _options(options)
    try:
        return cls.from_options(**parsed)
    except TypeError:
        accepted = [
            parameter
            for parameter in inspect.signature(cls.from_options).parameters
            if parameter not in ("self", "cls")
        ]
        given = ", ".join(sorted(parsed)) or "none"
        raise ValueError(
            f"connector {name} accepts the options {', '.join(accepted)}; got: {given}"
        ) from None


class _FixedItems:
    """Already-read items, so a validated list is not read twice."""

    def __init__(self, items: list) -> None:
        self._items = items

    def items(self) -> list:
        return self._items


def _dry_run(connector) -> int:
    try:
        items = list(connector.items())
    except (ValueError, OSError) as error:
        _err(f"error: {error}")
        return 2
    for item in items:
        _out(f"{item.external_id}\t{item.display_name}")
    _out(f"{len(items)} snippets")
    _print_skipped(connector)
    return 0


def _report(connector, summary) -> int:
    for outcome in OUTCOMES:
        if summary.counts.get(outcome):
            _out(f"{outcome} {summary.counts[outcome]}")
    for external_id, message in summary.failures:
        _err(f"failed {external_id}: {message}")
    dropped = (summary.run or {}).get("dropped_count", 0)
    if dropped:
        _out(f"dropped {dropped}")
    _print_skipped(connector)
    return 1 if summary.failures else 0


def _print_skipped(connector) -> None:
    for external_id, reason in getattr(connector, "skipped", []):
        _err(f"skipped {external_id}: {reason}")


def _options(pairs: list[str]) -> dict[str, str]:
    options: dict[str, str] = {}
    for pair in pairs:
        key, separator, value = pair.partition("=")
        if not separator or not key:
            raise ValueError(f"a malformed option: {pair!r}; expected key=value")
        options[key] = value
    return options


def _out(line: str) -> None:
    sys.stdout.write(line + "\n")


def _err(line: str) -> None:
    sys.stderr.write(line + "\n")


if __name__ == "__main__":
    sys.exit(main())
