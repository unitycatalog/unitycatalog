"""The connector framework and the connectors that ship with it.

A connector is registered through the ``unitycatalog.knowledge.connectors``
entry-point group; see ``framework`` for the contract and
``CONTRIBUTING-connectors.md`` for the guide.
"""

from unitycatalog.knowledge.connectors.framework import (
    Connector,
    FailedSafeError,
    NotAttemptedError,
    SnippetItem,
    SyncSummary,
    is_fail_safe_refusal,
    iter_connectors,
    load_connector,
    sync,
    transient,
)

__all__ = [
    "Connector",
    "FailedSafeError",
    "NotAttemptedError",
    "SnippetItem",
    "SyncSummary",
    "is_fail_safe_refusal",
    "iter_connectors",
    "load_connector",
    "sync",
    "transient",
]
