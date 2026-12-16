"""A JSON Connect client for the ui-new bridge.

``rpc`` sends the same calls the bridge's own Rust tests send: a ``POST`` to
``{base}/uc.v1.{service}/{method}`` with a JSON body and ``Content-Type:
application/json``. A reply that is not HTTP 200 is a Connect error carrying a
lowercase gRPC ``code`` and a ``message``.
"""

from __future__ import annotations

import httpx

_TIMEOUT_SECONDS = 60.0


class BridgeError(RuntimeError):
    """A Connect error reply from the bridge."""

    def __init__(self, status: int, code: str, message: str) -> None:
        super().__init__(f"bridge replied {status} {code}: {message}")
        self.status = status
        self.code = code
        self.message = message


def rpc(base: str, service: str, method: str, body: dict, *, token: str | None = None) -> dict:
    """Send one Connect call, forwarding an optional caller token."""
    headers = {"Content-Type": "application/json", "Connect-Protocol-Version": "1"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    response = httpx.post(
        f"{base.rstrip('/')}/uc.v1.{service}/{method}",
        json=body,
        headers=headers,
        timeout=_TIMEOUT_SECONDS,
    )
    try:
        reply = response.json()
    except ValueError:
        reply = {}
    if response.is_error:
        raise BridgeError(
            response.status_code,
            reply.get("code", "unknown"),
            reply.get("message") or response.text,
        )
    return reply
