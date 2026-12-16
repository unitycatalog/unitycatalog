"""Errors raised by the knowledge client."""


class KnowledgeApiError(Exception):
    """A knowledge or Unity Catalog REST call answered with an error.

    Attributes:
        status: the HTTP status code.
        error_code: the server's error code, e.g. ``NOT_FOUND``.
        message: the server's error message.
        headers: the response headers, empty when unknown; carries ``Retry-After``
            on a 429, for callers that back off.
    """

    def __init__(self, status: int, error_code: str, message: str, headers=None):
        super().__init__(f"{error_code}: {message} (HTTP {status})")
        self.status = status
        self.error_code = error_code
        self.message = message
        self.headers = headers or {}
