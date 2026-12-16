"""A hand-written httpx client for the Unity Catalog knowledge layer."""

import re
import time
import uuid
from collections.abc import Callable, Iterator
from typing import Any
from urllib.parse import quote

import httpx

from unitycatalog.knowledge.errors import KnowledgeApiError

BASE_PATH = "/api/2.1/unity-catalog"
_PAGE_SIZE = 100
_UNAVAILABLE = 503

# The knowledge API's enum values, as constants for callers that want them.
# Newer servers may add values, so these are the known values, not a check.
ASSET_TYPE_UC_TABLE = "ASSET_TYPE_UC_TABLE"
ASSET_TYPE_ACCOUNT_PAGE = "ASSET_TYPE_ACCOUNT_PAGE"
ASSET_TYPE_EXTERNAL_URL = "ASSET_TYPE_EXTERNAL_URL"
SNIPPET_ASSET_TYPES = (ASSET_TYPE_UC_TABLE, ASSET_TYPE_EXTERNAL_URL)
PAGE_ASSET_TYPES = (ASSET_TYPE_UC_TABLE, ASSET_TYPE_ACCOUNT_PAGE, ASSET_TYPE_EXTERNAL_URL)
ASSET_LINK_CATEGORIES = (
    "SOURCE",
    "RELATED_ASSETS",
    "DATA_MAPPING",
    "CHILD_OF",
    "EQUIVALENT_TO",
    "REPLACES",
    "CHILD_RELATIONSHIP_OF",
    "EQUIVALENT_RELATIONSHIP",
)
PAGE_STATES = ("DRAFT", "PUBLISHED")
PAGE_TYPES = ("DEFAULT", "CLASS", "PROPERTY", "RELATIONSHIP")
MERGE_OUTCOMES = ("CREATED", "REPLACED", "UNCHANGED", "STALE", "NOT_ATTEMPTED", "FAILED")

# The final statement of an export page, carrying the next page token when more remains.
_EXPORT_END_STATEMENT = re.compile(
    r'\[\] a uc:ExportPage(?: ; uc:nextPageToken "([A-Za-z0-9_-]+)")? \.'
)


def escape_filter_value(value: str) -> str:
    """Escape a value for use between quotes in a knowledge filter."""
    return value.replace("\\", "\\\\").replace('"', '\\"')


def _segment(value: str) -> str:
    if not value or value in (".", ".."):
        raise ValueError("A path segment must not be empty, . or ..")
    return quote(value, safe="")


def _raise_for_error(response: httpx.Response) -> None:
    """Raise ``KnowledgeApiError`` for a 4xx or 5xx response, and do nothing otherwise."""
    if not response.is_error:
        return
    try:
        body = response.json()
    except ValueError:
        body = {}
    raise KnowledgeApiError(
        response.status_code,
        body.get("error_code") or "UNKNOWN",
        body.get("message") or response.text,
        headers=response.headers,
    )


class KnowledgeClient:
    """A client for the knowledge APIs and the core Unity Catalog catalog APIs.

    The base path is ``{uri}/api/2.1/unity-catalog``. Connection errors and
    ``503 UNAVAILABLE`` responses (a lock timeout on merge) are retried with
    exponential backoff at 0.5s x 2^n, up to ``max_retries`` attempts in total.
    """

    def __init__(
        self,
        uri: str = "http://localhost:8080",
        token: str | None = None,
        *,
        timeout: float = 60.0,
        transport: httpx.BaseTransport | None = None,
        max_retries: int = 3,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        if max_retries < 1:
            raise ValueError("max_retries counts attempts in total, so it must be at least 1")
        headers = {"Authorization": f"Bearer {token}"} if token else {}
        self._http = httpx.Client(
            base_url=uri.rstrip("/") + BASE_PATH,
            headers=headers,
            timeout=timeout,
            transport=transport,
        )
        self._max_retries = max_retries
        self._sleep = sleep
        self._metastore_id_cache: str | None = None

    def request(
        self, method: str, path: str, *, params: dict | None = None, json: dict | None = None
    ) -> dict:
        """Send one request and return the response body as a dict."""
        response = self._send(method, path, params=params, json=json)
        _raise_for_error(response)
        try:
            return response.json()
        except ValueError:
            if method == "DELETE":
                # Some DELETE endpoints still return text; the client needs no response fields.
                return {}
            raise

    def _send(
        self, method: str, path: str, *, params: dict | None = None, json: dict | None = None
    ) -> httpx.Response:
        """Send with the retry policy, and return the response without judging its status."""
        for attempt in range(self._max_retries):
            try:
                response = self._http.request(method, path, params=params, json=json)
            except httpx.TransportError:
                if attempt == self._max_retries - 1:
                    raise
                self._sleep(0.5 * 2**attempt)
                continue
            if response.status_code == _UNAVAILABLE and attempt < self._max_retries - 1:
                self._sleep(0.5 * 2**attempt)
                continue
            return response

    # Domains and tags.

    def list_domains(self) -> Iterator[dict]:
        yield from self._paginate("/domains", {"page_size": _PAGE_SIZE}, "domains")

    def get_domain(self, domain_id: str) -> dict:
        return self.request("GET", f"/domains/{_segment(domain_id)}")

    def create_domain(
        self,
        domain_id: str | None = None,
        *,
        tag_key: str,
        description: str | None = None,
        subtitle: str | None = None,
        icon: dict | None = None,
        draft: bool = False,
    ) -> dict:
        """Create a domain bound to ``tag_key``, a free-form tag key.

        ``tag_key`` is required and immutable, and unique across domains; it
        need not be in use already. Creating a domain sets no tags: an asset
        joins the domain when it carries a tag with that key. ``domain_id`` is
        optional; the server assigns a UUID when it is omitted. ``icon`` is
        ``{name, color}``.
        """
        body: dict[str, Any] = {"tag_key": tag_key, "draft": draft}
        for key, value in [
            ("description", description),
            ("subtitle", subtitle),
            ("icon", icon),
        ]:
            if value is not None:
                body[key] = value
        params = None if domain_id is None else {"domain_id": domain_id}
        return self.request("POST", "/domains", params=params, json=body)

    def update_domain(self, domain_id: str, fields: dict) -> dict:
        """Update the named fields of a domain; the update mask is the field keys.

        The mask may name draft, icon, subtitle and description. Naming
        tag_key, technical_owner_ids or business_owner_ids is a 400 on the
        server, so the client refuses them here.
        """
        rejected = {"tag_key", "technical_owner_ids", "business_owner_ids"}.intersection(fields)
        if rejected:
            raise ValueError(
                f"Immutable or ignored fields can't be updated: {', '.join(sorted(rejected))}"
            )
        return self.request(
            "PATCH",
            f"/domains/{_segment(domain_id)}",
            params={"update_mask": ",".join(fields)},
            json=fields,
        )

    def delete_domain(self, domain_id: str, *, force: bool = False) -> None:
        self.request(
            "DELETE", f"/domains/{_segment(domain_id)}", params={"force": str(force).lower()}
        )

    def set_tag(
        self, securable: str, full_name: str, tag_key: str, tag_value: str | None = None
    ) -> dict:
        paths = {
            "catalog": "catalogs",
            "schema": "schemas",
            "table": "tables",
            "function": "functions",
        }
        if not isinstance(securable, str) or securable.lower() not in paths:
            raise ValueError(f"Unsupported securable: {securable}")
        path = paths[securable.lower()]
        body = {} if tag_value is None else {"tag_value": tag_value}
        return self.request(
            "PUT", f"/{path}/{_segment(full_name)}/tags/{_segment(tag_key)}", json=body
        )

    def list_tag_assignments(self, tag_key: str) -> Iterator[dict]:
        """Find the direct assignments of ``tag_key``; tags are never inherited."""
        params = {"tag_key": tag_key, "max_results": _PAGE_SIZE}
        yield from self._paginate("/tags", params, "assignments")

    # Knowledge sources, admin only.

    def create_source(
        self,
        display_name: str,
        *,
        description: str | None = None,
        request_id: str | None = None,
    ) -> dict:
        """Create a knowledge source.

        One idempotency ``request_id`` covers the whole create, including
        retries made by the caller: pass one minted outside your retry loop,
        and a lost reply (say a ReadTimeout after the server created the
        source) returns the same source on the retry instead of creating a
        second one. A new UUID is minted when it is omitted.

        Every source endpoint needs a metastore admin; with authorization off,
        every call is allowed.
        """
        body: dict[str, Any] = {"display_name": display_name}
        if description is not None:
            body["description"] = description
        if request_id is None:
            request_id = str(uuid.uuid4())
        return self.request(
            "POST", "/knowledge/sources", params={"request_id": request_id}, json=body
        )

    def get_source(self, source: str) -> dict:
        """Get a source, addressed as ``sources/{id}`` or ``{id}``."""
        return self.request("GET", f"/knowledge/sources/{self._source_id(source)}")

    def update_source(self, source: str, fields: dict) -> dict:
        """Update the named fields of a source; the update mask is the field keys.

        The mask may name display_name and description.
        """
        return self.request(
            "PATCH",
            f"/knowledge/sources/{self._source_id(source)}",
            params={"update_mask": ",".join(fields)},
            json=fields,
        )

    def list_sources(self) -> Iterator[dict]:
        yield from self._paginate("/knowledge/sources", {"page_size": _PAGE_SIZE}, "sources")

    def delete_source(self, source: str) -> None:
        self.request("DELETE", f"/knowledge/sources/{self._source_id(source)}")

    # Sync runs and merge, admin only.

    def start_run(self, source: str) -> dict:
        """Start a sync run and return the new ``SyncRun``."""
        return self.request("POST", f"/knowledge/sources/{self._source_id(source)}/runs")

    def merge(self, source: str, run_id: str, items: list[dict]) -> list[dict]:
        """Merge snippet items into a run; returns one result per item, in request order.

        Each item is ``{external_id, source_update_time?, snippet}``, where the
        snippet carries display_name, body, synonyms and asset_links, sent
        unchanged. Items are snippets only: the server is the validator: a
        page item, or any unknown field, fails the whole request with
        INVALID_ARGUMENT (HTTP 400), raised as ``KnowledgeApiError``. An item
        that links a missing UC table fails alone, with NOT_FOUND.
        """
        response = self.request(
            "POST",
            f"/knowledge/sources/{self._source_id(source)}/merge",
            json={"run_id": run_id, "items": items},
        )
        return response.get("results", [])

    def finish_run(self, source: str, run_id: str, *, force: bool = False) -> dict:
        """Finish a run and return its ``SyncRun``.

        Finishing replaces the source's earlier output: snippets the run
        didn't send are no longer served. Finish refuses to drop more than a
        configured share of the output, ending the run FAILED_SAFE, unless
        ``force`` is set.
        """
        return self.request(
            "POST",
            f"/knowledge/sources/{self._source_id(source)}/runs/{_segment(run_id)}/finish",
            params={"force": str(force).lower()},
        )

    # Pages and page asset links.

    def create_page(
        self,
        domain: str,
        display_name: str,
        *,
        body: str | None = None,
        synonyms: list[str] | None = None,
        description: str | None = None,
        state: str = "DRAFT",
        request_id: str | None = None,
        owner_ids: list[str] | None = None,
        page_type: str | None = None,
        datatype: str | None = None,
        applies_to: str | None = None,
        data_mapping: dict | None = None,
        column: str | None = None,
        origin: str | None = None,
        destination: str | None = None,
        cardinality: str | None = None,
        axioms: str | None = None,
    ) -> dict:
        """Create a page in ``domain``, addressed as ``domains/{id}``.

        ``page_type`` defaults to DEFAULT on the server. CLASS requires a description;
        PROPERTY requires ``datatype`` and ``applies_to``; RELATIONSHIP requires
        ``origin`` and ``destination``. Page references use ``pages/{id}``.
        ``data_mapping`` carries ``asset_type`` and ``asset_id`` of a class mapping,
        a UC table. ``owner_ids`` holds at most one principal email and defaults to
        the caller. Type and reference validation is left to the server.
        """
        body_: dict[str, Any] = {"domain": domain, "display_name": display_name, "state": state}
        for key, value in [
            ("body", body),
            ("synonyms", synonyms),
            ("description", description),
            ("owner_ids", owner_ids),
            ("page_type", page_type),
            ("datatype", datatype),
            ("applies_to", applies_to),
            ("data_mapping", data_mapping),
            ("column", column),
            ("origin", origin),
            ("destination", destination),
            ("cardinality", cardinality),
            ("axioms", axioms),
        ]:
            if value is not None:
                body_[key] = value
        # One request_id per call, reused across retry attempts, as for sources.
        if request_id is None:
            request_id = str(uuid.uuid4())
        return self.request(
            "POST", "/knowledge/pages", params={"request_id": request_id}, json=body_
        )

    def get_page(self, name: str) -> dict:
        """Get a page, addressed as ``pages/{id}`` or ``{id}``."""
        return self.request("GET", f"/knowledge/pages/{self._record_id(name, 'pages')}")

    def list_pages(
        self,
        filter: str | None = None,
        *,
        page_type: str | None = None,
        applies_to: str | None = None,
        origin: str | None = None,
        destination: str | None = None,
    ) -> Iterator[dict]:
        """List pages, ANDing quoted typed fields with any raw ``filter``.

        References use ``pages/{id}``. Use the raw filter for domain and state terms. A raw filter
        naming a field also supplied as a keyword is sent alongside it, and both clauses apply.
        """
        clauses = [
            f'{key} = "{escape_filter_value(value)}"'
            for key, value in [
                ("page_type", page_type),
                ("applies_to", applies_to),
                ("origin", origin),
                ("destination", destination),
            ]
            if value is not None
        ]
        if clauses:
            filter = " AND ".join([filter, *clauses] if filter else clauses)
        params: dict[str, Any] = {"page_size": _PAGE_SIZE}
        if filter is not None:
            params["filter"] = filter
        yield from self._paginate("/knowledge/pages", params, "pages")

    def update_page(self, name: str, fields: dict) -> dict:
        """Update the named fields of a page; the update mask is the field keys.

        The mask may name display_name, body, synonyms, description, state,
        owner_ids and the typed fields. ``domain`` and ``page_type`` are
        immutable. Include ``None`` to clear an optional field; the server
        validates the update.
        """
        return self.request(
            "PATCH",
            f"/knowledge/pages/{self._record_id(name, 'pages')}",
            params={"update_mask": ",".join(fields)},
            json=fields,
        )

    def delete_page(self, name: str) -> None:
        self.request("DELETE", f"/knowledge/pages/{self._record_id(name, 'pages')}")

    def create_page_asset_link(
        self,
        page: str,
        category: str,
        asset_type: str,
        asset_id: str,
        *,
        asset_scope_id: str | None = None,
    ) -> dict:
        """Link an asset to a page. Omitting ``asset_scope_id`` uses the metastore ID.

        ``asset_scope_id`` is the metastore ID for every asset type. CLASS pages
        use DATA_MAPPING for UC tables, and CHILD_OF, EQUIVALENT_TO or REPLACES
        for pages. RELATIONSHIP pages use CHILD_RELATIONSHIP_OF or
        EQUIVALENT_RELATIONSHIP for pages. Categories and asset types are passed
        through, including values added by newer servers.
        """
        if asset_scope_id is None:
            asset_scope_id = self._metastore_id()
        return self.request(
            "POST",
            self._page_links_path(page, category),
            json={"asset_type": asset_type, "asset_scope_id": asset_scope_id, "asset_id": asset_id},
        )

    def list_page_asset_links(self, page: str, category: str) -> Iterator[dict]:
        yield from self._paginate(
            self._page_links_path(page, category), {"page_size": _PAGE_SIZE}, "asset_links"
        )

    # Admin snippet reads.

    def get_snippet(self, name: str) -> dict:
        """Get a snippet, addressed as ``snippets/{id}`` or ``{id}``.

        Needs a metastore admin; anyone else gets PERMISSION_DENIED (403),
        raised as ``KnowledgeApiError``.
        """
        return self.request("GET", f"/knowledge/snippets/{self._record_id(name, 'snippets')}")

    def list_snippets(self, filter: str | None = None, *, page_size: int = 100) -> Iterator[dict]:
        """List snippets newest first.

        Needs a metastore admin; anyone else gets PERMISSION_DENIED (403),
        raised as ``KnowledgeApiError``. The filter takes source, domain and
        table.
        """
        params = {"page_size": page_size}
        if filter is not None:
            params["filter"] = filter
        yield from self._paginate("/knowledge/snippets", params, "snippets")

    # Admin Turtle export.

    def export_turtle(self, filter: str | None = None) -> str:
        """Export domains, pages and page asset links as Turtle text.

        Needs a metastore admin; anyone else gets PERMISSION_DENIED (403),
        raised as ``KnowledgeApiError``. The export is paged: each page's
        final statement carries the next page token when more remains. This
        method follows the tokens, strips each page's end statement and
        returns the text with one end statement, so the result is a single
        Turtle document. The filter takes domain and page_type.
        """
        parts: list[str] = []
        seen: set[str] = set()
        token: str | None = None
        while True:
            params: dict[str, Any] = {"format": "TURTLE"}
            if filter is not None:
                params["filter"] = filter
            if token is not None:
                params["page_token"] = token
            response = self._send("GET", "/knowledge/export", params=params)
            _raise_for_error(response)
            page = response.text
            if not page.endswith("\n"):
                raise ValueError("An export page must end with a newline")
            lines = page.split("\n")[:-1]
            match = _EXPORT_END_STATEMENT.fullmatch(lines[-1]) if lines else None
            if match is None:
                raise ValueError("An export page is missing its ExportPage statement")
            parts.append("".join(line + "\n" for line in lines[:-1]))
            token = match.group(1)
            if token is None:
                return "".join(parts) + "[] a uc:ExportPage .\n"
            if token in seen:
                raise ValueError(f"The export repeated the page token {token}")
            seen.add(token)

    # Core Unity Catalog reads and creates.

    def list_catalogs(self) -> Iterator[dict]:
        yield from self._paginate("/catalogs", {"max_results": _PAGE_SIZE}, "catalogs")

    def generate_temporary_table_credentials(self, table_id: str, operation: str) -> None:
        """Ask UC whether the token may use a table's data, as ``READ`` or ``READ_WRITE``.

        Returns only on status exactly 200. The body carries storage credentials,
        so it is never parsed or kept. Any other status raises ``KnowledgeApiError``
        with that status: a denial is 403, and a 2xx or 3xx that is not 200 is
        ``UNEXPECTED_STATUS``.
        """
        response = self._send(
            "POST",
            "/temporary-table-credentials",
            json={"table_id": table_id, "operation": operation},
        )
        if response.status_code == 200:
            return
        _raise_for_error(response)
        raise KnowledgeApiError(
            response.status_code,
            "UNEXPECTED_STATUS",
            f"expected 200 from the credential check, got {response.status_code}",
        )

    def get_table(self, full_name: str) -> dict:
        return self.request("GET", f"/tables/{_segment(full_name)}")

    def get_function(self, full_name: str) -> dict:
        return self.request("GET", f"/functions/{_segment(full_name)}")

    def list_schemas(self, catalog: str) -> Iterator[dict]:
        yield from self._paginate(
            "/schemas", {"catalog_name": catalog, "max_results": _PAGE_SIZE}, "schemas"
        )

    def list_tables(self, catalog: str, schema: str) -> Iterator[dict]:
        params = {"catalog_name": catalog, "schema_name": schema, "max_results": _PAGE_SIZE}
        yield from self._paginate("/tables", params, "tables")

    def create_catalog(self, name: str, *, comment: str | None = None) -> dict:
        body: dict[str, Any] = {"name": name}
        if comment is not None:
            body["comment"] = comment
        return self.request("POST", "/catalogs", json=body)

    def create_schema(self, catalog: str, name: str, *, comment: str | None = None) -> dict:
        body: dict[str, Any] = {"catalog_name": catalog, "name": name}
        if comment is not None:
            body["comment"] = comment
        return self.request("POST", "/schemas", json=body)

    def create_table(self, body: dict) -> dict:
        return self.request("POST", "/tables", json=body)

    # Helpers.

    @staticmethod
    def _source_id(source: str) -> str:
        return KnowledgeClient._record_id(source, "sources")

    @staticmethod
    def _record_id(name: str, prefix: str) -> str:
        record_id = name.removeprefix(f"{prefix}/")
        if "/" in record_id:
            raise ValueError(f"Expected {prefix}/{{id}} or a single id")
        return _segment(record_id)

    def _page_links_path(self, page: str, category: str) -> str:
        page_id = self._record_id(page, "pages")
        return f"/knowledge/pages/{page_id}/asset-link-categories/{category}/asset-links"

    def _metastore_id(self) -> str:
        """The metastore ID from ``metastore_summary``, fetched once per client."""
        if self._metastore_id_cache is None:
            self._metastore_id_cache = self.request("GET", "/metastore_summary")["metastore_id"]
        return self._metastore_id_cache

    def _paginate(self, path: str, params: dict, key: str) -> Iterator[dict]:
        while True:
            response = self.request("GET", path, params=params)
            yield from response.get(key, [])
            next_page_token = response.get("next_page_token")
            if not next_page_token:
                return
            params = {**params, "page_token": next_page_token}
