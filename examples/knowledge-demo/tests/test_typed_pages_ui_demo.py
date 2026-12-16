"""The typed-page UI demo loader against an in-memory knowledge server, and the
``run_demo.sh typed-pages-ui`` command around it.

The fake server answers the routes the loader calls behind ``httpx.MockTransport``
and records every write, so the tests can assert exactly what was written.
"""

from __future__ import annotations

import json
import os
import re
import socket
import subprocess
import sys
import time
import uuid
from pathlib import Path

import generate_showcase as showcase
import httpx
import load_typed_pages_ui as typed
import pytest
from test_run_demo_lifecycle import RUN_DEMO, _stub_demo
from unitycatalog.knowledge.client import BASE_PATH, KnowledgeClient

pytestmark = pytest.mark.ontology

NAMESPACE = "https://unitycatalog.io/ns/knowledge#"
OWL = "http://www.w3.org/2002/07/owl#"
EXAMPLE = "https://unitycatalog.io/ns/examples/ontology-demo#"
DOMAIN = "domains/ontology-demo"
PAGE_TYPES = {"DEFAULT", "CLASS", "PROPERTY", "RELATIONSHIP"}
DATATYPES = {"STRING", "INT", "DECIMAL", "FLOAT", "BOOLEAN", "DATE", "DATETIME", "URI"}
CARDINALITIES = {"MANY_TO_ONE", "ONE_TO_ONE", "ONE_TO_MANY", "MANY_TO_MANY"}
LINK_RULES = {
    "DATA_MAPPING": ("CLASS", {"ASSET_TYPE_UC_TABLE"}),
    "CHILD_OF": ("CLASS", {"ASSET_TYPE_ACCOUNT_PAGE"}),
    "EQUIVALENT_TO": ("CLASS", {"ASSET_TYPE_ACCOUNT_PAGE"}),
    "REPLACES": ("CLASS", {"ASSET_TYPE_ACCOUNT_PAGE"}),
    "CHILD_RELATIONSHIP_OF": ("RELATIONSHIP", {"ASSET_TYPE_ACCOUNT_PAGE"}),
    "EQUIVALENT_RELATIONSHIP": ("RELATIONSHIP", {"ASSET_TYPE_ACCOUNT_PAGE"}),
}
SHOWCASE_TABLES = {
    f"{showcase.CATALOG}.{name}": (comment, columns)
    for name, comment, _, columns in showcase.TABLE_SPECS
}


class FakeKnowledge:
    """In-memory routes for the calls the loader makes. Writes are recorded in ``writes``."""

    def __init__(self, *, showcase_loaded: bool = True) -> None:
        self.tables: dict[str, dict] = {}
        if showcase_loaded:
            for full_name, (_, columns) in SHOWCASE_TABLES.items():
                self.tables[full_name] = {
                    "table_id": str(uuid.uuid5(uuid.NAMESPACE_URL, full_name)),
                    "full_name": full_name,
                    "columns": [{"name": column[0]} for column in columns],
                }
        self.domains: dict[str, dict] = {}
        self.pages: dict[str, dict] = {}
        self.links: dict[tuple[str, str], list[dict]] = {}
        self.writes: list[tuple[str, str]] = []
        self.write_bodies: list[tuple[str, str, dict]] = []
        self._next = 0

    def transport(self) -> httpx.MockTransport:
        return httpx.MockTransport(self._handle)

    def _new_id(self) -> str:
        self._next += 1
        return f"p{self._next:03d}"

    def _handle(self, request: httpx.Request) -> httpx.Response:
        response = self._route(request)
        # Only successful writes count: a 409 on an existing domain changes nothing.
        if request.method != "GET" and response.is_success:
            path = request.url.path.removeprefix(BASE_PATH)
            body = json.loads(request.content) if request.content else {}
            self.writes.append((request.method, path))
            self.write_bodies.append((request.method, path, body))
        return response

    def _route(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path.removeprefix(BASE_PATH)
        body = json.loads(request.content) if request.content else {}
        params = dict(request.url.params)
        if path == "/metastore_summary":
            return _ok({"metastore_id": "metastore-1"})
        if path.startswith("/tables/"):
            return self._table(path.removeprefix("/tables/"))
        if path == "/domains":
            return self._create_domain(params["domain_id"], body)
        if path.startswith("/domains/"):
            return self._get_domain(path.removeprefix("/domains/"))
        if path == "/knowledge/pages":
            if request.method == "GET":
                return _ok({"pages": self._list_pages(params.get("filter", ""))})
            return self._create_page(body)
        if path.startswith("/knowledge/pages/"):
            return self._page_route(
                request.method, path.removeprefix("/knowledge/pages/"), params, body
            )
        return _error(404, "NOT_FOUND", f"no fake route for {request.method} {path}")

    def _table(self, full_name: str) -> httpx.Response:
        if full_name not in self.tables:
            return _error(404, "NOT_FOUND", f"Table '{full_name}' does not exist.")
        return _ok(self.tables[full_name])

    def _create_domain(self, domain_id: str, body: dict) -> httpx.Response:
        if domain_id in self.domains:
            return _error(409, "ALREADY_EXISTS", f"{domain_id} exists")
        self.domains[domain_id] = {"tag_key": body["tag_key"]}
        return _ok({"name": f"domains/{domain_id}", **self.domains[domain_id]})

    def _get_domain(self, domain_id: str) -> httpx.Response:
        if domain_id not in self.domains:
            return _error(404, "NOT_FOUND", f"{domain_id} not found")
        return _ok(self.domains[domain_id])

    def _list_pages(self, filter_: str) -> list[dict]:
        match = re.search(r'domain = "([^"]+)"', filter_)
        wanted = match.group(1) if match else None
        return [page for page in self.pages.values() if wanted in (None, page["domain"])]

    def _create_page(self, body: dict) -> httpx.Response:
        page_id = self._new_id()
        record = {
            **body,
            "name": f"pages/{page_id}",
            "page_type": body.get("page_type", "DEFAULT"),
            "state": body.get("state", "DRAFT"),
        }
        self.pages[page_id] = record
        return _ok(record)

    def _page_route(self, method: str, rest: str, params: dict, body: dict) -> httpx.Response:
        parts = rest.split("/")
        page_id = parts[0]
        if page_id not in self.pages:
            return _error(404, "NOT_FOUND", f"page {page_id} not found")
        if len(parts) == 1 and method == "GET":
            return _ok(self.pages[page_id])
        if len(parts) == 1 and method == "PATCH":
            mask = params["update_mask"].split(",")
            if "page_type" in mask:
                return _error(400, "INVALID_PARAMETER_VALUE", "page_type is immutable")
            self.pages[page_id].update({key: body[key] for key in mask})
            return _ok(self.pages[page_id])
        if len(parts) >= 4 and parts[1] == "asset-link-categories":
            return self._link_route(method, page_id, parts[2], parts[4:], body)
        return _error(404, "NOT_FOUND", f"no fake page route {method} {rest}")

    def _link_route(
        self, method: str, page_id: str, category: str, tail: list[str], body: dict
    ) -> httpx.Response:
        links = self.links.setdefault((page_id, category), [])
        if not tail and method == "GET":
            return _ok({"asset_links": links})
        if not tail and method == "POST":
            for link in links:
                if (link["asset_type"], link["asset_id"]) == (body["asset_type"], body["asset_id"]):
                    return _ok(link)
            link = {
                "name": f"pages/{page_id}/asset-link-categories/{category}/asset-links/{uuid.uuid4().hex[:8]}",
                **body,
            }
            links.append(link)
            return _ok(link)
        if tail and method == "DELETE":
            links[:] = [link for link in links if link["name"].split("/")[-1] != tail[0]]
            return _ok({})
        return _error(404, "NOT_FOUND", f"no fake link route {method} {category}")

    def pages_named(self, display_name: str) -> list[dict]:
        return [page for page in self.pages.values() if page.get("display_name") == display_name]

    def page(self, display_name: str) -> dict:
        (page,) = self.pages_named(display_name)
        return page

    def page_id(self, display_name: str) -> str:
        return self.page(display_name)["name"].split("/")[-1]


def _ok(body: dict) -> httpx.Response:
    return httpx.Response(200, json=body)


def _error(status: int, code: str, message: str) -> httpx.Response:
    return httpx.Response(status, json={"error_code": code, "message": message})


def _client(fake: FakeKnowledge) -> KnowledgeClient:
    return KnowledgeClient(
        "http://uc.test", "unused", transport=fake.transport(), sleep=lambda _: None
    )


def _links(fake: FakeKnowledge, page_id: str, category: str) -> list[tuple[str, str]]:
    return [
        (link["asset_type"], link["asset_id"].removeprefix("pages/"))
        for link in fake.links.get((page_id, category), [])
    ]


@pytest.fixture
def fake() -> FakeKnowledge:
    store = FakeKnowledge()
    # An existing showcase page, which the loader must leave alone.
    store.domains["operations"] = {"tag_key": "operations"}
    store.pages["showcase"] = {
        "name": "pages/showcase",
        "domain": "domains/operations",
        "display_name": "Fulfilment SLA",
        "state": "PUBLISHED",
        "page_type": "DEFAULT",
        "body": "Showcase text",
    }
    return store


def test_writes_only_the_dedicated_domain_pages_and_links(fake):
    typed.load_typed_pages_ui(_client(fake))

    assert fake.writes, "the loader wrote nothing"
    for method, path in fake.writes:
        if path == "/domains":
            continue
        assert path.startswith("/knowledge/pages"), (method, path)
    assert fake.domains.keys() - {"operations"} == {"ontology-demo"}
    owned = [page for page in fake.pages.values() if page["name"] != "pages/showcase"]
    assert owned and all(page["domain"] == DOMAIN for page in owned)
    assert fake.pages["showcase"]["body"] == "Showcase text"
    assert not any(path.endswith("showcase") for _, path in fake.writes)
    for (page_id, _), links in fake.links.items():
        assert page_id != "showcase"
        for link in links:
            if link["asset_type"] == "ASSET_TYPE_UC_TABLE":
                assert link["asset_id"] in SHOWCASE_TABLES
                assert link["asset_scope_id"] == "metastore-1"
            else:
                assert link["asset_type"] == "ASSET_TYPE_ACCOUNT_PAGE"
                assert link["asset_id"].removeprefix("pages/") in {
                    p["name"].split("/")[-1] for p in owned
                }


def test_the_published_page_shapes_and_references_are_valid(fake):
    typed.load_typed_pages_ui(_client(fake))
    pages = [page for page in fake.pages.values() if page["name"] != "pages/showcase"]
    by_id = {page["name"].split("/")[-1]: page for page in pages}
    assert {page["page_type"] for page in pages} == PAGE_TYPES

    for page in pages:
        assert page["page_type"] in PAGE_TYPES
        if page["page_type"] == "CLASS":
            assert page["description"].strip()
            assert not {"datatype", "applies_to", "origin", "destination"} & page.keys()
        if page["page_type"] == "DEFAULT":
            assert (
                not {"datatype", "applies_to", "origin", "destination", "data_mapping"}
                & page.keys()
            )

    properties = [page for page in pages if page["page_type"] == "PROPERTY"]
    assert {page["datatype"] for page in properties} <= DATATYPES
    for page in properties:
        owner = by_id[page["applies_to"].removeprefix("pages/")]
        assert owner["page_type"] == "CLASS"
        if "data_mapping" in page:
            mapping = page["data_mapping"]
            assert mapping["asset_type"] in {"ASSET_TYPE_UC_TABLE"}
            assert (mapping["asset_type"], mapping["asset_id"]) in _links(
                fake, owner["name"].split("/")[-1], "DATA_MAPPING"
            )
            if "column" in page:
                assert mapping["asset_type"] == "ASSET_TYPE_UC_TABLE"
                assert page["column"] in {c[0] for c in SHOWCASE_TABLES[mapping["asset_id"]][1]}
        else:
            assert "column" not in page
    assert any("data_mapping" in page for page in properties)
    assert any("data_mapping" not in page for page in properties)
    assert any("column" in page for page in properties)

    relationships = [page for page in pages if page["page_type"] == "RELATIONSHIP"]
    ends = set()
    for page in relationships:
        origin = page["origin"].removeprefix("pages/")
        destination = page["destination"].removeprefix("pages/")
        assert by_id[origin]["page_type"] == by_id[destination]["page_type"] == "CLASS"
        assert origin != destination
        ends.add((origin, destination))
        assert page.get("cardinality", "MANY_TO_ONE") in CARDINALITIES
        if "axioms" in page:
            assert set(re.findall(r"<([^>]+)>", page["axioms"])) == {EXAMPLE, OWL}
    assert any((b, a) in ends for a, b in ends), "no pair of relationships with opposite directions"
    assert any(page.get("cardinality") for page in relationships)
    assert any("axioms" in page for page in relationships)

    class_names = {page["display_name"] for page in pages if page["page_type"] == "CLASS"}
    assert len(class_names) >= 2
    for page_id, category in fake.links:
        if page_id == "showcase":
            continue
        owner_type = by_id[page_id]["page_type"]
        for link in fake.links[(page_id, category)]:
            expected_owner, expected_types = LINK_RULES[category]
            assert owner_type == expected_owner, (category, owner_type)
            assert link["asset_type"] in expected_types, (category, link["asset_type"])
            if link["asset_type"] == "ASSET_TYPE_ACCOUNT_PAGE":
                assert link["asset_id"].removeprefix("pages/") != page_id
    assert _links(fake, fake.page_id("Customer"), "CHILD_OF") == [
        ("ASSET_TYPE_ACCOUNT_PAGE", fake.page_id("Party"))
    ]
    assert _links(fake, fake.page_id("Placed by"), "CHILD_RELATIONSHIP_OF") == [
        ("ASSET_TYPE_ACCOUNT_PAGE", fake.page_id("Related party"))
    ]


def test_order_property_maps_to_its_table_without_a_column(fake):
    typed.load_typed_pages_ui(_client(fake))
    order = fake.page_id("Order")
    table = f"{showcase.CATALOG}.sales.orders"
    assert ("ASSET_TYPE_UC_TABLE", table) in _links(fake, order, "DATA_MAPPING")
    margin = fake.page("Order margin")
    assert margin["applies_to"] == f"pages/{order}"
    assert margin["data_mapping"] == {"asset_type": "ASSET_TYPE_UC_TABLE", "asset_id": table}
    assert "column" not in margin
    assert all(path != "/functions" for _, path in fake.writes)


def test_nothing_is_written_to_the_acme_catalog(fake):
    typed.load_typed_pages_ui(_client(fake))

    assert fake.write_bodies
    serialized = json.dumps([body for _, _, body in fake.write_bodies])
    assert not re.search(r'"acme(\.|")', serialized)
    assert all(
        not path.startswith(("/catalogs", "/schemas", "/tables"))
        for _, path, _ in fake.write_bodies
    )


def test_a_second_run_makes_no_writes_and_returns_the_same_routes(fake):
    client = _client(fake)
    first = typed.load_typed_pages_ui(client)
    fake.writes.clear()
    second = typed.load_typed_pages_ui(client)

    assert second == first
    assert fake.writes == []
    # 13 dedicated pages plus the showcase page.
    assert len(fake.pages) == 14


def test_returned_routes_are_sanitized_resource_names(fake):
    routes = typed.load_typed_pages_ui(_client(fake))

    assert all(isinstance(key, str) and isinstance(value, str) for key, value in routes.items())
    assert routes["domain"] == DOMAIN
    assert all(
        re.fullmatch(r"pages/p\d{3}", value) for key, value in routes.items() if key != "domain"
    )
    assert not any("token" in f"{key}{value}".lower() for key, value in routes.items())


def test_a_second_run_restores_drifted_fields_on_dedicated_pages_only(fake):
    client = _client(fake)
    typed.load_typed_pages_ui(client)
    target = fake.page("Customer email")
    target["column"] = "wrong_column"
    fake.writes.clear()

    typed.load_typed_pages_ui(client)

    assert fake.writes == [("PATCH", f"/knowledge/pages/{target['name'].split('/')[-1]}")]
    assert fake.page("Customer email")["column"] == "email"


def test_property_and_relationship_pages_carry_descriptions(fake):
    typed.load_typed_pages_ui(_client(fake))

    for page in fake.pages.values():
        if page["name"] != "pages/showcase" and page["page_type"] in {"PROPERTY", "RELATIONSHIP"}:
            assert page.get("description", "").strip(), page["display_name"]


def test_the_axioms_inverse_pair_uses_the_owl_predicate(fake):
    typed.load_typed_pages_ui(_client(fake))

    axioms = fake.page("Placed by")["axioms"]
    assert "ex:placed_by owl:inverseOf ex:places ." in axioms
    assert "owl:inverseOf" in axioms
    assert "uc:inverse_of" not in axioms
    # The demo's own terms live in an invented example namespace, not the vocabulary's.
    assert "uc:" not in axioms
    assert set(re.findall(r"<([^>]+)>", axioms)) == {EXAMPLE, OWL}


def test_a_second_run_restores_a_stale_description_without_duplicates(fake):
    client = _client(fake)
    typed.load_typed_pages_ui(client)
    target = fake.page("Customer email")
    target["description"] = "stale text"
    fake.writes.clear()

    typed.load_typed_pages_ui(client)

    assert fake.pages_named("Customer email") == [target]
    assert fake.writes == [("PATCH", f"/knowledge/pages/{target['name'].split('/')[-1]}")]
    planned = next(
        item["description"] for item in typed.PROPERTIES if item["display_name"] == "Customer email"
    )
    assert target["description"] == planned


def test_a_missing_showcase_refuses_before_any_write():
    fake = FakeKnowledge(showcase_loaded=False)
    fake.domains["operations"] = {"tag_key": "operations"}

    with pytest.raises(RuntimeError, match="run_demo.sh showcase"):
        typed.load_typed_pages_ui(_client(fake))
    assert fake.writes == []
    assert fake.domains.keys() == {"operations"}


def test_an_existing_page_of_another_type_refuses_without_touching_it(fake):
    client = _client(fake)
    fake.domains["ontology-demo"] = {"tag_key": "ontology-demo"}
    fake.pages["clash"] = {
        "name": "pages/clash",
        "domain": DOMAIN,
        "display_name": "Customer",
        "state": "PUBLISHED",
        "page_type": "DEFAULT",
    }
    fake.writes.clear()

    with pytest.raises(RuntimeError, match="Customer"):
        typed.load_typed_pages_ui(client)
    assert fake.writes == []
    assert fake.pages["clash"]["page_type"] == "DEFAULT"


def _run_command(tmp_path, *, auth: bool, with_token: bool, server: bool = True):
    script, _, python, _ = _stub_demo(tmp_path)
    python.write_text('#!/bin/sh\nprintf "%s\\n" "$@" > "$ARGS_FILE"\n')
    python.chmod(0o755)
    data_dir = (tmp_path / "demo-data").resolve()
    home = data_dir / "home"
    conf = home / "etc" / "conf"
    conf.mkdir(parents=True)
    mode = "enable" if auth else "disable"
    (conf / "server.properties").write_text(f"server.authorization={mode}\n")
    env = os.environ.copy()
    env.pop("UC_TOKEN", None)
    env.update(UC_DEMO_DATA_DIR=str(data_dir), ARGS_FILE=str(tmp_path / "args"))
    if with_token:
        env["UC_TOKEN"] = "admin-token-value"
    port = _free_port()
    env["UC_PORT"] = str(port)
    process = None
    if server:
        process = subprocess.Popen(
            [sys.executable, "-c", _SERVER_STAND_IN, str(port)], cwd=home, env=os.environ.copy()
        )
        (home / "server.pid").write_text(f"{process.pid}\n")
        _wait_for_port(port)
    try:
        result = subprocess.run(
            [str(script), "typed-pages-ui"],
            env=env,
            capture_output=True,
            text=True,
            timeout=60,
        )
    finally:
        if process is not None:
            process.kill()
            process.wait(timeout=5)
    args = (tmp_path / "args").read_text().splitlines() if (tmp_path / "args").exists() else None
    return result, args, port


# A stand-in for the server: its command line names UnityCatalogServer, so the demo accepts it
# as its running server, and it answers GET / so readiness passes.
_SERVER_STAND_IN = """
import http.server, sys
# UnityCatalogServer stand-in for the command tests
class Handler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.end_headers()
    def log_message(self, *args):
        pass
http.server.ThreadingHTTPServer(("127.0.0.1", int(sys.argv[1])), Handler).serve_forever()
"""


def _free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def _wait_for_port(port: int) -> None:
    deadline = time.time() + 10
    while time.time() < deadline:
        with socket.socket() as probe:
            probe.settimeout(0.2)
            if probe.connect_ex(("127.0.0.1", port)) == 0:
                return
        time.sleep(0.05)
    raise AssertionError("stand-in server did not start")


@pytest.mark.knowledge_loop
def test_the_command_needs_a_running_server(tmp_path):
    result, args, _ = _run_command(tmp_path, auth=False, with_token=False, server=False)
    assert result.returncode == 1
    assert "run up first" in result.stderr
    assert args is None


@pytest.mark.knowledge_loop
def test_the_command_refuses_an_authorized_server_without_the_admin_token(tmp_path):
    result, args, _ = _run_command(tmp_path, auth=True, with_token=False)
    assert result.returncode == 2, result.stdout + result.stderr
    assert "typed-pages-ui: this server runs with authorization, so set UC_TOKEN" in result.stderr
    assert args is None


@pytest.mark.knowledge_loop
def test_the_command_runs_the_loader_with_the_admin_token_without_echoing_it(tmp_path):
    result, args, port = _run_command(tmp_path, auth=True, with_token=True)
    assert result.returncode == 0, result.stdout + result.stderr
    assert args is not None and args[-1] == f"http://localhost:{port}"
    assert "admin-token-value" not in result.stdout + result.stderr
    assert "admin-token-value" not in " ".join(args)


def _function_body(text: str, name: str) -> str:
    match = re.search(rf"^{name}\(\) \{{\n(.*?)^\}}", text, re.S | re.M)
    assert match, f"{name} not found"
    return match.group(1)


@pytest.mark.knowledge_loop
def test_up_sync_eval_and_test_do_not_call_the_command():
    text = RUN_DEMO.read_text()
    for name in (
        "cmd_up",
        "cmd_load",
        "cmd_sync",
        "cmd_eval",
        "cmd_test",
        "cmd_showcase",
        "cmd_generate",
    ):
        body = _function_body(text, name)
        assert "typed" not in body, name
        assert "load_typed_pages_ui" not in body, name
    assert "  typed-pages-ui) cmd_typed_pages_ui ;;" in text


def test_loader_never_writes_tag_policies_or_functions(fake):
    typed.load_typed_pages_ui(_client(fake))
    assert all(path not in {"/tag-policies", "/functions"} for _, path in fake.writes)
    for links in fake.links.values():
        assert all(
            link["asset_type"] in {"ASSET_TYPE_UC_TABLE", "ASSET_TYPE_ACCOUNT_PAGE"}
            for link in links
        )


def test_browser_smokes_do_not_exercise_removed_ui():
    root = Path(__file__).parent / "acceptance"
    smoke = (root / "smoke.sh").read_text()
    typed_smoke = (root / "typed-pages-ui.sh").read_text()
    for removed in ("/snippets", "/sources", "fromSnippet", "Download .ttl"):
        assert removed not in smoke
    assert "visit /pages/new" in smoke
    assert "expect_text Pages" in smoke
    assert "order_margin_cents" not in typed_smoke
    assert "Download .ttl" not in typed_smoke
