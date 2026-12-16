"""Shared acceptance fixtures: a real server, the demo catalog, a writable
wiki copy, and fresh knowledge sources.

The domains, pages, UI and authorization suites reuse these fixtures and the
isolation rules they support: every
test that syncs uses its own source, and every snippet list, search and count
assertion adds ``source = "<name>"`` to its filter, so a failed test that
leaves records behind cannot affect another test. The exception is the
authorization suite: it
runs on its dedicated auth server (``uc_server_auth``), where its lists,
searches and exports are unfiltered, because the analyst-versus-admin parity
checks need the whole corpus.
"""

from __future__ import annotations

import os
import shutil
import socket
import subprocess
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path

import httpx
import pytest
import uc_server as uc_server_module
from unitycatalog.knowledge.client import KnowledgeClient
from unitycatalog.knowledge.errors import KnowledgeApiError

DEMO_DIR = Path(__file__).resolve().parents[2]
WIKI_DIR = DEMO_DIR / "wiki"
BASE_URL = "https://wiki.acme.example"
REPO_DIR = DEMO_DIR.parents[1]
UI_SERVER_DIR = REPO_DIR / "ui-new" / "server"
BRIDGE_READY_SECONDS = 30
_LOG_TAIL_CHARS = 2000
_started_servers: list[UcServer] = []


@dataclass
class UcServer:
    """A demo server in its own home: its URI, home directory and output file."""

    uri: str
    home: Path
    out: Path
    process: subprocess.Popen
    client: KnowledgeClient


def _free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def _log_tails(server: UcServer) -> str:
    tails = []
    for log in (server.out, server.home / "etc" / "logs" / "server.log"):
        tails.append(
            f"--- {log} ---\n"
            + (log.read_text(errors="replace")[-_LOG_TAIL_CHARS:] if log.exists() else "(absent)")
        )
    return "\n".join(tails)


@pytest.fixture(scope="session")
def uc_server(tmp_path_factory) -> UcServer:
    """A Unity Catalog server started from a temp home on a free port."""
    home = tmp_path_factory.mktemp("uc-server")
    port = _free_port()
    process = uc_server_module.start_server(home, port)
    server = UcServer(
        uri=f"http://localhost:{port}",
        home=home,
        out=home / "server.out",
        process=process,
        client=KnowledgeClient(f"http://localhost:{port}"),
    )
    # The hook reads this when a session fixture fails before uc_server lands
    # in the test's funcargs (one session server per worker).
    _started_servers.append(server)
    yield server
    uc_server_module._stop_process(process)
    # Unregister only this fixture's server: another session server (the auth
    # suite's) may tear down before or after this one, and either order must
    # leave the registry correct for the hook.
    _started_servers.remove(server)


@pytest.fixture(scope="session")
def demo_catalog(uc_server, tmp_path_factory) -> dict[str, Path]:
    """Generate the retail data and load catalog acme into the server."""
    import generate_retail
    import load_catalog

    data = generate_retail.generate_retail(tmp_path_factory.mktemp("retail-data"))
    load_catalog.load_catalog(uc_server.client, data)
    return data


@pytest.fixture
def wiki_copy(tmp_path) -> Path:
    """A writable copy of the demo wiki; tests that edit pages use this."""
    copy = tmp_path / "wiki"
    shutil.copytree(WIKI_DIR, copy)
    return copy


@pytest.fixture
def fresh_source(uc_server):
    """A factory for an isolated knowledge source; each one is deleted at teardown."""
    created: list[str] = []

    def make() -> str:
        source = uc_server.client.create_source(f"acceptance wiki {uuid.uuid4().hex[:12]}")["name"]
        created.append(source)
        return source

    yield make
    for source in created:
        try:
            uc_server.client.delete_source(source)
        except KnowledgeApiError as error:
            if error.status != 404:
                raise


def bridge_binary() -> Path:
    """The built UI bridge binary, honoring CARGO_TARGET_DIR as run_demo.sh does."""
    target = os.environ.get("CARGO_TARGET_DIR")
    target_dir = Path(target) if target else UI_SERVER_DIR / "target"
    return target_dir / "debug" / "uc-ui-bridge"


def _start_bridge(uc_uri: str, home: Path) -> tuple[subprocess.Popen, str]:
    """Run the bridge against ``uc_uri`` and wait for /healthz.

    Returns the process and its base URL. The process is stopped if the wait
    fails or is interrupted; the child keeps writing its own copy of the log.
    """
    binary = bridge_binary()
    if not binary.exists():
        raise RuntimeError(
            f"the bridge binary {binary} does not exist; build it with cargo build"
            " in ui-new/server (run_demo.sh test domains-pages-ui does)"
        )
    port = _free_port()
    out = home / "bridge.out"
    with out.open("wb") as log:
        process = subprocess.Popen(
            [str(binary)],
            cwd=UI_SERVER_DIR,
            env={
                **os.environ,
                "UC_SERVER": uc_uri,
                "PORT": str(port),
                "UI_AUTH_ENABLED": "false",
            },
            stdout=log,
            stderr=subprocess.STDOUT,
        )
    base_url = f"http://localhost:{port}"
    try:
        deadline = time.monotonic() + BRIDGE_READY_SECONDS
        while True:
            try:
                if httpx.get(f"{base_url}/healthz", timeout=2.0).status_code == 200:
                    break
            except httpx.TransportError:
                if process.poll() is not None:
                    raise RuntimeError(
                        f"the bridge exited with code {process.returncode}; {out}:\n"
                        + out.read_text(errors="replace")[-_LOG_TAIL_CHARS:]
                    ) from None
            if time.monotonic() > deadline:
                raise TimeoutError(
                    f"the bridge on port {port} did not become ready in"
                    f" {BRIDGE_READY_SECONDS}s; {out}:\n"
                    + out.read_text(errors="replace")[-_LOG_TAIL_CHARS:]
                )
            time.sleep(0.2)
    except BaseException:
        uc_server_module._stop_process(process)
        raise
    return process, base_url


@pytest.fixture(scope="session")
def bridge(uc_server, tmp_path_factory) -> str:
    """The ui-new bridge binary serving the test server; returns its base URL.

    ``run_demo.sh test domains-pages-ui`` builds the binary first; pointing CARGO_TARGET_DIR
    elsewhere is honored, as in run_demo.sh.
    """
    process, base_url = _start_bridge(uc_server.uri, tmp_path_factory.mktemp("ui-bridge"))
    yield base_url
    uc_server_module._stop_process(process)


ANALYST_EMAIL = "analyst@acme.example"
# (securable type, full name, privilege) for the analyst. The analyst can read
# the orders and customers tables and nothing else in acme.sales.
ANALYST_GRANTS = (
    ("catalog", "acme", "USE CATALOG"),
    ("schema", "acme.sales", "USE SCHEMA"),
    ("table", "acme.sales.orders", "SELECT"),
    ("table", "acme.sales.customers", "SELECT"),
)


class Token(str):
    """A bearer token. Its value is the string; its repr hides the value.

    pytest prints the arguments of a failing frame with repr, so a helper that
    takes a token would otherwise print it in the traceback.
    """

    def __repr__(self) -> str:
        return "'<token>'"


@dataclass
class AuthServer:
    """A demo server with authorization on, its principals' tokens and the
    Finance wiki source the admin synced into it."""

    uri: str
    home: Path
    out: Path
    process: subprocess.Popen
    # Tokens are Token instances, so their reprs, and pytest's, hide the value.
    admin_token: Token = field(default=Token(), repr=False)
    analyst_token: Token = field(default=Token(), repr=False)
    # The analyst's principal name; not a secret.
    analyst_email: str = ANALYST_EMAIL
    source: str = ""


def _run_checked(argv: list[str], home: Path, what: str) -> str:
    """Run a command in the server's home and return its stripped stdout.

    The output is never echoed on success, so tokens stay out of logs.
    """
    result = subprocess.run(argv, cwd=home, capture_output=True, text=True, check=False)
    if result.returncode != 0:
        raise RuntimeError(
            f"{what} failed in {home} (exit {result.returncode}):\n"
            + result.stderr[-_LOG_TAIL_CHARS:]
        )
    lines = [line.strip() for line in result.stdout.splitlines() if line.strip()]
    # A token is the only stdout line; any other output would corrupt it.
    if len(lines) != 1:
        raise RuntimeError(
            f"{what} printed {len(lines)} lines to stdout in {home}, expected one token"
        )
    return lines[0]


def _admin_token(home: Path) -> str:
    """The admin's token, from bin/uc-admin-token run in the server's home."""
    return _run_checked([str(REPO_DIR / "bin" / "uc-admin-token")], home, "bin/uc-admin-token")


def _analyst_token(home: Path) -> str:
    """The analyst's token, from DevToken.java run in the server's home.

    The -cp value is the server's classpath text, as bin/uc-admin-token and
    start_server read it.
    """
    classpath = (REPO_DIR / "server" / "target" / "classpath").read_text().strip()
    devtoken = REPO_DIR / "examples" / "knowledge-demo" / "setup" / "DevToken.java"
    return _run_checked(
        ["java", "-cp", classpath, str(devtoken), ANALYST_EMAIL], home, "DevToken.java"
    )


def _create_analyst(uri: str, admin_token: str) -> None:
    """Create the analyst user through SCIM on the control path, as the admin."""
    response = httpx.post(
        f"{uri}/api/1.0/unity-control/scim2/Users",
        headers={"Authorization": f"Bearer {admin_token}"},
        json={
            "schemas": ["urn:ietf:params:scim:schemas:core:2.0:User"],
            "userName": ANALYST_EMAIL,
            "displayName": "Acme analyst",
            "emails": [{"value": ANALYST_EMAIL, "primary": True}],
            "active": True,
        },
        timeout=30.0,
    )
    if response.status_code != 201:
        raise RuntimeError(
            f"creating {ANALYST_EMAIL} failed: {response.status_code} {response.text[:500]}"
        )


def _grant_analyst(admin: KnowledgeClient) -> None:
    """Grant the analyst ANALYST_GRANTS through the permissions API, as the admin."""
    for securable, full_name, privilege in ANALYST_GRANTS:
        admin.request(
            "PATCH",
            f"/permissions/{securable}/{full_name}",
            json={"changes": [{"principal": ANALYST_EMAIL, "add": [privilege], "remove": []}]},
        )


@pytest.fixture(scope="session")
def uc_server_auth(tmp_path_factory) -> AuthServer:
    """A server with authorization on, set up in four steps:

    1. start it on a free port (``GET /`` answers without a token);
    2. read the admin token with bin/uc-admin-token in its home, and check
       ``GET /catalogs`` with it;
    3. as admin, load the demo catalog and sync the wiki into a Finance source;
    4. as admin, create the analyst and its grants (they name objects from
       step 3), then mint the analyst's token with DevToken.java in the home.
    """
    import generate_retail
    import load_catalog
    from unitycatalog.knowledge.client import BASE_PATH
    from unitycatalog.knowledge.connectors.framework import sync
    from unitycatalog.knowledge.connectors.markdown_folder import MarkdownFolderConnector

    home = tmp_path_factory.mktemp("uc-server-auth")
    port = _free_port()
    process = uc_server_module.start_server(home, port, auth=True)
    server = AuthServer(
        uri=f"http://localhost:{port}",
        home=home,
        out=home / "server.out",
        process=process,
    )
    # Stay registered so the failure hook can tail this server's logs. A failed
    # step stops the process; the registration is removed at teardown.
    _started_servers.append(server)
    try:
        server.admin_token = Token(_admin_token(home))
        catalogs = httpx.get(
            f"{server.uri}{BASE_PATH}/catalogs",
            headers={"Authorization": f"Bearer {server.admin_token}"},
            timeout=30.0,
        )
        assert catalogs.status_code == 200, catalogs.text
        admin = KnowledgeClient(server.uri, server.admin_token)

        data = generate_retail.generate_retail(tmp_path_factory.mktemp("retail-data-auth"))
        load_catalog.load_catalog(admin, data)
        wiki = tmp_path_factory.mktemp("wiki-auth") / "wiki"
        shutil.copytree(WIKI_DIR, wiki)
        server.source = admin.create_source(f"auth acceptance wiki {uuid.uuid4().hex[:12]}")["name"]
        assert not sync(
            admin, server.source, MarkdownFolderConnector(wiki, base_url=BASE_URL)
        ).failures

        _create_analyst(server.uri, server.admin_token)
        _grant_analyst(admin)
        server.analyst_token = Token(_analyst_token(home))
    except BaseException:
        uc_server_module._stop_process(process)
        raise
    try:
        yield server
    finally:
        uc_server_module._stop_process(process)
        _started_servers.remove(server)


@pytest.hookimpl(wrapper=True)
def pytest_runtest_makereport(item, call):
    """On a failed test or setup, attach the tails of the server's logs."""
    report = yield
    if report.failed:
        server = item.funcargs.get("uc_server") or (
            _started_servers[-1] if _started_servers else None
        )
        if server is not None:
            report.sections.append(
                (f"server logs for {server.uri}", _log_tails(server)),
            )
    return report
