from __future__ import annotations

import os
import socket
import subprocess
import sys
from pathlib import Path

import pytest

DEMO_DIR = Path(__file__).resolve().parents[1]
REPO_DIR = DEMO_DIR.parents[1]
RUN_DEMO = DEMO_DIR / "run_demo.sh"


def _free_ports(count: int) -> list[int]:
    ports: set[int] = set()
    while len(ports) < count:
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            ports.add(probe.getsockname()[1])
    return list(ports)


def _env(tmp_path: Path, ports: list[int], server_only: bool = False) -> tuple[dict, Path]:
    data_dir = tmp_path / "demo-data"
    env = os.environ.copy()
    env.update(
        UC_PORT=str(ports[0]),
        UI_BRIDGE_PORT=str(ports[1]),
        UI_WEB_PORT=str(ports[2]),
        UC_DEMO_DATA_DIR=str(data_dir),
    )
    if server_only:
        path = env["PATH"].split(os.pathsep)
        env["PATH"] = os.pathsep.join(
            entry
            for entry in path
            if not any(
                (Path(entry or ".") / tool).is_file()
                and os.access(Path(entry or ".") / tool, os.X_OK)
                for tool in ("cargo", "bun")
            )
        )
    return env, data_dir


def _run_up(env: dict, log_path: Path, *args: str) -> str:
    with log_path.open("w") as output:
        result = subprocess.run(
            [str(RUN_DEMO), "up", *args],
            cwd=REPO_DIR,
            env=env,
            check=False,
            stdout=output,
            stderr=subprocess.STDOUT,
            text=True,
            timeout=900,
        )
    output = log_path.read_text()
    assert result.returncode == 0, f"up failed:\n{output}"
    return output


def _run_down(env: dict) -> subprocess.CompletedProcess:
    return subprocess.run(
        [str(RUN_DEMO), "down"],
        cwd=REPO_DIR,
        env=env,
        check=False,
        capture_output=True,
        text=True,
        timeout=60,
    )


def _best_effort_down(env: dict) -> None:
    try:
        result = _run_down(env)
    except (OSError, subprocess.TimeoutExpired) as error:
        sys.stderr.write(f"best-effort run_demo down failed: {error}\n")
        return
    if result.returncode or result.stdout or result.stderr:
        sys.stderr.write(
            f"best-effort run_demo down returned {result.returncode}:\n"
            f"{result.stdout}{result.stderr}"
        )


def _recorded_pids(data_dir: Path) -> set[int]:
    paths = [
        data_dir / "pids",
        data_dir / "home" / "server.pid",
        data_dir / "home" / "launcher.pid",
        data_dir / "bridge.pid",
        data_dir / "web.pid",
    ]
    pids = set()
    for path in paths:
        try:
            pids.update(int(line) for line in path.read_text().splitlines())
        except (OSError, ValueError):
            pass
    return pids


def _proc_state(pid: int) -> str | None:
    result = subprocess.run(
        ["ps", "-o", "stat=", "-p", str(pid)], check=False, capture_output=True, text=True
    )
    return result.stdout.strip()[:1] or None


def _process_environments() -> dict[int, set[str]]:
    if not Path("/proc/self").exists():
        # macOS has no /proc. ps -E prints each process's environment after its command.
        lines = subprocess.check_output(
            ["ps", "-Eww", "-axo", "pid=,command="], text=True, errors="replace"
        ).splitlines()
        return {int(line.split(None, 1)[0]): set(line.split()) for line in lines}
    environments = {}
    for proc in Path("/proc").iterdir():
        try:
            environ = (proc / "environ").read_bytes() if proc.name.isdecimal() else b""
        except OSError:
            continue
        if environ:
            environments[int(proc.name)] = set(environ.decode(errors="replace").split("\0"))
    return environments


def _marked_processes(data_dir: Path) -> list[int]:
    expected = {
        f"UC_KNOWLEDGE_DEMO_SERVER={data_dir}",
        f"UC_KNOWLEDGE_DEMO_BRIDGE={data_dir}",
        f"UC_KNOWLEDGE_DEMO_WEB={data_dir}",
    }
    return [pid for pid, environ in _process_environments().items() if expected & environ]


def _port_accepts_connections(port: int) -> bool:
    # localhost, because Vite listens only on ::1 on macOS.
    try:
        with socket.create_connection(("localhost", port), timeout=0.2):
            return True
    except OSError:
        return False


def _assert_stopped(ports: list[int], pids: set[int], data_dir: Path) -> None:
    listening = [port for port in ports if _port_accepts_connections(port)]
    assert not listening, f"demo ports still accept connections: {listening}"
    live_pids = [pid for pid in pids if _proc_state(pid) not in (None, "Z")]
    assert not live_pids, f"recorded demo PIDs survived down: {live_pids}"
    marked_pids = _marked_processes(data_dir)
    assert not marked_pids, f"demo-marked processes survived down: {marked_pids}"


def _assert_unrelated_pid_survives(env: dict, data_dir: Path) -> None:
    sleeper = subprocess.Popen(["sleep", "300"])
    try:
        (data_dir / "pids").write_text(f"{sleeper.pid}\n")
        down = _run_down(env)
        assert down.returncode == 0, f"down failed:\n{down.stdout}\n{down.stderr}"
        assert sleeper.poll() is None, "down stopped a process that was not started by the demo"
    finally:
        if sleeper.poll() is None:
            sleeper.terminate()
        sleeper.wait(timeout=5)


@pytest.mark.knowledge_loop
def test_server_only_down_stops_uc_without_ui_toolchain(tmp_path):
    ports = _free_ports(3)
    env, data_dir = _env(tmp_path, ports, server_only=True)
    try:
        output = _run_up(env, tmp_path / "server-only-up.log", "--server-only")
        assert not _port_accepts_connections(ports[1]), "server-only up started the bridge"
        assert not _port_accepts_connections(ports[2]), "server-only up started Vite"
        assert "UI bridge ready" not in output
        assert "web app ready" not in output
        pids = _recorded_pids(data_dir)

        down = _run_down(env)
        assert down.returncode == 0, f"down failed:\n{down.stdout}\n{down.stderr}"
        _assert_stopped(ports, pids, data_dir)
        _assert_unrelated_pid_survives(env, data_dir)
    finally:
        _best_effort_down(env)


@pytest.mark.domains_pages_ui
def test_full_lifecycle_down_stops_server_bridge_and_web(tmp_path):
    ports = _free_ports(3)
    env, data_dir = _env(tmp_path, ports)
    try:
        _run_up(env, tmp_path / "full-up.log")
        assert all(_port_accepts_connections(port) for port in ports), (
            f"full up did not start all services on {ports}"
        )
        pids = _recorded_pids(data_dir)

        down = _run_down(env)
        assert down.returncode == 0, f"down failed:\n{down.stdout}\n{down.stderr}"
        _assert_stopped(ports, pids, data_dir)
    finally:
        _best_effort_down(env)


def _stub_demo(tmp_path, *, with_ui_dependencies=True):
    repo = tmp_path / "repo"
    demo = repo / "examples" / "knowledge-demo"
    demo.mkdir(parents=True)
    script = demo / "run_demo.sh"
    script.write_bytes(RUN_DEMO.read_bytes())
    script.chmod(0o755)
    (repo / "build").mkdir()
    sbt = repo / "build" / "sbt"
    sbt.write_text("#!/bin/sh\nexit 0\n")
    sbt.chmod(0o755)
    python = repo / "ai" / "knowledge" / ".venv" / "bin" / "python"
    python.parent.mkdir(parents=True)
    # Every test group but the knowledge loop builds the bridge first; a stub cargo fakes that
    # build, producing the binary build_bridge then looks for.
    (repo / "ui-new" / "server").mkdir(parents=True)
    web = repo / "ui-new" / "web"
    web.mkdir(parents=True)
    if with_ui_dependencies:
        vite = web / "node_modules" / ".bin" / "vite"
        vite.parent.mkdir(parents=True)
        vite.touch(mode=0o755)
    cargo = repo / "cargo-bin" / "cargo"
    cargo.parent.mkdir(parents=True)
    cargo.write_text(
        "#!/bin/sh\n"
        "mkdir -p target/debug\n"
        "printf '#!/bin/sh\\n' > target/debug/uc-ui-bridge\n"
        "chmod +x target/debug/uc-ui-bridge\n"
    )
    cargo.chmod(0o755)
    bun = cargo.parent / "bun"
    bun.write_text("#!/bin/sh\nexit 0\n")
    bun.chmod(0o755)
    return script, demo, python, cargo.parent


@pytest.mark.knowledge_loop
def test_test_group_installs_ui_before_building_bridge(tmp_path):
    for group in ("knowledge-loop", "domains-pages-ui", "authorization", "ontology", "all"):
        script, _, python, bin_dir = _stub_demo(tmp_path / group, with_ui_dependencies=False)
        python.write_text("#!/bin/sh\nexit 0\n")
        python.chmod(0o755)
        (bin_dir / "bun").write_text(
            '#!/bin/sh\nprintf "bun %s\\n" "$*" >> "$CALL_LOG"\n'
            "mkdir -p node_modules/.bin\ntouch node_modules/.bin/vite\n"
            "chmod +x node_modules/.bin/vite\n"
        )
        (bin_dir / "cargo").write_text(
            '#!/bin/sh\nprintf "cargo %s\\n" "$*" >> "$CALL_LOG"\n'
            "mkdir -p target/debug\ntouch target/debug/uc-ui-bridge\n"
            "chmod +x target/debug/uc-ui-bridge\n"
        )
        log = tmp_path / group / "calls"
        env = os.environ.copy()
        env["PATH"] = f"{bin_dir}{os.pathsep}{env['PATH']}"
        env["CALL_LOG"] = str(log)
        env.pop("CARGO_TARGET_DIR", None)
        result = subprocess.run(
            [str(script), "test", group], env=env, capture_output=True, text=True, timeout=60
        )
        assert result.returncode == 0, result.stdout + result.stderr
        calls = log.read_text().splitlines() if log.exists() else []
        if group == "knowledge-loop":
            assert calls == []
        else:
            assert calls == ["bun install --frozen-lockfile", "cargo build --locked"]


@pytest.mark.knowledge_loop
def test_empty_group_is_failure(tmp_path):
    script, demo, python, cargo_bin = _stub_demo(tmp_path)
    python.write_text(f'#!/bin/sh\nexec "{sys.executable}" "$@"\n')
    python.chmod(0o755)
    (demo / "pytest.ini").write_text(
        "[pytest]\nmarkers =\n    knowledge_loop: first\n    authorization: second\n"
    )
    (demo / "tests").mkdir()
    (demo / "tests" / "test_sample.py").write_text(
        "import pytest\n@pytest.mark.knowledge_loop\ndef test_sample(): pass\n"
    )
    env = os.environ.copy()
    env.pop("PYTEST_ADDOPTS", None)
    env["PATH"] = f"{cargo_bin}{os.pathsep}{env['PATH']}"
    result = subprocess.run(
        [str(script), "test", "authorization"], env=env, capture_output=True, text=True, timeout=60
    )
    assert result.returncode != 0
    assert "no tests selected for authorization" in result.stdout + result.stderr


@pytest.mark.knowledge_loop
def test_ontology_selects_every_group(tmp_path):
    script, _, python, cargo_bin = _stub_demo(tmp_path)
    python.write_text('#!/bin/sh\nprintf "%s\\n" "$@" > "$ARGS_FILE"\n')
    python.chmod(0o755)
    args_file = tmp_path / "args"
    env = os.environ.copy()
    env.pop("PYTEST_ADDOPTS", None)
    env["ARGS_FILE"] = str(args_file)
    env["PATH"] = f"{cargo_bin}{os.pathsep}{env['PATH']}"
    result = subprocess.run(
        [str(script), "test", "ontology"], env=env, capture_output=True, text=True, timeout=60
    )
    assert result.returncode == 0, result.stdout + result.stderr
    pytest_args = args_file.read_text().splitlines()[2:]
    assert (
        pytest_args[pytest_args.index("-m") + 1]
        == "knowledge_loop or domains_pages_ui or authorization or ontology"
    )


@pytest.mark.knowledge_loop
def test_all_selects_every_group(tmp_path):
    script, _, python, cargo_bin = _stub_demo(tmp_path)
    python.write_text('#!/bin/sh\nprintf "%s\\n" "$@" > "$ARGS_FILE"\n')
    python.chmod(0o755)
    args_file = tmp_path / "args"
    env = os.environ.copy()
    env.pop("PYTEST_ADDOPTS", None)
    env["ARGS_FILE"] = str(args_file)
    env["PATH"] = f"{cargo_bin}{os.pathsep}{env['PATH']}"
    result = subprocess.run(
        [str(script), "test", "all"], env=env, capture_output=True, text=True, timeout=60
    )
    assert result.returncode == 0, result.stdout + result.stderr
    args = args_file.read_text().splitlines()
    assert args[:2] == ["-m", "pytest"]
    pytest_args = args[2:]
    assert "-m" in pytest_args
    marker = pytest_args[pytest_args.index("-m") + 1]
    assert marker == "knowledge_loop or domains_pages_ui or authorization or ontology"

    def collect(expression):
        return subprocess.run(
            [
                sys.executable,
                "-m",
                "pytest",
                "--collect-only",
                "-q",
                "-c",
                str(DEMO_DIR / "pytest.ini"),
                "-m",
                expression,
                str(DEMO_DIR / "tests"),
            ],
            cwd=REPO_DIR,
            env=env,
            capture_output=True,
            text=True,
            timeout=60,
        )

    selected = collect(marker)
    assert selected.returncode == 0, selected.stdout + selected.stderr
    node_ids = [line for line in selected.stdout.splitlines() if "::" in line]
    assert node_ids
    assert all("/tests/qa/" not in "/" + node_id for node_id in node_ids)
    qa_selected = collect(f"({marker}) and qa")
    assert qa_selected.returncode == 5, qa_selected.stdout + qa_selected.stderr
    assert not any("::" in line for line in qa_selected.stdout.splitlines())


@pytest.mark.knowledge_loop
def test_export_turtle_follows_page_tokens(tmp_path):
    script, _, python, bin_dir = _stub_demo(tmp_path)
    python.write_text(f'#!/bin/sh\nexec "{sys.executable}" "$@"\n')
    python.chmod(0o755)
    data_dir = tmp_path / "demo-data"
    (bin_dir / "curl").write_text(
        "#!/bin/sh\n"
        'case "$*" in\n'
        "  *\"page_token=abc\"*) printf '%s\\n' '<urn:two> a uc:Page .' '[] a uc:ExportPage .' ;;\n"
        "  *\"format=TURTLE\"*) printf '%s\\n' '@prefix uc: <https://unitycatalog.io/ns/knowledge#> .' '<urn:one> a uc:Page .' '[] a uc:ExportPage ; uc:nextPageToken \"abc\" .' ;;\n"
        "  *) exit 1 ;;\n"
        "esac\n"
    )
    (bin_dir / "curl").chmod(0o755)
    env = os.environ.copy()
    env.update(PATH=f"{bin_dir}{os.pathsep}{env['PATH']}", UC_DEMO_DATA_DIR=str(data_dir))
    result = subprocess.run(
        [str(script), "export", "--format", "turtle"],
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    exported = (data_dir / "export.ttl").read_text()
    assert "<urn:one>" in exported and "<urn:two>" in exported
    assert exported.endswith("[] a uc:ExportPage .\n")
    assert "nextPageToken" not in exported


@pytest.mark.knowledge_loop
def test_export_filter_is_sent_on_every_page(tmp_path):
    script, _, python, bin_dir = _stub_demo(tmp_path)
    python.write_text(f'#!/bin/sh\nexec "{sys.executable}" "$@"\n')
    python.chmod(0o755)
    (bin_dir / "curl").write_text(
        '#!/bin/sh\nprintf "%s\\n" "$*" >> "$ARG_LOG"\n'
        'case "$*" in\n'
        '  *"page_token=abc"*) printf "%s\\n" "[] a uc:ExportPage ." ;;\n'
        '  *) printf "%s\\n" \'[] a uc:ExportPage ; uc:nextPageToken "abc" .\' ;;\n'
        "esac\n"
    )
    (bin_dir / "curl").chmod(0o755)
    log = tmp_path / "arguments"
    env = os.environ.copy()
    env.pop("UC_TOKEN", None)
    env.pop("UC_ANALYST_TOKEN", None)
    env.update(
        PATH=f"{bin_dir}{os.pathsep}{env['PATH']}",
        UC_DEMO_DATA_DIR=str(tmp_path / "data"),
        ARG_LOG=str(log),
    )
    value = 'domain = "domains/finance"'
    result = subprocess.run(
        [str(script), "export", "--filter", value],
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    calls = log.read_text().splitlines()
    assert len(calls) == 2
    assert all("filter=" + value in call for call in calls)


@pytest.mark.knowledge_loop
def test_export_preserves_unicode_line_separators(tmp_path):
    script, _, python, bin_dir = _stub_demo(tmp_path)
    python.write_text(f'#!/bin/sh\nexec "{sys.executable}" "$@"\n')
    python.chmod(0o755)
    data_dir = tmp_path / "demo-data"
    separators = "alpha beta gamma\u0085delta"
    content = f'@prefix uc: <https://unitycatalog.io/ns/knowledge#> .\n<urn:x> uc:body "{separators}" .\n[] a uc:ExportPage .\n'
    sample = tmp_path / "sample-page"
    sample.write_bytes(content.encode("utf-8"))
    (bin_dir / "curl").write_text('#!/bin/sh\ncat "$SAMPLE_PAGE"\n')
    (bin_dir / "curl").chmod(0o755)
    env = os.environ.copy()
    env.update(
        PATH=f"{bin_dir}{os.pathsep}{env['PATH']}",
        UC_DEMO_DATA_DIR=str(data_dir),
        SAMPLE_PAGE=str(sample),
    )
    result = subprocess.run(
        [str(script), "export"],
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert (data_dir / "export.ttl").read_bytes() == sample.read_bytes()


def _up_modes(tmp_path, *, conf_mode=None, up_args=()):
    """Run `run_demo.sh up` against the stub demo, with a home conf naming the
    authorization mode of the last start (None: no home, a fresh data dir).

    The stub python records every call, so a run that gets past the mode checks
    shows its server start in the calls. Returns the run result, the recorded
    calls (empty if the stub never ran) and the demo data dir.
    """
    script, _, python, bin_dir = _stub_demo(tmp_path)
    python.write_text('#!/bin/sh\nprintf "python %s\\n" "$*" >> "$CALL_LOG"\n')
    python.chmod(0o755)
    data_dir = tmp_path / "demo-data"
    if conf_mode is not None:
        data_dir.mkdir()
        conf_dir = data_dir / "home" / "etc" / "conf"
        conf_dir.mkdir(parents=True)
        (conf_dir / "server.properties").write_text(f"server.authorization={conf_mode}\n")
    env = os.environ.copy()
    env.update(
        PATH=f"{bin_dir}{os.pathsep}{env['PATH']}",
        UC_DEMO_DATA_DIR=str(data_dir),
        CALL_LOG=str(tmp_path / "calls"),
    )
    result = subprocess.run(
        [str(script), "up", *up_args], env=env, capture_output=True, text=True, timeout=120
    )
    log = tmp_path / "calls"
    calls = log.read_text().splitlines() if log.exists() else []
    return result, calls, data_dir


@pytest.mark.knowledge_loop
def test_up_auth_stops_on_data_created_without_authorization(tmp_path):
    # A plain up leaves an ownerless acme catalog behind, so up --auth against it fails
    # late with 403s; it must stop before starting anything, pointing at reset.
    result, calls, data_dir = _up_modes(tmp_path, conf_mode="disable", up_args=("--auth",))
    assert result.returncode != 0
    assert "reset" in result.stderr
    assert "authorization disabled" in result.stderr
    assert "--auth" in result.stderr
    assert calls == [], "up --auth started something despite the stored mode"
    home = data_dir / "home"
    assert [str(path.relative_to(home)) for path in sorted(home.rglob("*"))] == [
        "etc",
        "etc/conf",
        "etc/conf/server.properties",
    ]
    assert (home / "etc" / "conf" / "server.properties").read_text() == (
        "server.authorization=disable\n"
    )
    assert [path.name for path in data_dir.iterdir()] == ["home"]


@pytest.mark.knowledge_loop
def test_up_stops_on_data_created_with_authorization(tmp_path):
    result, calls, data_dir = _up_modes(tmp_path, conf_mode="enable")
    assert result.returncode != 0
    assert "reset" in result.stderr
    assert "authorization enabled" in result.stderr
    assert "without authorization" in result.stderr
    assert calls == [], "up started something despite the stored mode"
    assert [path.name for path in data_dir.iterdir()] == ["home"]
    assert (data_dir / "home" / "etc" / "conf" / "server.properties").read_text() == (
        "server.authorization=enable\n"
    )


@pytest.mark.knowledge_loop
def test_up_same_mode_after_down_gets_past_the_check(tmp_path):
    result, calls, _ = _up_modes(tmp_path, conf_mode="disable")
    assert any("setup/uc_server.py" in call for call in calls), (
        f"up never started the server:\n{result.stdout}{result.stderr}"
    )
    assert "was created with authorization" not in result.stderr


@pytest.mark.knowledge_loop
def test_up_auth_on_a_fresh_data_dir_gets_past_the_check(tmp_path):
    result, calls, _ = _up_modes(tmp_path, up_args=("--auth",))
    assert any("setup/uc_server.py" in call and "--auth" in call for call in calls), (
        f"up --auth never started the server:\n{result.stdout}{result.stderr}"
    )
    assert "was created with authorization" not in result.stderr


@pytest.mark.knowledge_loop
@pytest.mark.parametrize(
    "mode,analyst_env,expected",
    [
        ("enable", "analyst-env", "analyst-env"),
        ("enable", None, "analyst-file"),
        ("disable", "analyst-env", ""),
    ],
)
def test_eval_keeps_gold_and_agent_tokens_separate(tmp_path, mode, analyst_env, expected):
    script, _, python, bin_dir = _stub_demo(tmp_path)
    python.write_text(
        '#!/bin/sh\nprintf "%s|%s|%s\\n" "$1" "$UC_TOKEN" "${UC_AGENT_TOKEN:-}" >> "$CALL_LOG"\n'
    )
    python.chmod(0o755)
    data_dir = tmp_path / "demo-data"
    config_dir = data_dir / "home" / "etc" / "conf"
    config_dir.mkdir(parents=True)
    (config_dir / "server.properties").write_text(f"server.authorization={mode}\n")
    (data_dir / "analyst.token").write_text("analyst-file")
    log = tmp_path / "calls"
    env = dict(
        os.environ,
        PATH=f"{bin_dir}{os.pathsep}{os.environ['PATH']}",
        UC_DEMO_DATA_DIR=str(data_dir),
        UC_TOKEN="admin-token",
        CALL_LOG=str(log),
    )
    env.pop("UC_ANALYST_TOKEN", None)
    if analyst_env:
        env["UC_ANALYST_TOKEN"] = analyst_env
    result = subprocess.run(
        [str(script), "eval", "knowledge", "--backend", "gold"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    calls = log.read_text().splitlines()
    assert len(calls) == 2
    assert calls[0].endswith(f"|{expected}|{expected}")
    assert calls[1].endswith(f"|admin-token|{expected}")


@pytest.mark.knowledge_loop
def test_eval_auth_requires_analyst_token_without_falling_back_to_admin(tmp_path):
    script, _, python, bin_dir = _stub_demo(tmp_path)
    python.write_text('#!/bin/sh\nprintf "called\\n" >> "$CALL_LOG"\n')
    python.chmod(0o755)
    data_dir = tmp_path / "demo-data"
    config_dir = data_dir / "home" / "etc" / "conf"
    config_dir.mkdir(parents=True)
    (config_dir / "server.properties").write_text("server.authorization=enable\n")
    env = dict(
        os.environ,
        PATH=f"{bin_dir}{os.pathsep}{os.environ['PATH']}",
        UC_DEMO_DATA_DIR=str(data_dir),
        UC_TOKEN="admin-token",
        CALL_LOG=str(tmp_path / "calls"),
    )
    env.pop("UC_ANALYST_TOKEN", None)
    result = subprocess.run(
        [str(script), "eval", "knowledge"], env=env, capture_output=True, text=True, timeout=30
    )
    assert result.returncode != 0
    assert "UC_ANALYST_TOKEN" in result.stderr
    assert not (tmp_path / "calls").exists()


@pytest.mark.knowledge_loop
def test_sync_uses_markdown_folder_with_the_admin_source(tmp_path):
    script, _, python, _ = _stub_demo(tmp_path)
    python.write_text('#!/bin/sh\nprintf "sources/wiki\\n"\n')
    python.chmod(0o755)
    cli = python.parent / "uc-knowledge"
    cli.write_text('#!/bin/sh\nprintf "%s\\n" "$@" > "$CALL_LOG"\n')
    cli.chmod(0o755)
    log = tmp_path / "calls"
    root = tmp_path / "wiki with spaces"
    env = os.environ.copy()
    env.update(UC_DEMO_DATA_DIR=str(tmp_path / "data"), CALL_LOG=str(log))
    result = subprocess.run(
        [str(script), "sync", "--root", str(root), "--force"],
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode == 0, result.stderr
    args = log.read_text().splitlines()
    assert args[:5] == ["sync", "markdown_folder", "--source", "sources/wiki", "--option"]
    assert f"root={root}" in args
    assert "base_url=https://wiki.acme.example" in args
    assert "--force" in args


@pytest.mark.knowledge_loop
def test_export_rejects_jsonl_before_contacting_server(tmp_path):
    script, _, python, _ = _stub_demo(tmp_path)
    python.write_text("#!/bin/sh\nexit 1\n")
    python.chmod(0o755)
    result = subprocess.run(
        [str(script), "export", "--format", "jsonl"],
        env=os.environ.copy(),
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode != 0
    assert "turtle" in result.stderr.lower()


@pytest.mark.knowledge_loop
def test_export_uses_admin_token_and_propagates_denial(tmp_path):
    script, _, python, bin_dir = _stub_demo(tmp_path)
    python.write_text(f'#!/bin/sh\nexec "{sys.executable}" "$@"\n')
    python.chmod(0o755)
    curl = bin_dir / "curl"
    curl.write_text(
        '#!/bin/sh\nprintf "%s\\n" "$@" > "$ARG_LOG"\n'
        'while [ "$#" -gt 0 ]; do\n'
        '  if [ "$1" = -H ]; then shift; f="${1#@}"; cat "$f" > "$HEADER_LOG"; ls -l "$f" | cut -c1-10 > "$MODE_LOG"; fi\n'
        "  shift\n"
        "done\nexit 22\n"
    )
    curl.chmod(0o755)
    log = tmp_path / "arguments"
    env = os.environ.copy()
    env.update(
        PATH=f"{bin_dir}{os.pathsep}{env['PATH']}",
        UC_DEMO_DATA_DIR=str(tmp_path / "data"),
        UC_TOKEN="admin-token",
        ARG_LOG=str(log),
        HEADER_LOG=str(tmp_path / "header"),
        MODE_LOG=str(tmp_path / "mode"),
    )
    result = subprocess.run(
        [str(script), "export"], env=env, capture_output=True, text=True, timeout=60
    )
    assert result.returncode != 0
    assert (tmp_path / "header").read_text() == "Authorization: Bearer admin-token\n"
    assert (tmp_path / "mode").read_text().strip() == "-rw-------"
    assert "admin-token" not in log.read_text()
    assert "admin-token" not in result.stdout + result.stderr
    assert not (tmp_path / "data" / "export.ttl").exists()
    assert not (tmp_path / "data" / "export.ttl.tmp").exists()
    assert not list((tmp_path / "data").glob(".export-header.*"))


@pytest.mark.knowledge_loop
@pytest.mark.parametrize("command", ["sync", "export"])
def test_admin_commands_refuse_missing_token_with_authorization(tmp_path, command):
    script, _, python, bin_dir = _stub_demo(tmp_path)
    python.write_text("#!/bin/sh\nexit 99\n")
    python.chmod(0o755)
    data = tmp_path / "data"
    conf = data / "home" / "etc" / "conf"
    conf.mkdir(parents=True)
    (conf / "server.properties").write_text("server.authorization=enable\n")
    env = os.environ.copy()
    env.pop("UC_TOKEN", None)
    env.update(UC_DEMO_DATA_DIR=str(data), PATH=f"{bin_dir}{os.pathsep}{env['PATH']}")
    result = subprocess.run([str(script), command], env=env, capture_output=True, text=True)
    assert result.returncode != 0
    assert "UC_TOKEN" in result.stderr and "admin" in result.stderr.lower()


@pytest.mark.knowledge_loop
@pytest.mark.parametrize("format_name", ["TURTLE", "TuRtLe", "turtle"])
def test_export_accepts_turtle_case_insensitively(tmp_path, format_name):
    script, _, python, bin_dir = _stub_demo(tmp_path)
    python.write_text(f'#!/bin/sh\nexec "{sys.executable}" "$@"\n')
    python.chmod(0o755)
    curl = bin_dir / "curl"
    curl.write_text('#!/bin/sh\nprintf "%s\\n" "[] a uc:ExportPage ."\n')
    curl.chmod(0o755)
    data = tmp_path / "data"
    env = os.environ.copy()
    env.update(UC_DEMO_DATA_DIR=str(data), PATH=f"{bin_dir}{os.pathsep}{env['PATH']}")
    result = subprocess.run(
        [str(script), "export", "--format", format_name], env=env, capture_output=True, text=True
    )
    assert result.returncode == 0, result.stderr
    assert (data / "export.ttl").read_text() == "[] a uc:ExportPage .\n"
