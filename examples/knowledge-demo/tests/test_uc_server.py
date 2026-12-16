"""Checks for the demo server launcher's fail-fast paths (no sbt build needed)."""

import os
import socket
import subprocess
import sys
import time

import pytest
import uc_server


@pytest.fixture
def free_port():
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


@pytest.mark.knowledge_loop
def test_start_server_fails_when_port_is_in_use(tmp_path, free_port):
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", free_port))
        listener.listen(1)
        with pytest.raises(RuntimeError, match="already in use"):
            uc_server.start_server(tmp_path, free_port)


@pytest.mark.knowledge_loop
def test_wait_ready_fails_fast_when_the_server_process_exits(tmp_path, free_port):
    process = subprocess.Popen(["true"])
    process.wait()
    started = time.monotonic()
    with pytest.raises(RuntimeError, match="exited"):
        uc_server._wait_ready(tmp_path, free_port, process)
    assert time.monotonic() - started < 10  # no 120 s wait on a dead process


@pytest.mark.knowledge_loop
def test_wait_ready_times_out_while_the_process_lives(tmp_path, free_port):
    process = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
    try:
        with pytest.raises(TimeoutError, match="did not become ready"):
            uc_server._wait_ready(tmp_path, free_port, process, timeout=2)
    finally:
        process.terminate()
        process.wait()


@pytest.mark.knowledge_loop
def test_start_server_stops_the_jvm_when_readiness_times_out(tmp_path, free_port, monkeypatch):
    # A JVM that never answers must not be left running with no way to stop it:
    # a fake java stands in, sleeping through the readiness wait.
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    fake_java = bin_dir / "java"
    fake_java.write_text(
        '#!/bin/sh\ncase "$*" in\n*--upgrade-schema*) exit 0 ;;\nesac\nexec sleep 300\n'
    )
    fake_java.chmod(0o755)
    monkeypatch.setenv("PATH", f"{bin_dir}{os.pathsep}{os.environ['PATH']}")
    monkeypatch.setattr(uc_server, "READY_TIMEOUT_SECONDS", 2)
    repo = tmp_path / "repo"
    conf = repo / "etc" / "conf"
    conf.mkdir(parents=True)
    (conf / "server.properties").write_text("server.authorization=disable\n")
    subprocess.run(["git", "init", "-q"], cwd=repo, check=True)
    subprocess.run(["git", "add", "etc/conf"], cwd=repo, check=True)
    (repo / "server" / "target").mkdir(parents=True)
    (repo / "server" / "target" / "classpath").write_text("fake-classpath\n")
    home = tmp_path / "home"
    with pytest.raises(TimeoutError, match="did not become ready"):
        uc_server.start_server(home, free_port, repo=repo)
    pid = int((home / "server.pid").read_text())
    with pytest.raises(ProcessLookupError):
        os.kill(pid, 0)


@pytest.mark.knowledge_loop
def test_unlink_dead_pid_file_keeps_a_live_pid(tmp_path):
    pid_file = tmp_path / "server.pid"
    alive = subprocess.Popen(["sleep", "300"])
    dead = subprocess.Popen(["true"])
    dead.wait()
    try:
        pid_file.write_text(f"{alive.pid}\n")
        uc_server._unlink_dead_pid_file(pid_file)
        assert pid_file.exists()  # the only record of a running JVM's pid
        pid_file.write_text(f"{dead.pid}\n")
        uc_server._unlink_dead_pid_file(pid_file)
        assert not pid_file.exists()
        pid_file.write_text("not a pid\n")
        uc_server._unlink_dead_pid_file(pid_file)
        assert not pid_file.exists()
    finally:
        alive.terminate()
        alive.wait()


@pytest.mark.knowledge_loop
def test_require_free_port_allows_time_wait():
    # A closed connection leaves its endpoint in TIME_WAIT for about a minute.
    # The probe (like the JVM's ServerSocket, which sets SO_REUSEADDR by
    # default) must not read that as a live server.
    with socket.socket() as listener:
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind(("127.0.0.1", 0))
        listener.listen(1)
        port = listener.getsockname()[1]
        with socket.socket() as client:
            client.connect(("127.0.0.1", port))
            connection, _ = listener.accept()
            connection.close()  # this end closed first, so it sits in TIME_WAIT
    uc_server._require_free_port(port)


@pytest.mark.knowledge_loop
def test_set_properties_replaces_lines_and_keeps_the_rest(tmp_path):
    # A set property replaces the active line, survives a commented one, and
    # leaves every other line and comment alone.
    path = tmp_path / "server.properties"
    path.write_text(
        "server.authorization=disable\n"
        "# server.knowledge.search-candidate-cap=2000\n"
        "server.other=keep\n"
        "\n"
        "# a comment\n"
    )
    uc_server._set_properties(
        path, {"server.authorization": "enable", "server.knowledge.search-candidate-cap": "2"}
    )
    assert path.read_text() == (
        "# server.knowledge.search-candidate-cap=2000\n"
        "server.other=keep\n"
        "\n"
        "# a comment\n"
        "server.authorization=enable\n"
        "server.knowledge.search-candidate-cap=2\n"
    )
