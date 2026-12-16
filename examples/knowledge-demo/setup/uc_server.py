"""Start the knowledge demo's Unity Catalog server from an isolated home.

The server never runs from the checkout's own ``etc/``: the checkout database
is not yet migrated. ``start_server`` copies the tracked files
of ``etc/conf`` into the home, upgrades the schema there, and runs the server
from that home.
"""

from __future__ import annotations

import argparse
import os
import shutil
import signal
import socket
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

REPO = Path(__file__).resolve().parents[3]
READY_TIMEOUT_SECONDS = 120
MAIN_CLASS = "io.unitycatalog.server.UnityCatalogServer"


def _prepare_conf(home: Path, auth: bool, repo: Path) -> None:
    """Copy the tracked etc/conf files into the home; enable authorization there when asked."""
    tracked = subprocess.run(
        ["git", "ls-files", "etc/conf"],
        cwd=repo,
        check=True,
        capture_output=True,
        text=True,
    ).stdout.split()
    for relative in tracked:
        target = home / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(repo / relative, target)
    if auth:
        properties = home / "etc" / "conf" / "server.properties"
        properties.write_text(
            properties.read_text().replace(
                "server.authorization=disable", "server.authorization=enable"
            )
        )


def _set_properties(path: Path, properties: dict[str, str]) -> None:
    """Set properties in a server.properties, replacing any line that sets them."""
    lines = [
        line
        for line in path.read_text().splitlines()
        if line.split("#", 1)[0].split("=", 1)[0].strip() not in properties
    ]
    lines += [f"{key}={value}" for key, value in properties.items()]
    path.write_text("\n".join(lines) + "\n")


def start_server(
    home: Path,
    port: int,
    auth: bool = False,
    repo: Path = REPO,
    properties: dict[str, str] | None = None,
) -> subprocess.Popen:
    """Prepare ``home`` and run the server from it; returns once the port answers.

    ``properties`` are written into the copied ``server.properties``, overriding
    any value the checkout's file sets.
    """
    _require_free_port(port)
    _prepare_conf(home, auth, repo)
    if properties:
        _set_properties(home / "etc" / "conf" / "server.properties", properties)
    (home / "etc" / "db").mkdir(parents=True, exist_ok=True)
    classpath = (repo / "server" / "target" / "classpath").read_text().strip()
    java = ["java", "-Dlog4j2.shutdownHookEnabled=false", "-cp", classpath, MAIN_CLASS]
    upgrade = subprocess.run(
        java + ["--upgrade-schema"],
        check=False,
        cwd=home,
        capture_output=True,
        text=True,
    )
    if upgrade.returncode != 0:
        raise RuntimeError(
            f"schema upgrade failed in {home} (exit {upgrade.returncode}):\n{upgrade.stderr[-2000:]}"
        )
    # -p belongs to the server's main; the -D flag keeps Log4j logging while
    # the JVM drains on stop.
    with open(home / "server.out", "wb") as server_out:
        process = subprocess.Popen(
            [*java, "-p", str(port)],
            cwd=home,
            stdout=server_out,
            stderr=subprocess.STDOUT,
        )
    # Written before the readiness wait so a stop script can identify and
    # signal the JVM while it boots.
    (home / "server.pid").write_text(f"{process.pid}\n")
    try:
        _wait_ready(home, port, process, timeout=READY_TIMEOUT_SECONDS)
    except BaseException:
        # A JVM that never answers must not outlive the wait: stop it here,
        # while its pid is still on record, or nothing can reach it later.
        _stop_process(process)
        raise
    return process


def _stop_process(process: subprocess.Popen, grace_seconds: int = 10) -> None:
    """Stop a process this module started: TERM, a grace wait, then KILL."""
    try:
        process.terminate()
    except ProcessLookupError:  # it died between the readiness wait and here
        pass
    try:
        process.wait(timeout=grace_seconds)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait()


def _require_free_port(port: int) -> None:
    """Fail before any setup when something already listens on the port.

    SO_REUSEADDR keeps a TIME_WAIT leftover (every stop leaves one for about a
    minute) from reading as a live server; a listening socket still blocks.
    """
    with socket.socket() as probe:
        probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            probe.bind(("127.0.0.1", port))
        except OSError as error:
            raise RuntimeError(f"port {port} is already in use; stop that server first") from error


def _wait_ready(
    home: Path, port: int, process: subprocess.Popen, timeout: int = READY_TIMEOUT_SECONDS
) -> None:
    """Poll GET / until it answers 200; the route sits outside the API base path."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(
                f"the server exited with code {process.returncode} before answering on"
                f" port {port}; last log lines:\n{_log_tail(home)}"
            )
        try:
            with urllib.request.urlopen(f"http://localhost:{port}/", timeout=5) as response:
                if response.status == 200:
                    return
        except OSError:
            pass
        time.sleep(1)
    raise TimeoutError(
        f"the server on port {port} did not become ready in {timeout}s; "
        f"last log lines:\n{_log_tail(home)}"
    )


def _log_tail(home: Path) -> str:
    log = home / "server.out"
    return log.read_text(errors="replace")[-2000:] if log.exists() else "(no server.out)"


def _unlink_dead_pid_file(path: Path) -> None:
    """Remove a pid file unless it still names a live process.

    The file is the only record of a running JVM's pid; ``down`` needs it, so
    a live pid is left on disk even when the launcher is failing.
    """
    try:
        pid = int(path.read_text().strip())
    except (OSError, ValueError):
        path.unlink(missing_ok=True)
        return
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        path.unlink(missing_ok=True)


def _out(line: str) -> None:
    sys.stdout.write(line + "\n")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="uc_server", description=__doc__)
    parser.add_argument("--home", type=Path, required=True, help="the server's home directory")
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--auth", action="store_true", help="enable server authorization")
    args = parser.parse_args(argv)
    args.home.mkdir(parents=True, exist_ok=True)
    # Written first so a stop script can identify this launcher before the
    # JVM starts.
    launcher_pid = args.home / "launcher.pid"
    launcher_pid.write_text(f"{os.getpid()}\n")
    try:
        process = start_server(args.home, args.port, auth=args.auth)
    except BaseException:
        launcher_pid.unlink(missing_ok=True)
        _unlink_dead_pid_file(args.home / "server.pid")
        raise
    _out(f"uc server ready on port {args.port} (pid {process.pid})")

    def stop(_signum, _frame):
        process.terminate()

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    try:
        return process.wait()
    finally:
        launcher_pid.unlink(missing_ok=True)
        if process.poll() is None:
            process.terminate()
            process.wait()


if __name__ == "__main__":
    sys.exit(main())
