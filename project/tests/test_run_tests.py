#!/usr/bin/env python3
"""Check dev/run-tests.py: argument checks, failure summaries, and a parallel run."""

import contextlib
import importlib.util
import io
import os
import re
import signal
import subprocess
import sys
import tempfile
import threading
from pathlib import Path
from xml.etree import ElementTree


UC_ROOT = Path(__file__).resolve().parents[2]
SCRIPT = UC_ROOT / "dev" / "run-tests.py"
DURATIONS = UC_ROOT / "target" / "test-durations.csv"
SEED_ROW = "zz.SeedSuite,1.0"
# The only client suite listed, as slow: it gets a test JVM to itself only if the unlisted client
# suites count as short ones.
SLOW_SUITE = "io.unitycatalog.client.ApiClientBuilderTest"
SLOW_ROW = f"{SLOW_SUITE},100000"


def load_script():
    spec = importlib.util.spec_from_file_location("run_tests", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def check_arguments(run_tests) -> None:
    for argv in (["-p", "0"], ["-p", "x"], ["--jvm-heap", "1.5g"], ["--jvm-heap", "512"],
                 ["--sbt-heap", "2gb"]):
        try:
            with contextlib.redirect_stderr(io.StringIO()):
                run_tests.parse_args(argv)
        except SystemExit as e:
            assert e.code == 2, f"{argv} should be a usage error, got exit {e.code}"
        else:
            raise AssertionError(f"{argv} should be rejected")
    args = run_tests.parse_args(["-p", "3", "--jvm-heap", "512m", "server/test"])
    assert (args.parallelism, args.jvm_heap, args.commands) == (3, "512m", ["server/test"])
    assert run_tests.parse_size("512m") == 512 << 20


def check_failure_description(run_tests) -> None:
    case = ElementTree.fromstring(
        '<testcase name="t()"><failure message="boom&#10;expected: 3">'
        "java.lang.AssertionError: boom\n\tat a.B.t(B.java:7)\n</failure></testcase>")
    description = run_tests.describe_failure(case, "a.B")
    assert description == "a.B#t(): boom expected: 3 (at a.B.t(B.java:7))", description


def check_failure_summary(run_tests) -> None:
    failure = "a.B#t(): boom (at a.B.t(B.java:7))"
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        run_tests.print_summary([("a.B", 1.0, 2, [failure])], 0, 1, "/tmp/x.log", ["137"])
    for expected in ("1 failed", failure, "exited early (exit code 137)", "sbt exited with code 1"):
        assert expected in out.getvalue(), f"{expected!r} missing from:\n{out.getvalue()}"


def check_sbt_errors_shown(run_tests) -> None:
    # sbt failed before any suite reported, e.g. a mistyped task: its errors must reach the console.
    with tempfile.TemporaryDirectory() as tmp:
        log = Path(tmp) / "run.log"
        log.write_text("[info] loading\n[error] Not a valid key: tset\n[info] done\n")
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            run_tests.print_summary([], 0, 1, str(log))
    assert "[error] Not a valid key: tset" in out.getvalue(), out.getvalue()


def check_sbt_errors_plain_under_ci() -> None:
    # GitHub Actions sets CI=true, which turns sbt's colors on even into a pipe. The script and the
    # action match plain `[error]` lines, so a failing sbt task must leave some in the log.
    command = [sys.executable, str(SCRIPT), "-p", "1", "--sbt-heap", "2g", "noSuchTaskXyz"]
    result = subprocess.run(command, cwd=UC_ROOT, env={**os.environ, "CI": "true"},
                            capture_output=True, text=True, check=False)
    output = result.stdout + result.stderr
    assert result.returncode == 1, f"{command!r} exited with {result.returncode}\n{output}"
    log = Path(re.search(r"^Full log: (.+)$", output, re.MULTILINE).group(1))
    plain = [line for line in log.read_text(errors="replace").splitlines()
             if line.startswith("[error]")]
    assert plain, f"no plain [error] line in {log}; the script printed:\n{output}"


def check_streamed_source_path_with_spaces(run_tests) -> None:
    line = "[error] /tmp/uc review/server/Foo.java:12:1: cannot find symbol\n"
    assert run_tests.STREAMED.match(line), f"not streamed: {line!r}"


def check_durations_file(run_tests) -> None:
    saved = run_tests.DURATIONS_FILE
    with tempfile.TemporaryDirectory() as tmp:
        durations = Path(tmp) / "test-durations.csv"
        # A row cut off mid-write must be skipped, not stop the merge.
        durations.write_text("a.Old,3.0\nb.Trunc,\n")
        run_tests.DURATIONS_FILE = str(durations)
        try:
            run_tests.update_durations([("c.New", 2.0, 1, [])])
        finally:
            run_tests.DURATIONS_FILE = saved
        assert durations.read_text().splitlines() == ["a.Old,3.0", "c.New,2.0"], (
            durations.read_text())
        assert [p.name for p in Path(tmp).iterdir()] == ["test-durations.csv"], "temp file left"


def check_cgroup_memory(run_tests) -> None:
    gib = 1 << 30
    saved = run_tests.PROC_CGROUP, run_tests.CGROUP_MEMORY
    with tempfile.TemporaryDirectory() as root:
        files = {
            # The limit is on the parent: 8 GiB, 6 GiB used, of which 4 GiB is reclaimable cache.
            "a/memory.max": str(8 * gib),
            "a/memory.current": str(6 * gib),
            "a/memory.stat": f"anon 1\ninactive_file {4 * gib}\n",
            "a/b/memory.max": "max",
            "a/b/memory.current": str(6 * gib),
            "proc_cgroup": "0::/a/b\n",
        }
        for name, content in files.items():
            (Path(root) / name).parent.mkdir(parents=True, exist_ok=True)
            (Path(root) / name).write_text(content)
        run_tests.PROC_CGROUP = str(Path(root) / "proc_cgroup")
        run_tests.CGROUP_MEMORY = {"v2": (root, "memory.max", "memory.current", "inactive_file")}
        try:
            left = run_tests.cgroup_memory_left()
        finally:
            run_tests.PROC_CGROUP, run_tests.CGROUP_MEMORY = saved
    assert left == 6 * gib, f"expected 6 GiB left under the parent's limit, got {left}"


def check_conf_stamps(run_tests) -> None:
    # etc/conf at the root and in modules one and two levels deep, with a hidden file and a file
    # in a subdirectory.
    files = ["etc/conf/a.properties", "etc/conf/keys/private_key.der", "server/etc/conf/.hidden",
             "connectors/spark/etc/conf/b.json"]
    saved = run_tests.ROOT
    with tempfile.TemporaryDirectory() as root:
        # Three levels deep is past the limit, so this one must not be watched.
        for name in files + ["a/b/c/etc/conf/deep.json"]:
            (Path(root) / name).parent.mkdir(parents=True, exist_ok=True)
            (Path(root) / name).write_text("x")
        run_tests.ROOT = root
        try:
            before = run_tests.conf_stamps()
            # An edited file must change its stamp, or the warning would never fire for it.
            os.utime(Path(root) / files[2], (1, 1))
            after = run_tests.conf_stamps()
        finally:
            run_tests.ROOT = saved
    assert sorted(before) == sorted(files), f"conf_stamps() watched {sorted(before)}"
    assert before[files[2]] != after[files[2]], f"editing {files[2]} did not change its stamp"


def check_stop_process_group(run_tests, interrupt: bool = False) -> None:
    # Like a test JVM that outlives sbt: the leader exits on SIGTERM, while another member of the
    # same process group ignores SIGTERM. Both are direct children so this test owns reaping the
    # member instead of relying on the host init or subreaper. With interrupt, a second Ctrl-C
    # arrives during the SIGTERM wait.
    leader_code = "import os, time; os.setpgid(0, 0); print('ready', flush=True); time.sleep(60)"
    member_code = (
        "import os, signal, sys, time\n"
        "signal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
        "os.setpgid(0, int(sys.argv[1]))\n"
        "print('ready', flush=True)\n"
        "time.sleep(60)\n")
    saved = getattr(run_tests, "TERM_TIMEOUT_SECONDS", None)
    saved_wait = run_tests.wait_for_process_group
    proc = subprocess.Popen([sys.executable, "-c", leader_code],
                            stdout=subprocess.PIPE, text=True)
    member = None
    reaper = None
    try:
        assert proc.stdout.readline() == "ready\n", "the leader did not start"
        member = subprocess.Popen([sys.executable, "-c", member_code, str(proc.pid)],
                                  stdout=subprocess.PIPE, text=True)
        assert member.stdout.readline() == "ready\n", "the group member did not join"
        reaper = threading.Thread(target=member.wait, daemon=True)
        reaper.start()
        if interrupt:
            def interrupted_wait(proc, timeout):
                raise KeyboardInterrupt
            run_tests.wait_for_process_group = interrupted_wait
            try:
                run_tests.stop_process_group(proc)
            except KeyboardInterrupt:
                pass
            else:
                raise AssertionError("stop_process_group() swallowed KeyboardInterrupt")
            reaper.join(timeout=1)
            assert member.returncode == -signal.SIGKILL, f"member exit code {member.returncode}"
            return
        run_tests.TERM_TIMEOUT_SECONDS = 0.2
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            run_tests.stop_process_group(proc)
        assert out.getvalue() == "", f"unexpected output: {out.getvalue()!r}"
        try:
            os.killpg(proc.pid, 0)
        except ProcessLookupError:
            pass
        else:
            raise AssertionError(f"process group {proc.pid} outlived stop_process_group()")
        reaper.join(timeout=1)
        assert proc.returncode == -signal.SIGTERM, f"leader exit code {proc.returncode}"
        assert member.returncode == -signal.SIGKILL, f"member exit code {member.returncode}"
    finally:
        run_tests.TERM_TIMEOUT_SECONDS = saved
        run_tests.wait_for_process_group = saved_wait
        with contextlib.suppress(ProcessLookupError, PermissionError):
            os.killpg(proc.pid, signal.SIGKILL)
        if member is not None:
            with contextlib.suppress(ProcessLookupError, PermissionError):
                os.kill(member.pid, signal.SIGKILL)
            member.wait()
            member.stdout.close()
        if reaper is not None:
            reaper.join(timeout=1)
        proc.wait()
        proc.stdout.close()


def check_concurrency_limit() -> None:
    command = [str(UC_ROOT / "build" / "sbt"), "-no-colors", "-batch",
               "show Global / concurrentRestrictions"]
    result = subprocess.run(command, cwd=UC_ROOT, env={**os.environ, "TEST_PARALLELISM": "2"},
                            capture_output=True, text=True, check=False)
    output = result.stdout + result.stderr
    assert result.returncode == 0, f"{command!r} exited with {result.returncode}\n{output}"
    for rule in ("Limit forked-test-group to 2", "Limit assembly to 1"):
        assert rule in output, f"{rule!r} missing from:\n{output}"


def check_parallel_run() -> None:
    # `clean` checks that the log and durations survive it: the seeded row is not a client suite, so
    # only a kept durations file still has it. An sbt heap below build/sbt's default -Xms of 1000m
    # checks that sbt still starts. The client rows of an earlier run are left out (see SLOW_ROW),
    # and the file is put back as it was afterwards.
    DURATIONS.parent.mkdir(parents=True, exist_ok=True)
    saved = DURATIONS.read_text() if DURATIONS.is_file() else None
    earlier = [row for row in (saved or "").splitlines()
               if not row.startswith("io.unitycatalog.client.")]
    DURATIONS.write_text("".join(row + "\n" for row in earlier + [SEED_ROW, SLOW_ROW]))
    command = [sys.executable, str(SCRIPT), "-p", "2", "--sbt-heap", "900m", "--jvm-heap", "1g",
               "clean", "client/test"]
    try:
        result = subprocess.run(command, cwd=UC_ROOT, capture_output=True, text=True, check=False)
        rows = DURATIONS.read_text().splitlines()
    finally:
        if saved is None:
            DURATIONS.unlink(missing_ok=True)
        else:
            DURATIONS.write_text(saved)
    output = result.stdout + result.stderr
    assert result.returncode == 0, f"{command!r} exited with {result.returncode}\n{output}"

    log = Path(re.search(r"^Full log: (.+)$", output, re.MULTILINE).group(1))
    assert log.is_file(), f"the log is missing after the run: {log}"
    log_text = log.read_text()
    assert re.search(r"unitycatalog-client: \d+ suites in 2 test JVMs", log_text), (
        f"the client suites were not split across 2 test JVMs; see {log}")
    group_size = re.compile(r"unitycatalog-client test-group-\d+: (\d+) suites")
    sizes = [int(n) for n in group_size.findall(log_text)]
    assert len(sizes) == 2 and min(sizes) == 1, f"{SLOW_SUITE} has no JVM to itself: {sizes}"
    summary = re.search(r"(\d+) suites, (\d+) tests, (\d+) failed", output)
    assert summary and int(summary.group(1)) > 1 and summary.group(3) == "0", output
    assert SEED_ROW in rows, f"{DURATIONS} lost its earlier rows across `clean`"
    assert any(row.startswith("io.unitycatalog.client.") and not row.startswith(SLOW_SUITE + ",")
               for row in rows), f"no client suites in {DURATIONS}"


def main() -> None:
    run_tests = load_script()
    check_arguments(run_tests)
    check_failure_description(run_tests)
    check_failure_summary(run_tests)
    check_sbt_errors_shown(run_tests)
    check_streamed_source_path_with_spaces(run_tests)
    check_durations_file(run_tests)
    check_cgroup_memory(run_tests)
    check_conf_stamps(run_tests)
    check_stop_process_group(run_tests)
    check_stop_process_group(run_tests, interrupt=True)
    check_concurrency_limit()
    check_sbt_errors_plain_under_ci()
    check_parallel_run()
    print("PASS: dev/run-tests.py validates its arguments and runs client/test in 2 test JVMs")


if __name__ == "__main__":
    main()
