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
import time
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


def check_per_database_durations(run_tests) -> None:
    # One suite reported by H2, PostgreSQL and MySQL keeps one duration per database, in a project
    # one level deep (server) and in one two levels deep (connectors/spark), and a failure names its
    # database.
    saved_root, saved_file = run_tests.ROOT, run_tests.DURATIONS_FILE
    failure = '<testcase name="t()"><failure message="boom">at c.D.t(D.java:3)</failure></testcase>'
    with tempfile.TemporaryDirectory() as tmp:
        for project, suite in (("server", "a.B"), ("connectors/spark", "c.D")):
            for reports, seconds in (("test-reports", 1), ("postgres18-test-reports", 5),
                                     ("mysql8-test-reports", 9)):
                cases = failure if suite == "c.D" and reports == "mysql8-test-reports" else ""
                report = Path(tmp) / project / "target" / reports / f"TEST-{suite}.xml"
                report.parent.mkdir(parents=True)
                report.write_text(
                    f'<testsuite name="{suite}" time="{seconds}" tests="1">{cases}</testsuite>')
        durations = Path(tmp) / "test-durations.csv"
        run_tests.ROOT, run_tests.DURATIONS_FILE = tmp, str(durations)
        try:
            results = run_tests.collect_reports(0)
            run_tests.update_durations(results)
        finally:
            run_tests.ROOT, run_tests.DURATIONS_FILE = saved_root, saved_file
        assert sorted(durations.read_text().splitlines()) == [
            "[mysql8] a.B,9.0", "[mysql8] c.D,9.0", "[postgres18] a.B,5.0", "[postgres18] c.D,5.0",
            "a.B,1.0", "c.D,1.0"], durations.read_text()
        failures = [f for _, _, _, failed in results for f in failed]
        assert failures == ["[mysql8] c.D#t(): boom (at c.D.t(D.java:3))"], failures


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


# The sbt projects that testAllDatabases repeats on PostgreSQL and MySQL, and their directories.
PROJECTS_ON_ALL_DATABASES = {"server": "server", "cli": "examples/cli", "spark": "connectors/spark"}
# sbt configuration id, UC_TEST_DATABASE and report directory of each leg of testAllDatabases.
ALL_DATABASES_LEGS = [("Test", "H2", "test-reports"),
                      ("Postgres18Test", "POSTGRES_18", "postgres18-test-reports"),
                      ("MySQL8Test", "MYSQL_8", "mysql8-test-reports")]


ALIASES = {}


def sbt_aliases(sbt) -> dict:
    """Returns sbt's command aliases as a mapping from name to definition.

    The aliases do not depend on the environment, so one sbt launch serves every check.
    """
    key = tuple(sbt)
    if key not in ALIASES:
        result = subprocess.run(sbt + ["alias"], cwd=UC_ROOT, capture_output=True, text=True,
                                check=False)
        output = result.stdout + result.stderr
        assert result.returncode == 0, (
            f"{sbt + ['alias']!r} exited with {result.returncode}\n{output}")
        aliases = dict(re.findall(r"^\s+(\S+) = (.*)$", result.stdout, re.MULTILINE))
        assert aliases, f"no sbt aliases found in:\n{output}"
        ALIASES[key] = aliases
    return ALIASES[key]


def all_databases_alias(sbt) -> tuple:
    """Returns the setup commands and the tasks of the testAllDatabases alias."""
    aliases = sbt_aliases(sbt)
    assert "testAllDatabases" in aliases, f"testAllDatabases missing from: {sorted(aliases)}"
    alias = aliases["testAllDatabases"]
    assert " all " in f" {alias}", f"testAllDatabases has no `all` command: {alias}"
    setup, tasks = (" " + alias).split(" all ", 1)
    return setup.strip(" ;"), tasks.split()


def check_all_databases_h2_leg() -> None:
    # testAllDatabases runs every project's tests on H2, from the root project, and the database
    # projects' tests on PostgreSQL and MySQL, each writing to its own report directory. The plain
    # test must run on H2 whatever UC_TEST_DATABASE the caller exported (the fork's environment is
    # the caller's plus the leg's forkOptions), while the PostgreSQL and MySQL legs keep their own
    # database even after the alias's own `set every Test / envVars`. The fork options are read in
    # each leg's own scope, which `<project>/<Config>/<key>` names and `<project>/<Config>:<key>`
    # may not.
    sbt = [str(UC_ROOT / "build" / "sbt"), "-no-colors", "-batch"]
    env = {**os.environ, "UC_TEST_DATABASE": "MYSQL_8"}
    setup, tasks = all_databases_alias(sbt)
    expected_tasks = ["root/Test/test"] + [
        f"{project}/{config}/test" for config, _, _ in ALL_DATABASES_LEGS[1:]
        for project in PROJECTS_ON_ALL_DATABASES]
    assert tasks == expected_tasks, f"tasks of testAllDatabases: {tasks}, expected {expected_tasks}"

    keys = ("forkOptions", "testReportsDirectory")
    shows = [f"show {project}/{config}/{key}" for project in PROJECTS_ON_ALL_DATABASES
             for config, _, _ in ALL_DATABASES_LEGS for key in keys]
    command = sbt + ([setup] if setup else []) + shows
    result = subprocess.run(command, cwd=UC_ROOT, env=env, capture_output=True, text=True,
                            check=False)
    output = result.stdout + result.stderr
    assert result.returncode == 0, f"{command!r} exited with {result.returncode}\n{output}"
    forks = re.findall(r"^\[info\] ForkOptions\(.*$", output, re.MULTILINE)
    databases = [(re.search(r"UC_TEST_DATABASE -> (\w+)", fork) or [None, ""])[1] for fork in forks]
    expected_databases = [database for _ in PROJECTS_ON_ALL_DATABASES
                          for _, database, _ in ALL_DATABASES_LEGS]
    assert databases == expected_databases, (
        f"fork environment of the Test, Postgres18Test and MySQL8Test legs of testAllDatabases "
        f"for server, cli and spark: {databases}\n{output}")
    # cli's tests read files relative to the repository root, so each of its legs keeps the working
    # directory cli's Test sets (the fork options hold it right after the empty JVM options).
    working_directories = [(re.search(r"Vector\(\), (Some\([^)]*\)|None), Vector", fork) or
                            [None, ""])[1] for fork in forks]
    legs = len(ALL_DATABASES_LEGS)
    first = list(PROJECTS_ON_ALL_DATABASES).index("cli") * legs
    assert working_directories[first:first + legs] == [f"Some({UC_ROOT})"] * legs, (
        f"working directories of the Test, Postgres18Test and MySQL8Test legs of cli: "
        f"{working_directories[first:first + legs]}\n{output}")
    directories = re.findall(r"^\[info\] (/.*?)\s*$", output, re.MULTILINE)
    expected_directories = [str(UC_ROOT / base / "target" / directory)
                            for base in PROJECTS_ON_ALL_DATABASES.values()
                            for _, _, directory in ALL_DATABASES_LEGS]
    assert directories == expected_directories, (
        f"report directories of the Test, Postgres18Test and MySQL8Test legs for server, cli and "
        f"spark: {directories}\n{output}")


def check_all_databases_alias_failure() -> None:
    # When the `alias` sbt call fails, the check must show sbt's own output, not an AttributeError.
    with tempfile.TemporaryDirectory() as tmp:
        launcher = Path(tmp) / "build" / "sbt"
        launcher.parent.mkdir()
        launcher.write_text("#!/bin/sh\necho 'sbt-failure-marker' >&2\nexit 1\n")
        launcher.chmod(0o755)
        saved = globals()["UC_ROOT"]
        globals()["UC_ROOT"] = Path(tmp)
        try:
            check_all_databases_h2_leg()
        except AssertionError as e:
            assert "sbt-failure-marker" in str(e), f"sbt output missing from: {e}"
        except Exception as e:
            raise AssertionError(f"expected an assertion with sbt's output, got {e!r}") from e
        else:
            raise AssertionError("check_all_databases_h2_leg passed although sbt failed")
        finally:
            globals()["UC_ROOT"] = saved


def check_all_databases_guard_checkout_with_spaces() -> None:
    # sbt prints a report directory as `[info] <path>`, and a checkout path may hold a space, so the
    # guard must still accept the correct output of a launcher run from such a checkout.
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp) / "uc checkout"
        launcher = root / "build" / "sbt"
        launcher.parent.mkdir(parents=True)
        tasks = ["root/Test/test"] + [f"{project}/{config}/test"
                                      for config, _, _ in ALL_DATABASES_LEGS[1:]
                                      for project in PROJECTS_ON_ALL_DATABASES]
        cases = [f"alias) echo '  testAllDatabases = all {' '.join(tasks)}';;"]
        for project, base in PROJECTS_ON_ALL_DATABASES.items():
            for config, database, directory in ALL_DATABASES_LEGS:
                cases.append(f'"show {project}/{config}/forkOptions") echo "[info] ForkOptions('
                             f'None, None, Map(UC_TEST_DATABASE -> {database}), Vector(), '
                             f'Some({root}), Vector(), false)";;')
                cases.append(f'"show {project}/{config}/testReportsDirectory") '
                             f'echo "[info] {root}/{base}/target/{directory}";;')
        launcher.write_text('#!/bin/sh\nfor a in "$@"; do case "$a" in\n' + "\n".join(cases) +
                            "\nesac; done\n")
        launcher.chmod(0o755)
        saved = globals()["UC_ROOT"]
        globals()["UC_ROOT"] = root
        try:
            check_all_databases_h2_leg()
        finally:
            globals()["UC_ROOT"] = saved


def check_all_databases_guard_reads_test_scope() -> None:
    # The guard above must notice a wrong environment in the Test leg's own fork options. Set only
    # `server / Test / envVars` to MYSQL_8 (the project-level envVars stay H2) between the alias's
    # setup and the guard's `show` commands, and run the real guard: it has to fail.
    real_run = subprocess.run

    def run_with_test_scope_override(command, *args, **kwargs):
        first_show = next((i for i, a in enumerate(command) if a.startswith("show server/")), None)
        if first_show is not None:
            override = 'set server / Test / envVars := Map("UC_TEST_DATABASE" -> "MYSQL_8")'
            command = command[:first_show] + [override] + command[first_show:]
        return real_run(command, *args, **kwargs)

    subprocess.run = run_with_test_scope_override
    try:
        check_all_databases_h2_leg()
    except AssertionError as e:
        assert "fork environment" in str(e), f"the guard failed for another reason: {e}"
        return
    finally:
        subprocess.run = real_run
    raise AssertionError("the testAllDatabases guard passed although server / Test / envVars is "
                         "MYSQL_8: it does not read the Test leg's own fork options")


def check_all_databases_h2_leg_every_project() -> None:
    # The H2 leg of testAllDatabases must run every project's tests, also in a session that has
    # selected one project (a bare `test` then runs only that project's). The tests are replaced by
    # a marker, and the database legs are left out.
    sbt = [str(UC_ROOT / "build" / "sbt"), "-no-colors", "-batch"]
    _, tasks = all_databases_alias(sbt)
    h2_tasks = [t for t in tasks if "postgres18" not in t.lower() and "mysql8" not in t.lower()]
    stub = 'set every Test / test := { println("H2_RAN") }'
    command = sbt + ["project server", stub, "all " + " ".join(h2_tasks)]
    result = subprocess.run(command, cwd=UC_ROOT, capture_output=True, text=True, check=False)
    output = result.stdout + result.stderr
    assert result.returncode == 0, f"{command!r} exited with {result.returncode}\n{output}"
    ran = len(re.findall(r"^H2_RAN$", output, re.MULTILINE))
    assert ran > 1, (
        f"after `project server` the H2 leg of testAllDatabases ({h2_tasks}) ran the tests of "
        f"{ran} project, not of every project\n{output}")


def check_database_and_storage_aliases_every_project() -> None:
    # The testOnDatabase and testOnStorage aliases must run every aggregated project's tests, even
    # in a session that has selected one project (a bare `test` then runs only that project's).
    # Each alias runs after `project server` with Test / test replaced by a marker, and its count
    # is compared with `root/Test/test` in the same session.
    sbt = [str(UC_ROOT / "build" / "sbt"), "-no-colors", "-batch"]
    aliases = {
        name: body for name, body in sbt_aliases(sbt).items()
        if name.startswith("test") and name != "testAllDatabases"
        and ("UC_TEST_DATABASE" in body or "UC_TEST_STORAGE" in body)
    }
    assert {"testPostgres18", "testMinIO"} <= aliases.keys(), (
        f"database or storage aliases missing from: {sorted(aliases)}")

    commands = ["project server", 'set every Test / test := { println("RAN:root") }',
                "root/Test/test"]
    for name in aliases:
        commands += ["project server", f'set every Test / test := {{ println("RAN:{name}") }}',
                     name]
    result = subprocess.run(sbt + commands, cwd=UC_ROOT, capture_output=True, text=True,
                            check=False)
    output = result.stdout + result.stderr
    assert result.returncode == 0, f"{sbt + commands!r} exited with {result.returncode}\n{output}"

    expected = len(re.findall(r"^RAN:root$", output, re.MULTILINE))
    assert expected > 1, f"root/Test/test ran only {expected} project\n{output}"
    for name, body in aliases.items():
        ran = len(re.findall(rf"^RAN:{re.escape(name)}$", output, re.MULTILINE))
        assert ran == expected, (
            f"after `project server` {name} ({body}) ran the tests of {ran} of "
            f"{expected} projects\n{output}")


def check_database_legs_run_tests() -> None:
    # Each leg runs the suites it takes from Test and writes its reports to its own directory. The
    # suite needs no Docker, so the PostgreSQL and MySQL legs run it without a container.
    suite = "io.unitycatalog.server.utils.NormalizedURLTest"
    started = time.time()
    command = [str(UC_ROOT / "build" / "sbt"), "-no-colors", "-batch"] + [
        f"server/{config}/testOnly {suite}" for config, _, _ in ALL_DATABASES_LEGS]
    result = subprocess.run(command, cwd=UC_ROOT, capture_output=True, text=True, check=False)
    output = result.stdout + result.stderr
    assert result.returncode == 0, f"{command!r} exited with {result.returncode}\n{output}"
    for _, _, directory in ALL_DATABASES_LEGS:
        report = UC_ROOT / "server" / "target" / directory / f"TEST-{suite}.xml"
        assert report.is_file() and report.stat().st_mtime >= started - 1, (
            f"no report of this run at {report}\n{output}")
        tests = int(ElementTree.parse(report).getroot().get("tests", 0))
        assert tests > 0, f"{report} holds no test\n{output}"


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
    check_per_database_durations(run_tests)
    check_cgroup_memory(run_tests)
    check_conf_stamps(run_tests)
    check_stop_process_group(run_tests)
    check_stop_process_group(run_tests, interrupt=True)
    check_concurrency_limit()
    check_all_databases_h2_leg()
    check_all_databases_alias_failure()
    check_all_databases_guard_checkout_with_spaces()
    check_all_databases_guard_reads_test_scope()
    check_all_databases_h2_leg_every_project()
    check_database_and_storage_aliases_every_project()
    check_database_legs_run_tests()
    check_sbt_errors_plain_under_ci()
    check_parallel_run()
    print("PASS: dev/run-tests.py validates its arguments and runs client/test in 2 test JVMs")


if __name__ == "__main__":
    main()
