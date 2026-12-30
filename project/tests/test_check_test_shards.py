#!/usr/bin/env python3
"""Check project/scripts/check_test_shards.py against made-up shard outputs, and that the CI shards
run every project of the root aggregate but the Spark connector."""

import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path


UC_ROOT = Path(__file__).resolve().parents[2]
SCRIPT = UC_ROOT / "project" / "scripts" / "check_test_shards.py"
ACTION = UC_ROOT / ".github" / "actions" / "run-uc-unit-tests" / "action.yml"
REQUIRED = "io.uc.MigrationChecksTest"


def shard(root: Path, name: str, everything: list, mine: list, reports: dict) -> None:
    """Writes a shard job's suite lists and its reports, {suite: (tests, skipped)}."""
    listing = root / name / "target" / "test-shard"
    listing.mkdir(parents=True)
    (listing / "server.all").write_text("\n".join(everything) + "\n")
    (listing / "server.mine").write_text("".join(suite + "\n" for suite in mine))
    for suite, (tests, skipped) in reports.items():
        report = root / name / "server" / "target" / "test-reports" / f"TEST-{suite}.xml"
        report.parent.mkdir(parents=True, exist_ok=True)
        report.write_text(f'<testsuite name="{suite}" tests="{tests}" skipped="{skipped}"/>')


def run(root: Path, expected: str) -> subprocess.CompletedProcess:
    return subprocess.run([sys.executable, "-I", str(SCRIPT), str(root), expected, REQUIRED],
                          capture_output=True, text=True)


def two_shards(root: Path, second_mine=None, second_reports=None, second_all=None) -> None:
    everything = ["io.uc.ATest", "io.uc.BTest", REQUIRED]
    shard(root, "test-shard-MYSQL_8-1", everything, ["io.uc.ATest", REQUIRED],
          {"io.uc.ATest": (3, 0), REQUIRED: (2, 0)})
    shard(root, "test-shard-MYSQL_8-2", everything if second_all is None else second_all,
          ["io.uc.BTest"] if second_mine is None else second_mine,
          {"io.uc.BTest": (1, 0)} if second_reports is None else second_reports)


def h2_shards(root: Path, skipped: int = 0) -> None:
    """Two H2 shards; the second owns the required suite."""
    everything = ["io.uc.ATest", REQUIRED]
    shard(root, "test-shard-H2-1", everything, ["io.uc.ATest"], {"io.uc.ATest": (3, 0)})
    shard(root, "test-shard-H2-2", everything, [REQUIRED], {REQUIRED: (2, skipped)})


def expect(setup, code: int, message: str, expected: str = "MYSQL_8:2") -> None:
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        setup(root)
        result = run(root, expected)
        assert result.returncode == code and message in result.stdout, (
            f"expected exit {code} with {message!r}, got {result.returncode}:\n{result.stdout}")


def check_shard_projects() -> None:
    """A project in the root aggregate but not in the shards' sbt command would run nowhere."""
    aggregate = re.search(r"lazy val root = .*?\.aggregate\(([^)]*)\)",
                          (UC_ROOT / "build.sbt").read_text(), re.S).group(1)
    expected = {name.strip() for name in aggregate.split(",")} - {"spark"}
    command = re.search(r'"all ([^"]*)"', ACTION.read_text()).group(1)
    sharded = {task.removesuffix("/test") for task in command.split()}
    assert sharded == expected, (
        f"the server-tests command in {ACTION.relative_to(UC_ROOT)} must test the root aggregate "
        f"but spark: missing {sorted(expected - sharded)}, extra {sorted(sharded - expected)}")


def check_late_partial_rerun() -> None:
    """GitHub allows a rerun of a failed job for 30 days; the shards that did not rerun keep their
    artifacts only for the retention days of the upload, and the check needs every shard's."""
    upload = re.search(r"name: test-shard-.*?retention-days: (\d+)", ACTION.read_text(), re.S)
    retention_days = int(upload.group(1))
    rerun_days_after_the_run = 30
    expired = retention_days < rerun_days_after_the_run

    def setup(root: Path) -> None:
        # Shard 1 passed in the first attempt; only shard 2 was rerun.
        two_shards(root)
        if expired:
            shutil.rmtree(root / "test-shard-MYSQL_8-1")
    expect(setup, 0, "")


def check_validation_mode() -> None:
    """The action's first step accepts the two modes its test steps run for and fails any other
    value, which would otherwise skip every test step and pass."""
    step = re.search(r"- name: Validate test mode\n.*?run: \|\n(.*?)\n\n", ACTION.read_text(), re.S)
    script = "\n".join(line[8:] for line in step.group(1).splitlines())
    for mode, code in (("spark-tests", 0), ("server-tests", 0), ("all-tests", 1), ("", 1)):
        result = subprocess.run(["bash", "-c", script], env={"VALIDATION_MODE": mode},
                                capture_output=True, text=True)
        assert result.returncode == code and (code == 0 or f"Unknown validation-mode '{mode}'" in
                                              result.stdout), (mode, result.returncode, result.stdout)


def main() -> None:
    check_shard_projects()
    check_validation_mode()
    check_late_partial_rerun()
    expect(two_shards, 0, "")
    expect(lambda root: two_shards(root, second_mine=[], second_reports={}), 1,
           "io.uc.BTest ran in no shard")
    expect(lambda root: two_shards(root, second_mine=["io.uc.BTest", "io.uc.ATest"],
                                   second_reports={"io.uc.BTest": (1, 0), "io.uc.ATest": (3, 0)}),
           1, "io.uc.ATest ran in test-shard-MYSQL_8-1 and test-shard-MYSQL_8-2")
    expect(lambda root: two_shards(root, second_reports={}), 1,
           "io.uc.BTest has no report in test-shard-MYSQL_8-2")
    expect(lambda root: two_shards(root, second_all=["io.uc.BTest"]), 1,
           "the shards list different suites for server")

    def without_lists(root: Path) -> None:
        two_shards(root)
        for listing in (root / "test-shard-MYSQL_8-2" / "target" / "test-shard").iterdir():
            listing.unlink()
    expect(without_lists, 1, "MYSQL_8: test-shard-MYSQL_8-2 wrote no suite lists")

    def one_shard_lists_cli(root: Path) -> None:
        two_shards(root)
        listing = root / "test-shard-MYSQL_8-1" / "target" / "test-shard"
        (listing / "cli.all").write_text("io.uc.CliTest\n")
        (listing / "cli.mine").write_text("io.uc.CliTest\n")
        report = root / "test-shard-MYSQL_8-1" / "server" / "target" / "test-reports"
        (report / "TEST-io.uc.CliTest.xml").write_text('<testsuite tests="1" skipped="0"/>')
    expect(one_shard_lists_cli, 1, "MYSQL_8: cli has no suite list in test-shard-MYSQL_8-2")

    def no_tests(root: Path) -> None:
        shard(root, "test-shard-H2-1", [REQUIRED], [REQUIRED], {REQUIRED: (0, 0)})
    expect(no_tests, 1, f"H2: {REQUIRED} ran no tests", "H2:1")

    def skipped(root: Path) -> None:
        shard(root, "test-shard-H2-1", ["io.uc.ATest", REQUIRED], ["io.uc.ATest", REQUIRED],
              {"io.uc.ATest": (3, 0), REQUIRED: (2, 2)})
    expect(skipped, 1, f"H2: {REQUIRED} skipped tests", "H2:1")

    def not_listed(root: Path) -> None:
        shard(root, "test-shard-H2-1", ["io.uc.ATest"], ["io.uc.ATest"], {"io.uc.ATest": (3, 0)})
    expect(not_listed, 1, f"H2: {REQUIRED} did not run: no test report", "H2:1")
    expect(lambda root: (root / "other").mkdir(), 1, "other: not a test-shard-<database>-<i>")
    expect(lambda root: None, 1, "MYSQL_8: shard 1 of 2 has no output")
    expect(two_shards, 1, "H2: shard 1 of 1 has no output", "MYSQL_8:2,H2:1")
    expect(two_shards, 1, "MYSQL_8: shards of a database that is not expected", "H2:0")
    expect(lambda root: two_shards(root, second_reports={"io.uc.BTest": (1, 0),
                                                         "io.uc.ATest": (3, 0)}),
           1, "MYSQL_8: io.uc.ATest ran in test-shard-MYSQL_8-2 too, which is not its shard")

    def three_shards(root: Path) -> None:
        two_shards(root)
        shard(root, "test-shard-MYSQL_8-3", ["io.uc.ATest", "io.uc.BTest", REQUIRED], [], {})
    expect(three_shards, 1, "MYSQL_8: shard 3 is not one of the 2 expected")

    def unsharded_project(root: Path) -> None:
        two_shards(root)
        for index in (1, 2):
            report = root / f"test-shard-MYSQL_8-{index}" / "docs" / "target" / "test-reports"
            report.mkdir(parents=True)
            (report / "TEST-io.uc.DocsTest.xml").write_text('<testsuite tests="1" skipped="0"/>')
    expect(unsharded_project, 1,
           "MYSQL_8: io.uc.DocsTest ran in test-shard-MYSQL_8-1 but is in no suite list")

    def two_projects(root: Path) -> None:
        two_shards(root)
        for index, mine in ((1, ""), (2, "io.uc.CliTest\n")):
            listing = root / f"test-shard-MYSQL_8-{index}" / "target" / "test-shard"
            (listing / "cli.all").write_text("io.uc.CliTest\n")
            (listing / "cli.mine").write_text(mine)
        report = root / "test-shard-MYSQL_8-2" / "server" / "target" / "test-reports"
        (report / "TEST-io.uc.CliTest.xml").write_text('<testsuite tests="1" skipped="0"/>')
    expect(two_projects, 0, "")

    def suite_in_two_projects(root: Path) -> None:
        # One report would satisfy both projects' entries, so the repeat is reported.
        two_shards(root)
        for index, mine in ((1, "io.uc.ATest\n"), (2, "")):
            listing = root / f"test-shard-MYSQL_8-{index}" / "target" / "test-shard"
            (listing / "cli.all").write_text("io.uc.ATest\n")
            (listing / "cli.mine").write_text(mine)
    expect(suite_in_two_projects, 1, "MYSQL_8: io.uc.ATest is listed by cli and server")

    # Each database's shards are checked on their own: one database's clean report of a required
    # suite does not cover another's.
    expect(lambda root: (two_shards(root), h2_shards(root)), 0, "", "MYSQL_8:2,H2:2")
    expect(lambda root: (two_shards(root), h2_shards(root, skipped=1)), 1,
           f"H2: {REQUIRED} skipped tests", "MYSQL_8:2,H2:2")

    def required_only_on_h2(root: Path) -> None:
        h2_shards(root)
        shard(root, "test-shard-MYSQL_8-1", ["io.uc.ATest"], ["io.uc.ATest"],
              {"io.uc.ATest": (3, 0)})
    expect(required_only_on_h2, 1, f"MYSQL_8: {REQUIRED} did not run: no test report",
           "MYSQL_8:1,H2:2")
    print("PASS: check_test_shards.py fails on suites run in no shard, in two, in a shard that "
          "does not own them, that two projects list, or outside every suite list, missing "
          "reports, differing suite lists, missing or extra shards, missing suite lists, and "
          "required suites that ran no tests or skipped some, on any database; the shards' sbt "
          "command tests the root aggregate but spark")


if __name__ == "__main__":
    main()
