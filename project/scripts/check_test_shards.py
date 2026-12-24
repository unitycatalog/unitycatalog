#!/usr/bin/env python3
"""Checks that the shards of a CI test run together ran every suite once.

usage:
  check_test_shards.py <dir> <database>:<shards>[,...] [<suite that must run without skips> ...]

<dir> holds one directory per shard job, named test-shard-<database>-<i> for i from 1 to the
database's number of shards. Each holds the suite lists its TEST_SHARD run wrote
(target/test-shard/<project>.all and .mine, see project/TestParallelization.scala) and its JUnit
reports (TEST-<suite>.xml). For each database, every shard must list the same suites for a
project, and each suite must be in exactly one project's and one shard's list, which must have
its report while no other shard does. Each named suite must have run tests and skipped none, on
every database.
"""

import re
import sys
from collections import defaultdict
from pathlib import Path
from xml.etree import ElementTree

SHARD_DIR = re.compile(r"test-shard-(.+)-(\d+)")


def read_suites(path):
    return {line.strip() for line in path.read_text().splitlines() if line.strip()}


def reports(shard):
    """The JUnit reports under the shard's directory, by suite."""
    return {report.stem.removeprefix("TEST-"): report for report in shard.rglob("TEST-*.xml")}


def check(root, expected, required):
    """Returns the problems found under root, one line each; expected maps database to shards."""
    problems = []
    shards = defaultdict(list)
    indexes = defaultdict(set)
    for shard in sorted(path for path in root.iterdir() if path.is_dir()):
        match = SHARD_DIR.fullmatch(shard.name)
        if not match:
            problems.append(f"{shard.name}: not a test-shard-<database>-<i> directory")
            continue
        shards[match.group(1)].append(shard)
        indexes[match.group(1)].add(int(match.group(2)))
    for database, count in sorted(expected.items()):
        for index in range(1, count + 1):
            if index not in indexes[database]:
                problems.append(f"{database}: shard {index} of {count} has no output")
        for index in sorted(i for i in indexes[database] if not 1 <= i <= count):
            problems.append(f"{database}: shard {index} is not one of the {count} expected")
    for database in sorted(set(shards) - set(expected)):
        problems.append(f"{database}: shards of a database that is not expected")

    for database, database_shards in sorted(shards.items()):
        everything = defaultdict(dict)  # project -> shard -> all suites
        owner = {}  # (project, suite) -> shard that ran it
        listed_by = {}  # suite -> project; a report is per suite, so only one project may list it
        found = {}
        for shard in database_shards:
            found[shard.name] = reports(shard)
            listings = sorted(shard.rglob("test-shard/*.all"))
            if not listings:
                # Without TEST_SHARD, sbt writes none and the shard ran every suite.
                problems.append(f"{database}: {shard.name} wrote no suite lists")
            for listing in listings:
                project = listing.stem
                everything[project][shard.name] = read_suites(listing)
                mine = listing.with_suffix(".mine")
                for suite in read_suites(mine) if mine.exists() else set():
                    if listed_by.setdefault(suite, project) != project:
                        problems.append(
                            f"{database}: {suite} is listed by {listed_by[suite]} and {project}")
                    if (project, suite) in owner:
                        problems.append(
                            f"{database}: {suite} ran in {owner[project, suite]} and {shard.name}")
                    owner[project, suite] = shard.name
                    if suite not in found[shard.name]:
                        problems.append(f"{database}: {suite} has no report in {shard.name}")

        # A shard that ran a suite another shard owns, or one in no suite list (a project that
        # TEST_SHARD does not split), did not keep to its share.
        owners = {suite: shard for (_, suite), shard in owner.items()}
        for name, shard_reports in sorted(found.items()):
            for suite in sorted(set(shard_reports) - set(owners)):
                problems.append(f"{database}: {suite} ran in {name} but is in no suite list")
            for suite in sorted(set(shard_reports) & set(owners)):
                if owners[suite] != name:
                    problems.append(
                        f"{database}: {suite} ran in {name} too, which is not its shard")

        names = {shard.name for shard in database_shards}
        for project, listings in sorted(everything.items()):
            if set(listings) != names:
                missing = ", ".join(sorted(names - set(listings)))
                problems.append(f"{database}: {project} has no suite list in {missing}")
            suites = set().union(*listings.values())
            if any(listed != suites for listed in listings.values()):
                problems.append(f"{database}: the shards list different suites for {project}")
            for suite in sorted(suites):
                if (project, suite) not in owner:
                    problems.append(f"{database}: {suite} ran in no shard")

        all_reports = {}
        for shard_reports in found.values():
            all_reports.update(shard_reports)
        for suite in required:
            report = all_reports.get(suite)
            if report is None:
                problems.append(f"{database}: {suite} did not run: no test report")
                continue
            testsuite = ElementTree.parse(report).getroot()
            if int(testsuite.get("tests", "0")) == 0:
                problems.append(f"{database}: {suite} ran no tests")
            if int(testsuite.get("skipped", "0")) != 0:
                problems.append(
                    f"{database}: {suite} skipped tests; is UC_TEST_MIGRATION_CHECKS set?")
    return problems


def main(argv):
    if len(argv) < 3:
        print(__doc__, file=sys.stderr)
        return 2
    expected = {}
    for entry in argv[2].split(","):
        database, _, count = entry.partition(":")
        expected[database] = int(count)
    problems = check(Path(argv[1]), expected, argv[3:])
    for problem in problems:
        print(f"::error::{problem}")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
