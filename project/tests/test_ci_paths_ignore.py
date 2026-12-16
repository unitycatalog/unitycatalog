#!/usr/bin/env python3
"""Check the paths-ignore lists that keep the JVM workflows off unrelated pull requests."""

import re
from pathlib import Path


WORKFLOWS = Path(__file__).resolve().parents[2] / ".github" / "workflows"


def ignore_lists(workflow: str) -> list:
    """Every paths-ignore list in the workflow file, in order.

    A list runs until the first line indented no deeper than its `paths-ignore:` key. Blank
    lines and comments inside it are skipped, and any other line that is not a quoted
    `- 'pattern'` or `- "pattern"` entry fails the check instead of being dropped.
    """
    lists = []
    current = None
    key_indent = 0
    for number, line in enumerate((WORKFLOWS / workflow).read_text().splitlines(), start=1):
        stripped = line.strip()
        indent = len(line) - len(line.lstrip())
        if stripped == "paths-ignore:":
            current = []
            key_indent = indent
            lists.append(current)
        elif current is None or not stripped or stripped.startswith("#"):
            continue
        elif indent <= key_indent:
            current = None
        else:
            entry = re.fullmatch(r"- (?:'([^']+)'|\"([^\"]+)\")", stripped)
            assert entry, f"{workflow}:{number}: unexpected paths-ignore entry: {stripped}"
            current.append(entry.group(1) or entry.group(2))
    return lists


def is_ignored(path: str, patterns: list) -> bool:
    """GitHub's filter rules for these patterns: `*` stays in one directory, `**` does not."""
    for pattern in patterns:
        regex = re.escape(pattern).replace(r"\*\*", ".*").replace(r"\*", "[^/]*")
        if re.fullmatch(regex, path):
            return True
    return False


def runs(paths: list, patterns: list) -> bool:
    """A workflow runs unless every changed path is ignored."""
    return not all(is_ignored(path, patterns) for path in paths)


def main() -> None:
    [unit] = ignore_lists("unit-tests.yml")
    [python_client] = ignore_lists("python-client-tests.yml")
    cross_spark_push, cross_spark = ignore_lists("cross-spark-build.yml")
    assert unit, "unit-tests.yml has no paths-ignore entries"
    assert python_client == unit, "python-client-tests.yml differs from unit-tests.yml"
    assert cross_spark_push == cross_spark, "cross-spark-build.yml: push and pull_request differ"
    # Cross-Spark ignores Markdown and text files in every directory instead of top-level Markdown.
    expected = ["**.md", "**.txt"] + [p for p in unit if p != "*.md"]
    assert cross_spark == expected, "cross-spark-build.yml differs from unit-tests.yml"

    # (changed paths, Unit Tests and Python Client Tests run, Cross-Spark Build runs)
    cases = [
        (["ai/CHANGELOG.md", "ai/integrations/gemini/src/toolkit.py"], False, False),
        (["docs/usage/tables.md", "mkdocs.yml", "README.md"], False, False),
        (["helm/values.yaml", ".github/workflows/helm-chart-tests.yml"], False, False),
        (["ui/src/App.tsx", "ui-new/server/src/main.rs", ".github/CODEOWNERS"], False, False),
        (["ai/CHANGELOG.md", "server/src/main/java/Foo.java"], True, True),
        (["docs/usage/tables.md", "api/all.yaml"], True, True),
        (["clients/python/build/README.md"], True, False),
        (["build.sbt"], True, True),
        (["version.sbt"], True, True),
        ([".gitignore"], True, True),
        ([".github/workflows/unit-tests.yml"], True, True),
        ([".github/actions/run-uc-unit-tests/action.yml"], True, True),
        (["new-directory/file.py"], True, True),
    ]
    for paths, unit_runs, cross_spark_runs in cases:
        assert runs(paths, unit) == unit_runs, f"unit-tests.yml on {paths}"
        assert runs(paths, cross_spark) == cross_spark_runs, f"cross-spark-build.yml on {paths}"
    print("paths-ignore checks passed")


if __name__ == "__main__":
    main()
