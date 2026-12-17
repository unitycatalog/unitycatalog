#!/usr/bin/env python3
"""Sets the version of every AI package in ai/ to the given Python version.

Usage: update-ai-versions.py <version> | --check-version <version>

Updates, for each package, `version` in pyproject.toml, `VERSION` in version.py and the editable
package entries in uv.lock. Also sets the `unitycatalog-ai` bound in each integration, the
`unitycatalog-client` requirement in ai/core/pyproject.toml and the `unitycatalog-client` entry in
each uv.lock to the same version, with the next minor version as the upper bound. All edits are
validated before any file is written. `--check-version` only validates the version format.
"""

import re
import sys
from pathlib import Path


def replace_once(path, text, pattern, replacement):
    """Returns text with the one match of pattern replaced, without writing anything."""
    updated, count = re.subn(pattern, replacement, text, flags=re.MULTILINE)
    if count != 1:
        raise ValueError(f"Expected one match in {path}, found {count}")
    return updated


def parse_version(version):
    """Returns the (major, minor) of a release, release candidate or dev version, or exits."""
    match = re.fullmatch(r"(\d+)\.(\d+)\.\d+(?:-?rc\d+)?(?:\.dev\d+)?", version)
    if not match:
        raise SystemExit(
            f"Unsupported Python version: {version} "
            "(expected X.Y.Z, X.Y.Z-rcN or X.Y.ZrcN, optionally followed by .devN)"
        )
    return int(match[1]), int(match[2])


def main(version):
    major, minor = parse_version(version)
    upper_bound = f"{major}.{minor + 1}.0"
    ai_dir = Path(__file__).resolve().parents[3] / "ai"
    packages = [
        ai_dir / "core",
        *sorted(p.parent for p in (ai_dir / "integrations").glob("*/pyproject.toml")),
    ]

    # Compute every edit first, so a failure leaves the checkout untouched.
    edits = {}
    for package in packages:
        pyproject = package / "pyproject.toml"
        text = pyproject.read_text()
        name = re.search(r'^name = "([^"]+)"$', text, re.MULTILINE).group(1)
        text = replace_once(pyproject, text, r'^version = "[^"]+"$', f'version = "{version}"')
        dependency = "unitycatalog-client" if package.name == "core" else "unitycatalog-ai"
        text, count = re.subn(
            rf"({dependency}(?:\[[^]]+\])?)>=[^,\"]+,\s*<[^\"]+",
            lambda m: f"{m[1]}>={version},<{upper_bound}",
            text,
        )
        if count == 0:
            raise ValueError(f"No {dependency} dependency in {pyproject}")
        edits[pyproject] = text
        version_file = package / "src" / "unitycatalog" / "ai" / package.name / "version.py"
        edits[version_file] = replace_once(
            version_file, version_file.read_text(), r'^VERSION = "[^"]+"$', f'VERSION = "{version}"'
        )
        # Local project versions change without changing the dependency resolution.
        lock = package / "uv.lock"
        text = lock.read_text()
        for locked_name in {name, "unitycatalog-ai", "unitycatalog-client"}:
            text = replace_once(
                lock,
                text,
                rf'(^name = "{re.escape(locked_name)}"\nversion = ")[^"]+("$)',
                rf"\g<1>{version}\g<2>",
            )
        edits[lock] = text

    for path, text in edits.items():
        path.write_text(text)


if __name__ == "__main__":
    if sys.argv[1] == "--check-version":
        parse_version(sys.argv[2])
    else:
        main(sys.argv[1])
