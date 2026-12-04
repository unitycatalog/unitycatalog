#!/usr/bin/env python3

import re
import sys
from pathlib import Path


def replace_once(path, pattern, replacement):
    text = path.read_text()
    updated, count = re.subn(pattern, replacement, text, flags=re.MULTILINE)
    if count != 1:
        raise ValueError(f"Expected one match in {path}, found {count}")
    path.write_text(updated)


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

    for package in packages:
        pyproject = package / "pyproject.toml"
        text = pyproject.read_text()
        name = re.search(r'^name = "([^"]+)"$', text, re.MULTILINE).group(1)
        replace_once(pyproject, r'^version = "[^"]+"$', f'version = "{version}"')
        version_file = package / "src" / "unitycatalog" / "ai" / package.name / "version.py"
        replace_once(version_file, r'^VERSION = "[^"]+"$', f'VERSION = "{version}"')
        dependency = "unitycatalog-client" if package.name == "core" else "unitycatalog-ai"
        text = pyproject.read_text()
        text, count = re.subn(
            rf"({dependency}(?:\[[^]]+\])?)>=[^,\"]+,\s*<[^\"]+",
            lambda m: f"{m[1]}>={version},<{upper_bound}",
            text,
        )
        if count == 0:
            raise ValueError(f"No {dependency} dependency in {pyproject}")
        pyproject.write_text(text)
        # Local project versions change without changing the dependency resolution.
        lock = package / "uv.lock"
        for locked_name in {name, "unitycatalog-ai", "unitycatalog-client"}:
            replace_once(
                lock,
                rf'(^name = "{re.escape(locked_name)}"\nversion = ")[^"]+("$)',
                rf"\g<1>{version}\g<2>",
            )


if __name__ == "__main__":
    if sys.argv[1] == "--check-version":
        parse_version(sys.argv[2])
    else:
        main(sys.argv[1])
