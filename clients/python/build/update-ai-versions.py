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


def main(version):
    match = re.fullmatch(r"(\d+)\.(\d+)\.\d+(?:-?rc\d+)?(?:\.dev\d+)?", version)
    if not match:
        raise SystemExit(f"Unsupported Python version: {version}")
    upper_bound = f"{match[1]}.{int(match[2]) + 1}.0"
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
        if package.name != "core":
            text = pyproject.read_text()
            text, count = re.subn(
                r"(unitycatalog-ai(?:\[[^]]+\])?)>=[^,\"]+,\s*<[^\"]+",
                lambda m: f"{m[1]}>={version},<{upper_bound}",
                text,
            )
            if count == 0:
                raise ValueError(f"No unitycatalog-ai dependency in {pyproject}")
            pyproject.write_text(text)
        # Only the editable project versions change; the dependency resolution stays the same.
        lock = package / "uv.lock"
        for locked_name in {name, "unitycatalog-ai"}:
            replace_once(
                lock,
                rf'(^name = "{re.escape(locked_name)}"\nversion = ")[^"]+("$)',
                rf"\g<1>{version}\g<2>",
            )


if __name__ == "__main__":
    main(sys.argv[1])
