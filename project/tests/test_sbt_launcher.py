#!/usr/bin/env python3
"""Check build/sbt's launcher checksum paths offline, with stubbed downloads, hash tools and java."""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from dataclasses import dataclass, field
from pathlib import Path


UC_ROOT = Path(__file__).resolve().parents[2]
SBT_VERSION = re.search(
    r"sbt\.version\s*=\s*(\S+)", (UC_ROOT / "project" / "build.properties").read_text()
).group(1)
JAR_PATH = f"build/sbt-launch-{SBT_VERSION}.jar"
JAR_URL_PATH = f"org/scala-sbt/sbt-launch/{SBT_VERSION}/sbt-launch-{SBT_VERSION}.jar"
PRIMARY = f"https://maven-central.storage-download.googleapis.com/maven2/{JAR_URL_PATH}"
BACKUP = f"https://repo1.maven.org/maven2/{JAR_URL_PATH}"
GOOD = "good launcher"
BAD = "tampered launcher"
SYSTEM_TOOLS = ("awk", "basename", "cat", "dirname", "grep", "mv", "readlink", "rm", "sed")

CURL_STUB = """
import json, os, sys
url = sys.argv[-1]
with open(os.environ["STUB_LOG"], "a") as log:
    log.write(f"fetch {url}\\n")
body = json.loads(os.environ["STUB_DOWNLOADS"]).get(url)
if body is None:
    sys.exit(22)
sys.stdout.write(body)
"""
HASH_STUB = """
import hashlib, sys
with open(sys.argv[-1], "rb") as f:
    print(hashlib.sha256(f.read()).hexdigest() + "  " + sys.argv[-1])
"""
JAVA_STUB = """
import os, sys
with open(os.environ["STUB_LOG"], "a") as log:
    log.write("java " + " ".join(sys.argv[1:]) + "\\n")
"""
FAILING_STUB = "import sys; sys.exit(1)"


@dataclass
class Case:
    name: str
    expected_exit: int
    expected_jar: str | None
    expected_fetches: list[str] = field(default_factory=list)
    sbt_version: str = SBT_VERSION
    cached: str | None = None
    downloads: dict[str, str] = field(default_factory=dict)
    hash_tools: tuple[str, ...] = ("sha256sum",)
    rm_fails: bool = False
    args: tuple[str, ...] = ()
    inherited_sbt_jar: str | None = None
    expected_cached: str | None = None


CASES = [
    Case("valid cached jar runs without a download", 0, JAR_PATH, cached=GOOD,
         expected_cached=GOOD),
    Case("corrupt cached jar is re-downloaded", 0, JAR_PATH, [PRIMARY], cached=BAD,
         downloads={PRIMARY: GOOD}, expected_cached=GOOD),
    Case("corrupt cached jar that cannot be deleted is not run", 1, None, cached=BAD,
         rm_fails=True, expected_cached=BAD),
    Case("primary checksum mismatch falls back to backup", 0, JAR_PATH, [PRIMARY, BACKUP],
         downloads={PRIMARY: BAD, BACKUP: GOOD}, expected_cached=GOOD),
    Case("failed primary download falls back to backup", 0, JAR_PATH, [PRIMARY, BACKUP],
         downloads={BACKUP: GOOD}, expected_cached=GOOD),
    Case("both URLs failing verification is fatal", 255, None, [PRIMARY, BACKUP],
         downloads={PRIMARY: BAD, BACKUP: BAD}),
    Case("sbt.version without a recorded hash fails closed", 1, None, sbt_version="0.0.1",
         downloads={PRIMARY: GOOD}),
    Case("no hash tool fails closed", 1, None, hash_tools=(), downloads={PRIMARY: GOOD}),
    Case("shasum alone is enough", 0, JAR_PATH, [PRIMARY], hash_tools=("shasum",),
         downloads={PRIMARY: GOOD}, expected_cached=GOOD),
    Case("-sbt-jar skips the default launcher checks", 0, "custom.jar", sbt_version="0.0.1",
         args=("-sbt-jar", "custom.jar")),
    Case("an inherited sbt_jar skips the default launcher checks", 0, "custom.jar",
         sbt_version="0.0.1", inherited_sbt_jar="custom.jar"),
    Case("-sbt-jar without a path fails before any download", 1, None, args=("-sbt-jar",),
         downloads={PRIMARY: GOOD}),
    Case("-help exits before any download", 1, None, args=("-help",), downloads={PRIMARY: GOOD}),
]


def write_stub(path: Path, body: str) -> None:
    path.write_text(f"#!{sys.executable}\n{body}")
    path.chmod(0o755)


def make_checkout(work: Path, case: Case) -> None:
    # The allowlist holds the hash of the real launcher, so the copy under test records GOOD's hash.
    lib = (UC_ROOT / "build" / "sbt-launch-lib.bash").read_text()
    recorded = re.search(rf'{re.escape(SBT_VERSION)}\) echo "([0-9a-f]{{64}})"', lib)
    assert recorded, f"No recorded hash for sbt {SBT_VERSION} in sbt-launch-lib.bash"
    lib = lib.replace(recorded.group(1), hashlib.sha256(GOOD.encode()).hexdigest())

    (work / "build").mkdir()
    (work / "project").mkdir()
    shutil.copy(UC_ROOT / "build" / "sbt", work / "build" / "sbt")
    (work / "build" / "sbt-launch-lib.bash").write_text(lib)
    (work / "project" / "build.properties").write_text(f"sbt.version={case.sbt_version}\n")
    (work / "custom.jar").write_text("custom launcher")
    if case.cached is not None:
        (work / JAR_PATH).write_text(case.cached)

    bin_dir = work / "bin"
    bin_dir.mkdir()
    for tool in SYSTEM_TOOLS:
        if not (tool == "rm" and case.rm_fails):
            (bin_dir / tool).symlink_to(shutil.which(tool, path=os.defpath))
    if case.rm_fails:
        write_stub(bin_dir / "rm", FAILING_STUB)
    for tool in case.hash_tools:
        write_stub(bin_dir / tool, HASH_STUB)
    write_stub(bin_dir / "curl", CURL_STUB)
    write_stub(bin_dir / "java", JAVA_STUB)


def check(case: Case) -> None:
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp)
        make_checkout(work, case)
        log = work / "stub.log"
        log.touch()
        env = {
            "PATH": str(work / "bin"),
            "HOME": str(work),
            "JAVA_HOME": str(work),  # build/sbt runs $JAVA_HOME/bin/java, the stub
            "STUB_LOG": str(log),
            "STUB_DOWNLOADS": json.dumps(case.downloads),
        }
        if case.inherited_sbt_jar is not None:
            env["sbt_jar"] = case.inherited_sbt_jar
        result = subprocess.run(
            [shutil.which("bash"), "build/sbt", *case.args],
            cwd=work, env=env, capture_output=True, text=True, check=False,
        )

        calls = log.read_text().splitlines()
        fetches = [line.removeprefix("fetch ") for line in calls if line.startswith("fetch ")]
        java_jars = [line.split(" -jar ")[1].split()[0] for line in calls if " -jar " in line]
        jar = work / JAR_PATH
        part = work / f"{JAR_PATH}.part"
        actual = {
            "exit": result.returncode,
            "jar": java_jars[0] if java_jars else None,
            "fetches": fetches,
            "cached": jar.read_text() if jar.exists() else None,
            # A failed curl leaves an empty .part behind; only rejected bytes must not survive.
            "kept .part": (part.read_text() or None) if part.exists() else None,
        }
        expected = {
            "exit": case.expected_exit,
            "jar": case.expected_jar,
            "fetches": case.expected_fetches,
            "cached": case.expected_cached,
            "kept .part": None,
        }
        assert actual == expected, (
            f"{case.name}\nexpected: {expected}\nactual:   {actual}\n"
            f"stdout:\n{result.stdout}\nstderr:\n{result.stderr}"
        )


def main() -> None:
    for case in CASES:
        check(case)
        print(f"ok - {case.name}")


if __name__ == "__main__":
    main()
