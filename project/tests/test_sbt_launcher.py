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
SYSTEM_TOOLS = (
    "awk", "basename", "cat", "chmod", "dirname", "grep", "mktemp", "mv", "readlink", "rm", "sed",
)

# Stands in for curl ("curl --fail --location --silent <url>") and wget ("wget --quiet -O - <url>"):
# the URL is last and the body goes to stdout. The stub enforces the flags the launcher depends on:
# wget needs -O - so the body lands on stdout for the launcher to redirect into the jar, and curl
# needs --fail so an HTTP error is not downloaded as a body. A missing flag exits non-zero here.
DOWNLOAD_STUB = """
import json, os, sys
tool = os.path.basename(sys.argv[0])
url = sys.argv[-1]
if tool == "wget":
    if sys.argv[-3:-1] != ["-O", "-"]:
        sys.exit("wget must be called with -O - right before the URL so the body goes to stdout")
elif tool == "curl":
    if "--fail" not in sys.argv[1:-1]:
        sys.exit("curl must be called with --fail so HTTP errors are not downloaded as a body")
else:
    sys.exit(f"unexpected downloader executable: {tool}")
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
import json, os, sys
with open(os.environ["STUB_LOG"], "a") as log:
    log.write("java " + " ".join(sys.argv[1:]) + "\\n")
    log.write("argv " + json.dumps(sys.argv[1:]) + "\\n")
"""
CONCURRENT_CURL_STUB = """
import os, sys, time
from pathlib import Path

role = os.environ["ROLE"]
sync = Path(os.environ["SYNC_DIR"])
url = sys.argv[-1]
if role == "good":
    (sync / "good.ino").write_text(str(os.fstat(1).st_ino))
    sys.stdout.write(os.environ["GOOD_CONTENT"])
    sys.stdout.flush()
elif url == os.environ["PRIMARY_URL"]:
    deadline = time.monotonic() + 5
    while not (sync / "good.hashed").exists():
        if time.monotonic() >= deadline:
            raise RuntimeError("timed out waiting for good.hashed")
        time.sleep(0.01)
    (sync / "bad.ino").write_text(str(os.fstat(1).st_ino))
    sys.stdout.write(os.environ["BAD_CONTENT"])
    sys.stdout.flush()
    (sync / "bad.wrote").write_text("1")
else:
    sys.stdout.write(os.environ["GOOD_CONTENT"])
    sys.stdout.flush()
"""
CONCURRENT_HASH_STUB = """
import hashlib, os, sys, time
from pathlib import Path

path = Path(sys.argv[-1])
digest = hashlib.sha256(path.read_bytes()).hexdigest()
if os.environ["ROLE"] == "good":
    sync = Path(os.environ["SYNC_DIR"])
    (sync / "good.hashed").write_text("1")
    deadline = time.monotonic() + 5
    while not (sync / "bad.wrote").exists():
        if time.monotonic() >= deadline:
            raise RuntimeError("timed out waiting for bad.wrote")
        time.sleep(0.01)
print(f"{digest}  {sys.argv[-1]}")
"""
CONCURRENT_JAVA_STUB = """
import os, sys
from pathlib import Path

jar_path = Path(sys.argv[sys.argv.index("-jar") + 1])
sync = Path(os.environ["SYNC_DIR"])
(sync / f"{os.environ['ROLE']}.launched").write_text(jar_path.read_text())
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
    downloaders: tuple[str, ...] = ("curl",)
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
    Case("both downloads fail without leaving partial files", 255, None, [PRIMARY, BACKUP]),
    Case("both URLs failing verification is fatal", 255, None, [PRIMARY, BACKUP],
         downloads={PRIMARY: BAD, BACKUP: BAD}),
    Case("wget alone downloads and falls back to backup", 0, JAR_PATH, [PRIMARY, BACKUP],
         downloaders=("wget",), downloads={PRIMARY: BAD, BACKUP: GOOD}, expected_cached=GOOD),
    Case("no curl or wget fails before any download", 255, None, downloaders=(),
         downloads={PRIMARY: GOOD}),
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
        (work / JAR_PATH).chmod(0o644)

    bin_dir = work / "bin"
    bin_dir.mkdir()
    for tool in SYSTEM_TOOLS:
        if not (tool == "rm" and case.rm_fails):
            (bin_dir / tool).symlink_to(shutil.which(tool, path=os.defpath))
    if case.rm_fails:
        write_stub(bin_dir / "rm", FAILING_STUB)
    for tool in case.hash_tools:
        write_stub(bin_dir / tool, HASH_STUB)
    for tool in case.downloaders:
        write_stub(bin_dir / tool, DOWNLOAD_STUB)
    write_stub(bin_dir / "java", JAVA_STUB)


def check(case: Case) -> None:
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp)
        make_checkout(work, case)
        # A download already in progress in the same checkout must stay untouched.
        part = work / f"{JAR_PATH}.part"
        part.write_text("in progress")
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
        java_jars = [
            line.split(" -jar ")[1].split()[0]
            for line in calls
            if line.startswith("java ") and " -jar " in line
        ]
        jar = work / JAR_PATH
        actual = {
            "exit": result.returncode,
            "jar": java_jars[0] if java_jars else None,
            "fetches": fetches,
            "cached": jar.read_text() if jar.exists() else None,
            # Other users of a shared checkout must be able to read and verify the launcher.
            "world-readable": bool(jar.stat().st_mode & 0o004) if jar.exists() else None,
            "partial files": {p.name: p.read_text() for p in jar.parent.glob(jar.name + ".*")},
        }
        expected = {
            "exit": case.expected_exit,
            "jar": case.expected_jar,
            "fetches": case.expected_fetches,
            "cached": case.expected_cached,
            "world-readable": True if case.expected_cached is not None else None,
            "partial files": {part.name: "in progress"},
        }
        assert actual == expected, (
            f"{case.name}\nexpected: {expected}\nactual:   {actual}\n"
            f"stdout:\n{result.stdout}\nstderr:\n{result.stderr}"
        )


def check_concurrent_downloads() -> None:
    """Verify concurrent launches download separately without overwriting before move."""
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp)
        make_checkout(work, Case("concurrent", 0, JAR_PATH))
        sync_dir = work / "sync"
        sync_dir.mkdir()
        bin_dir = work / "bin"
        write_stub(bin_dir / "curl", CONCURRENT_CURL_STUB)
        write_stub(bin_dir / "sha256sum", CONCURRENT_HASH_STUB)
        write_stub(bin_dir / "java", CONCURRENT_JAVA_STUB)

        base_env = {
            "PATH": str(bin_dir),
            "HOME": str(work),
            "JAVA_HOME": str(work),
            "SYNC_DIR": str(sync_dir),
            "PRIMARY_URL": PRIMARY,
            "GOOD_CONTENT": GOOD,
            "BAD_CONTENT": BAD,
        }
        bash = shutil.which("bash")
        procs = {
            role: subprocess.Popen(
                [bash, "build/sbt"],
                cwd=work,
                env={**base_env, "ROLE": role},
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            for role in ("good", "bad")
        }
        try:
            outputs = {role: proc.communicate(timeout=15) for role, proc in procs.items()}
        finally:
            for proc in procs.values():
                if proc.poll() is None:
                    proc.kill()
                    proc.wait()

        diag = "".join(
            f"{role} rc={procs[role].returncode}\n"
            f"stdout:\n{outputs[role][0]}\nstderr:\n{outputs[role][1]}\n"
            for role in procs
        )
        assert procs["good"].returncode == 0 and procs["bad"].returncode == 0, diag

        jar = work / JAR_PATH
        actual = {
            "distinct_inodes": (
                (sync_dir / "good.ino").read_text() != (sync_dir / "bad.ino").read_text()
            ),
            "good_launched": (sync_dir / "good.launched").read_text(),
            "bad_launched": (sync_dir / "bad.launched").read_text(),
            "cached": jar.read_text() if jar.exists() else None,
            "partial_files": [p.name for p in jar.parent.glob(f"{jar.name}.*")],
        }
        expected = {
            "distinct_inodes": True,
            "good_launched": GOOD,
            "bad_launched": GOOD,
            "cached": GOOD,
            "partial_files": [],
        }
        assert actual == expected, (
            f"concurrent downloads\nexpected: {expected}\nactual:   {actual}\n{diag}"
        )


def check_java_args_quoting() -> None:
    """Verify each JVM flag reaches java as one argument, not split or glob expanded."""
    scenarios = [
        (
            ("-Dprop.with.spaces=hello world", "-Dprop.with.glob=*", "-ivy", "dir with spaces",
             "-J-Djvm.arg=two words", "compile"),
            ["-Dprop.with.spaces=hello world", "-Dprop.with.glob=*",
             "-Dsbt.ivy.home=dir with spaces", "-Djvm.arg=two words"],
        ),
        (
            ("-no-share", "compile"),
            ["-Dsbt.global.base=project/.sbtboot", "-Dsbt.boot.directory=project/.boot",
             "-Dsbt.ivy.home=project/.ivy"],
        ),
        (
            ("-J", "compile"),
            [],
        ),
        (
            ("-J", "-J-Xmx512m", "-J", "compile"),
            ["-Xmx512m"],
        ),
    ]
    for args, flags in scenarios:
        with tempfile.TemporaryDirectory() as tmp:
            work = Path(tmp)
            make_checkout(work, Case("quoting", 0, JAR_PATH, cached=GOOD))
            # These match the glob flag, so an unquoted expansion would replace it with them.
            for name in ("-Dprop.with.glob=a", "-Dprop.with.glob=b"):
                (work / name).touch()
            log = work / "stub.log"
            log.touch()
            result = subprocess.run(
                [shutil.which("bash"), "build/sbt", *args],
                cwd=work,
                env={
                    "PATH": str(work / "bin"),
                    "HOME": str(work),
                    "JAVA_HOME": str(work),
                    "STUB_LOG": str(log),
                },
                capture_output=True, text=True, check=False,
            )

            argvs = [
                json.loads(line.removeprefix("argv "))
                for line in log.read_text().splitlines()
                if line.startswith("argv ")
            ]
            # Compare only the end of argv: the flags from SBT_OPTS before it hold temp paths.
            expected = [*flags, "-jar", JAR_PATH, "compile"]
            actual = argvs[0][-len(expected):] if argvs else None
            assert result.returncode == 0 and argvs and "" not in argvs[0] and actual == expected, (
                f"java args for {args}\nexpected: {expected}\nactual:   {actual}\n"
                f"full argv: {argvs[0] if argvs else None}\n"
                f"stdout:\n{result.stdout}\nstderr:\n{result.stderr}"
            )


def check_checkout_path_with_space() -> None:
    """Verify the options build/sbt adds itself stay whole when the checkout's path has a space."""
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp).resolve() / "my checkout"
        work.mkdir()
        make_checkout(work, Case("path with a space", 0, JAR_PATH, cached=GOOD))
        log = work / "stub.log"
        log.touch()
        result = subprocess.run(
            [shutil.which("bash"), str(work / "build" / "sbt"), "compile"],
            cwd=work,
            env={
                "PATH": str(work / "bin"),
                "HOME": str(work),
                "JAVA_HOME": str(work),
                "SBT_OPTS": "-Da=1 -Db=2",
                "STUB_LOG": str(log),
            },
            capture_output=True, text=True, check=False,
        )
        argvs = [
            json.loads(line.removeprefix("argv "))
            for line in log.read_text().splitlines()
            if line.startswith("argv ")
        ]
        # SBT_OPTS itself still holds several options, split at its spaces.
        expected = [
            "-Da=1", "-Db=2", "-Dsbt.override.build.repos=true",
            f"-Dsbt.repository.config={work}/build/sbt-config/repositories",
        ]
        assert result.returncode == 0 and argvs and argvs[-1][:4] == expected, (
            f"expected argv to start with: {expected}\nactual: {argvs}\n"
            f"stdout:\n{result.stdout}\nstderr:\n{result.stderr}"
        )


def main() -> None:
    for case in CASES:
        check(case)
        print(f"ok - {case.name}")
    check_concurrent_downloads()
    print("ok - concurrent downloads do not overwrite each other before move")
    check_java_args_quoting()
    print("ok - each java arg stays one argument")
    check_checkout_path_with_space()
    print("ok - a checkout whose path has a space keeps its options whole")


if __name__ == "__main__":
    main()
