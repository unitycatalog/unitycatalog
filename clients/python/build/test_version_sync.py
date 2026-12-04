import os
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path


class SyncFixture(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.build = self.root / "clients/python/build"
        self.build.mkdir(parents=True)
        source = Path(__file__).parent
        for name in ("update-python-versions.sh", "update-ai-versions.py"):
            shutil.copy(source / name, self.build / name)
        (self.build / "pyproject.toml").write_text('[project]\nversion = "0.4.0"\n')
        self.packages = [self.root / "ai/core", self.root / "ai/integrations/openai"]
        for package in self.packages:
            package.mkdir(parents=True)
            name = "unitycatalog-ai" if package.name == "core" else "unitycatalog-openai"
            dependency = (
                '"unitycatalog-client>=0.4.0, <0.5.0"'
                if package.name == "core"
                else '"unitycatalog-ai>=0.4.1,<0.5.0", "unitycatalog-ai[dev]>=0.4.1,<0.5.0"'
            )
            (package / "pyproject.toml").write_text(
                f'[project]\nname = "{name}"\nversion = "0.4.1"\ndependencies = [{dependency}]\n'
            )
            version_file = package / "src/unitycatalog/ai" / package.name / "version.py"
            version_file.parent.mkdir(parents=True)
            version_file.write_text('VERSION = "0.4.1"\n')
            lock = '[[package]]\nname = "unitycatalog-ai"\nversion = "0.4.1"\n'
            if package.name != "core":
                lock += f'[[package]]\nname = "{name}"\nversion = "0.4.1"\n'
            lock += '[[package]]\nname = "unitycatalog-client"\nversion = "0.4.0"\n'
            lock += '[[package]]\nname = "other"\nversion = "1.2.3"\n'
            (package / "uv.lock").write_text(lock)

    def all_files(self):
        files = [self.build / "pyproject.toml"]
        for package in self.packages:
            files.extend([package / "pyproject.toml", package / "uv.lock"])
            files.append(package / "src/unitycatalog/ai" / package.name / "version.py")
        return files

    def run_sync(self, sbt_version, *args):
        (self.root / "version.sbt").write_text(f'ThisBuild / version := "{sbt_version}"\n')
        return subprocess.run(
            ["bash", str(self.build / "update-python-versions.sh"), *args],
            cwd=self.root,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            universal_newlines=True,
        )



class VersionSyncTest(SyncFixture):
    def test_release_versions(self):
        for sbt_version, version, upper in [
            ("0.8.0-SNAPSHOT", "0.8.0.dev0", "0.9.0"),
            ("0.8.0.dev7", "0.8.0.dev7", "0.9.0"),
            ("0.8.0", "0.8.0", "0.9.0"),
            ("0.8.0-rc1-SNAPSHOT", "0.8.0-rc1.dev0", "0.9.0"),
            ("0.8.0-rc1", "0.8.0-rc1", "0.9.0"),
            ("0.8.0rc1", "0.8.0rc1", "0.9.0"),
            ("0.8.0rc1.dev7", "0.8.0rc1.dev7", "0.9.0"),
            ("1.9.2-SNAPSHOT", "1.9.2.dev0", "1.10.0"),
        ]:
            with self.subTest(sbt_version=sbt_version):
                result = self.run_sync(sbt_version, "--include-ai")
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertIn(f'version = "{version}"', (self.build / "pyproject.toml").read_text())
                for package in self.packages:
                    self.assertIn(
                        f'version = "{version}"', (package / "pyproject.toml").read_text()
                    )
                    version_file = package / "src/unitycatalog/ai" / package.name / "version.py"
                    self.assertEqual(version_file.read_text(), f'VERSION = "{version}"\n')
                    lock = (package / "uv.lock").read_text()
                    self.assertEqual(
                        lock.count(f'version = "{version}"'), 2 if package.name == "core" else 3
                    )
                    self.assertIn('name = "other"\nversion = "1.2.3"', lock)
                self.assertIn(
                    f"unitycatalog-client>={version},<{upper}",
                    (self.packages[0] / "pyproject.toml").read_text(),
                )
                integration = (self.packages[1] / "pyproject.toml").read_text()
                self.assertIn(f"unitycatalog-ai>={version},<{upper}", integration)
                self.assertIn(f"unitycatalog-ai[dev]>={version},<{upper}", integration)
                before = [(p / "uv.lock").read_text() for p in self.packages]
                self.assertEqual(self.run_sync(sbt_version, "--include-ai").returncode, 0)
                self.assertEqual(before, [(p / "uv.lock").read_text() for p in self.packages])

    def test_ai_packages_are_only_synchronized_with_the_flag(self):
        ai_files = self.all_files()[1:]
        before = {path: path.read_bytes() for path in ai_files}
        result = self.run_sync("0.8.0")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(before, {path: path.read_bytes() for path in ai_files})
        self.assertIn('version = "0.8.0"', (self.build / "pyproject.toml").read_text())
        self.assertEqual(self.run_sync("0.8.0", "--include-ai").returncode, 0)
        self.assertNotEqual(before, {path: path.read_bytes() for path in ai_files})

    def test_print_version_writes_nothing(self):
        files = self.all_files()
        before = {path: path.read_bytes() for path in files}
        for sbt_version, version in [("0.9.0-SNAPSHOT", "0.9.0.dev0"), ("0.9.0-rc1", "0.9.0-rc1")]:
            with self.subTest(sbt_version=sbt_version):
                result = self.run_sync(sbt_version, "--print-version")
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(result.stdout, f"{version}\n")
                self.assertEqual(before, {path: path.read_bytes() for path in files})

    def test_unknown_option_fails(self):
        self.assertNotEqual(self.run_sync("0.8.0", "--unknown").returncode, 0)

    def test_sync_keeps_a_root_level_tmp_file(self):
        (self.root / "tmp").write_text("keep")
        self.assertEqual(self.run_sync("0.8.0", "--include-ai").returncode, 0)
        self.assertEqual((self.root / "tmp").read_text(), "keep")
        self.assertEqual([p.name for p in self.build.iterdir() if "pyproject.toml." in p.name], [])

    def test_invalid_version_fails_without_writing(self):
        files = self.all_files()
        before = {path: path.read_bytes() for path in files}
        for version in ("invalid", "0.8.0-rc", "0.8.0+unexpected"):
            with self.subTest(version=version):
                result = self.run_sync(version, "--include-ai")
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(f"Unsupported Python version: {version}", result.stderr)
                self.assertEqual(before, {path: path.read_bytes() for path in files})

    def test_missing_lock_entry_fails(self):
        (self.packages[1] / "uv.lock").write_text('[[package]]\nname = "other"\nversion = "1.0"\n')
        result = self.run_sync("0.8.0", "--include-ai")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Expected one match", result.stderr)

    def test_release_build_accepts_release_candidate_snapshot(self):
        release_script = self.root / "ai/build/build-release.sh"
        release_script.parent.mkdir(parents=True)
        shutil.copy(
            Path(__file__).resolve().parents[3] / "ai/build/build-release.sh", release_script
        )
        fake_bin = self.root / "bin"
        fake_bin.mkdir()
        fake_python = fake_bin / "python"
        fake_python.write_text("#!/bin/sh\nmkdir -p dist\ntouch dist/package.whl\n")
        fake_python.chmod(0o755)
        (self.root / "version.sbt").write_text('ThisBuild / version := "0.9.0-rc1-SNAPSHOT"\n')
        result = subprocess.run(
            ["bash", str(release_script), "0.9.0-rc1.dev0", "core"],
            cwd=self.root,
            env={**os.environ, "PATH": f"{fake_bin}{os.pathsep}{os.environ['PATH']}"},
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            universal_newlines=True,
        )
        self.assertEqual(result.returncode, 0, result.stderr + result.stdout)
        self.assertIn("Successfully built and validated package", result.stdout)
        self.assertIn(
            "unitycatalog-client>=0.9.0-rc1.dev0,<0.10.0",
            (self.packages[0] / "pyproject.toml").read_text(),
        )
        for version in ("0.9.0-rc", "0.9.0+unexpected"):
            with self.subTest(version=version):
                invalid = subprocess.run(
                    ["bash", str(release_script), version, "core"],
                    cwd=self.root,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    universal_newlines=True,
                )
                self.assertNotEqual(invalid.returncode, 0)
                self.assertIn("Invalid release version format", invalid.stdout)

    def test_missing_client_dependency_fails(self):
        project = self.packages[0] / "pyproject.toml"
        project.write_text(project.read_text().replace("unitycatalog-client", "other"))
        result = self.run_sync("0.8.0")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("No unitycatalog-client dependency", result.stderr)

    def test_missing_client_lock_entry_fails(self):
        lock = self.packages[0] / "uv.lock"
        lock.write_text(lock.read_text().replace('name = "unitycatalog-client"', 'name = "absent"'))
        result = self.run_sync("0.8.0")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Expected one match", result.stderr)


class BuildReleaseTest(SyncFixture):
    def setUp(self):
        super().setUp()
        self.release_script = self.root / "ai/build/build-release.sh"
        self.release_script.parent.mkdir(parents=True)
        repo = Path(__file__).resolve().parents[3]
        shutil.copy(repo / "ai/build/build-release.sh", self.release_script)
        # Stands in for `python -m build` and `python -m twine`, which are not under test.
        fake_bin = self.root / "bin"
        fake_bin.mkdir()
        fake_python = fake_bin / "python"
        fake_python.write_text("#!/bin/sh\nmkdir -p dist\ntouch dist/package.whl\n")
        fake_python.chmod(0o755)
        self.env = {**os.environ, "PATH": f"{fake_bin}{os.pathsep}{os.environ['PATH']}"}

    def run_release(self, sbt_version, release_version, package="core"):
        (self.root / "version.sbt").write_text(f'ThisBuild / version := "{sbt_version}"\n')
        return subprocess.run(
            ["bash", str(self.release_script), release_version, package],
            cwd=self.root,
            env=self.env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            universal_newlines=True,
        )

    def test_matching_release_versions_build(self):
        for sbt_version, version in [
            ("0.9.0-SNAPSHOT", "0.9.0.dev0"),
            ("0.9.0.dev3", "0.9.0.dev3"),
            ("0.9.0", "0.9.0"),
            ("0.9.0-rc1", "0.9.0-rc1"),
            ("0.9.0rc1", "0.9.0rc1"),
            ("0.9.0-rc1-SNAPSHOT", "0.9.0-rc1.dev0"),
        ]:
            with self.subTest(sbt_version=sbt_version):
                result = self.run_release(sbt_version, version, "openai")
                self.assertEqual(result.returncode, 0, result.stderr + result.stdout)
                self.assertIn("Successfully built and validated package", result.stdout)
                for package in self.packages:
                    project = (package / "pyproject.toml").read_text()
                    self.assertIn(f'version = "{version}"', project)

    def test_mismatch_and_unsupported_versions_fail_before_changing_files(self):
        files = self.all_files()
        before = {path: path.read_bytes() for path in files}
        for sbt_version, version, message in [
            ("0.9.0-SNAPSHOT", "0.9.0", "does not match version.sbt, which gives 0.9.0.dev0"),
            ("0.9.0", "0.9.1", "0.9.1 does not match version.sbt, which gives 0.9.0"),
            ("0.9.0-rc1", "0.9.0", "which gives 0.9.0-rc1"),
            ("0.9.0-beta1", "0.9.0-beta1", "Invalid release version format: 0.9.0-beta1"),
            ("0.9.0", "0.9.0beta", "Invalid release version format: 0.9.0beta"),
            ("0.9.0", "0.9.0-rc", "Invalid release version format: 0.9.0-rc"),
            ("0.9.0", "0.9.0+unexpected", "Invalid release version format"),
        ]:
            with self.subTest(sbt_version=sbt_version, version=version):
                result = self.run_release(sbt_version, version)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(message, result.stderr)
                self.assertEqual(before, {path: path.read_bytes() for path in files})
                self.assertFalse((self.packages[0] / "dist").exists())


if __name__ == "__main__":
    unittest.main()
