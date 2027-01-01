import os
import re
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest import mock

RELEASING = Path(__file__).resolve().parent.parent / "RELEASING.md"
PACKAGE_CHART = Path(__file__).resolve().parent.parent / "package-chart.sh"

# Stands in for `gh`. `gh run view ... -q <query>` applies the query to a run described by $GH_WORKFLOW, $GH_EVENT and
# $GH_CONCLUSION. `gh run download ... --dir <dir>` lays out two archives in <dir>, built from commit $GH_COMMIT (the
# UI archive from $GH_UI_COMMIT when that is set) and corrupting those listed in $GH_CORRUPT, then exits 1 when
# $GH_DOWNLOAD_FAILS is set. Every call is logged to $GH_LOG as its subcommand and run id.
GH_STUB = """#!/bin/sh
echo "$2 $3" >> "$GH_LOG"
if [ "$2" = view ]; then
  while [ $# -gt 0 ]; do [ "$1" = -q ] && query=$2; shift; done
  printf '{"workflowName":"%s","event":"%s","conclusion":"%s"}' "$GH_WORKFLOW" "$GH_EVENT" "$GH_CONCLUSION" | jq -r "$query"
  exit 0
fi
while [ $# -gt 0 ]; do [ "$1" = --dir ] && dir=$2; shift; done
for image in unitycatalog unitycatalog-ui; do
  mkdir -p "$dir/$image-oci"
  (cd "$dir/$image-oci" && printf 'archive' > "$image.oci.tar" && shasum -a 256 "$image.oci.tar" > "$image.oci.tar.sha256")
  commit=$GH_COMMIT
  if [ "$image" = unitycatalog-ui ] && [ -n "$GH_UI_COMMIT" ]; then commit=$GH_UI_COMMIT; fi
  printf '%s\\n' "$commit" > "$dir/$image-oci/$image.commit"
done
for image in $GH_CORRUPT; do printf 'tampered' > "$dir/$image-oci/$image.oci.tar"; done
[ -z "$GH_DOWNLOAD_FAILS" ] || exit 1
"""

SKOPEO_STUB = """#!/bin/sh
echo "$@" >> "$SKOPEO_LOG"
"""

HELM_STUB = """#!/bin/sh
echo "$@" >> "$HELM_LOG"
if [ "$1" = package ] && [ -n "$HELM_PACKAGE_FAILS" ]; then exit 1; fi
"""


class ReleaseImagesTest(unittest.TestCase):
    def publish(
        self,
        workflow="Release images",
        event="workflow_dispatch",
        conclusion="success",
        commit=None,
        ui_commit="",
        corrupt="",
        download_fails=False,
        same_name_branch=False,
    ):
        """Runs the publish block of RELEASING.md and returns the process result and the skopeo calls."""
        text = RELEASING.read_text()
        block = next(b for b in re.findall(r"```sh\n(.*?)```", text, re.S) if "skopeo copy" in b)
        block = block.replace("<run-id>", "123")
        with tempfile.TemporaryDirectory() as tmp:
            bin_dir = Path(tmp, "bin")
            bin_dir.mkdir()
            for name, body in (("gh", GH_STUB), ("skopeo", SKOPEO_STUB)):
                (bin_dir / name).write_text(body)
                (bin_dir / name).chmod(0o755)
            work = Path(tmp, "work")
            work.mkdir()
            git = [
                "git",
                "-c", "commit.gpgsign=false",
                "-c", "tag.gpgsign=false",
                "-c", "core.hooksPath=/dev/null",
                "-c", "user.name=t",
                "-c", "user.email=t@t",
                "-C", str(work),
            ]
            subprocess.run(git + ["init", "-q"], check=True)
            subprocess.run(git + ["commit", "-q", "--allow-empty", "-m", "release"], check=True)
            subprocess.run(git + ["tag", "-a", "vX.Y.Z", "-m", "release"], check=True)
            tag_commit = subprocess.run(git + ["rev-parse", "HEAD"], check=True, capture_output=True, text=True).stdout.strip()
            if same_name_branch:
                subprocess.run(git + ["commit", "-q", "--allow-empty", "-m", "later"], check=True)
                subprocess.run(git + ["branch", "vX.Y.Z"], check=True)
            log = Path(tmp, "skopeo.log")
            log.touch()
            gh_log = Path(tmp, "gh.log")
            gh_log.touch()
            downloads = Path(tmp, "downloads")
            downloads.mkdir()
            env = dict(
                os.environ,
                PATH=f"{bin_dir}:{os.environ['PATH']}",
                SKOPEO_LOG=str(log),
                GH_LOG=str(gh_log),
                GH_WORKFLOW=workflow,
                GH_EVENT=event,
                GH_CONCLUSION=conclusion,
                GH_COMMIT=commit or tag_commit,
                GH_UI_COMMIT=ui_commit,
                TMPDIR=str(downloads),
                GH_CORRUPT=corrupt,
                GH_DOWNLOAD_FAILS="1" if download_fails else "",
            )
            result = subprocess.run(["bash", "-c", block], cwd=work, env=env, capture_output=True, text=True)
            self.gh_calls = gh_log.read_text().splitlines()
            self.leftover_downloads = list(downloads.iterdir())
            return result, log.read_text()

    def test_passing_run_of_the_tag_is_published(self):
        result, published = self.publish()
        self.assertEqual(0, result.returncode, result.stderr)
        calls = published.splitlines()
        self.assertEqual(2, len(calls), published)
        for call, image in zip(calls, ("unitycatalog", "unitycatalog-ui")):
            self.assertRegex(call, rf"^copy --all --preserve-digests oci-archive:\S*/{image}-oci/{image}\.oci\.tar ")
            self.assertTrue(call.endswith(f"docker://docker.io/unitycatalog/{image}:vX.Y.Z"), call)

    def test_run_checked_is_the_run_downloaded(self):
        text = RELEASING.read_text()
        block = next(b for b in re.findall(r"```sh\n(.*?)```", text, re.S) if "skopeo copy" in b)
        self.assertEqual(1, block.count("<run-id>"))
        self.assertEqual(1, block.count("vX.Y.Z"))
        result, _ = self.publish()
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertEqual(["view 123", "download 123"], self.gh_calls)
        self.assertEqual([], self.leftover_downloads)

    def test_local_branch_named_like_the_tag_does_not_shadow_it(self):
        result, published = self.publish(same_name_branch=True)
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertEqual(2, len(published.splitlines()), published)

    def test_checksum_failure_prevents_publishing_archive(self):
        result, published = self.publish(corrupt="unitycatalog")
        self.assertNotEqual(0, result.returncode)
        self.assertIn("FAILED", result.stdout + result.stderr)
        self.assertEqual("", published)

    def test_corrupt_second_archive_publishes_neither_image(self):
        result, published = self.publish(corrupt="unitycatalog-ui")
        self.assertNotEqual(0, result.returncode)
        self.assertIn("FAILED", result.stdout + result.stderr)
        self.assertEqual("", published)

    def test_failed_download_does_not_publish_archives(self):
        result, published = self.publish(download_fails=True)
        self.assertNotEqual(0, result.returncode)
        self.assertEqual("", published)

    def test_failed_run_is_not_published(self):
        result, published = self.publish(conclusion="failure")
        self.assertNotEqual(0, result.returncode)
        self.assertEqual("", published)
        self.assertEqual(["view 123"], self.gh_calls)

    def test_run_of_another_workflow_is_not_published(self):
        result, published = self.publish(workflow="Other workflow")
        self.assertNotEqual(0, result.returncode)
        self.assertEqual("", published)
        self.assertEqual(["view 123"], self.gh_calls)

    def test_run_started_by_a_pull_request_is_not_published(self):
        result, published = self.publish(event="pull_request")
        self.assertNotEqual(0, result.returncode)
        self.assertEqual("", published)
        self.assertEqual(["view 123"], self.gh_calls)

    def test_publish_when_git_signs_commits_by_default(self):
        with tempfile.TemporaryDirectory() as tmp:
            config = Path(tmp, "gitconfig")
            config.write_text("[commit]\n\tgpgsign = true\n[tag]\n\tgpgsign = true\n[gpg]\n\tprogram = false\n")
            with mock.patch.dict(os.environ, {"GIT_CONFIG_GLOBAL": str(config)}):
                result, published = self.publish()
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertEqual(2, len(published.splitlines()), published)

    def test_run_of_another_commit_is_not_published(self):
        result, published = self.publish(commit="0" * 40)
        self.assertNotEqual(0, result.returncode)
        self.assertEqual("", published)

    def test_wrong_commit_on_the_second_archive_publishes_neither_image(self):
        result, published = self.publish(ui_commit="0" * 40)
        self.assertNotEqual(0, result.returncode)
        self.assertEqual("", published)

    def test_resume_sentence_points_at_the_block_that_takes_a_run_id(self):
        text = RELEASING.read_text()
        match = re.search(r"To resume after a partial\s+publish,(.*?)```sh\n(.*?)```", text, re.S)
        if "block below" in match.group(1):
            self.assertIn("<run-id>", match.group(2))

    def test_packaged_chart_excludes_maintainer_tests(self):
        chart = Path(__file__).resolve().parent.parent
        with tempfile.TemporaryDirectory() as tmp:
            subprocess.run(["helm", "package", str(chart), "--destination", tmp], check=True, capture_output=True)
            archive = next(Path(tmp).glob("*.tgz"))
            names = subprocess.run(["tar", "tzf", str(archive)], check=True, capture_output=True, text=True).stdout
        self.assertIn("unitycatalog-chart/templates/tests/test-connection.yaml", names)
        self.assertNotIn("unitycatalog-chart/tests/test_releasing.py", names)

    def publish_chart(
        self,
        version="1.2.3",
        init_git=True,
        create_tag=True,
        extra_commit=False,
        same_name_branch=False,
        package_fails=False,
    ):
        """Runs the chart publish block of RELEASING.md and returns the process result and the helm calls."""
        text = RELEASING.read_text()
        block = next(b for b in re.findall(r"```sh\n(.*?)```", text, re.S) if "helm push" in b)
        block = block.replace("X.Y.Z", version)
        with tempfile.TemporaryDirectory() as tmp:
            bin_dir = Path(tmp, "bin")
            bin_dir.mkdir()
            helm_stub = bin_dir / "helm"
            helm_stub.write_text(HELM_STUB)
            helm_stub.chmod(0o755)
            work = Path(tmp, "work")
            (work / "helm").mkdir(parents=True)
            shutil.copy2(PACKAGE_CHART, work / "helm" / "package-chart.sh")
            if init_git:
                git = [
                    "git",
                    "-c", "commit.gpgsign=false",
                    "-c", "tag.gpgsign=false",
                    "-c", "core.hooksPath=/dev/null",
                    "-c", "user.name=t",
                    "-c", "user.email=t@t",
                    "-C", str(work),
                ]
                subprocess.run(git + ["init", "-q"], check=True)
                subprocess.run(git + ["commit", "-q", "--allow-empty", "-m", "release"], check=True)
                if create_tag:
                    subprocess.run(git + ["tag", "-a", f"v{version}", "-m", "release"], check=True)
                if extra_commit:
                    subprocess.run(git + ["commit", "-q", "--allow-empty", "-m", "later"], check=True)
                if same_name_branch:
                    subprocess.run(git + ["branch", f"v{version}"], check=True)
            log = Path(tmp, "helm.log")
            log.touch()
            env = dict(
                os.environ,
                PATH=f"{bin_dir}:{os.environ['PATH']}",
                HELM_LOG=str(log),
                HELM_PACKAGE_FAILS="1" if package_fails else "",
                GIT_CEILING_DIRECTORIES=str(Path(tmp).resolve()),
            )
            result = subprocess.run(["bash", "-c", block], cwd=work, env=env, capture_output=True, text=True)
            return result, log.read_text().splitlines()

    def test_chart_publish_from_the_tag_is_pushed(self):
        text = RELEASING.read_text()
        block = next(b for b in re.findall(r"```sh\n(.*?)```", text, re.S) if "helm push" in b)
        self.assertEqual(1, block.count("X.Y.Z"))
        result, calls = self.publish_chart()
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertEqual(
            [
                "package helm --version 1.2.3 --app-version v1.2.3 --destination .",
                "registry login registry-1.docker.io",
                "push unitycatalog-chart-1.2.3.tgz oci://registry-1.docker.io/unitycatalog",
            ],
            calls,
        )

    def test_chart_publish_from_another_commit_is_not_pushed(self):
        result, calls = self.publish_chart(extra_commit=True)
        self.assertNotEqual(0, result.returncode)
        self.assertEqual([], calls)

    def test_chart_publish_branch_without_tag_is_not_pushed(self):
        result, calls = self.publish_chart(create_tag=False, same_name_branch=True)
        self.assertNotEqual(0, result.returncode)
        self.assertEqual([], calls)

    def test_chart_publish_outside_git_repo_is_not_pushed(self):
        result, calls = self.publish_chart(init_git=False)
        self.assertNotEqual(0, result.returncode)
        self.assertEqual([], calls)

    def test_chart_publish_stops_when_packaging_fails(self):
        result, calls = self.publish_chart(package_fails=True)
        self.assertNotEqual(0, result.returncode)
        self.assertEqual(["package helm --version 1.2.3 --app-version v1.2.3 --destination ."], calls)

    def test_release_runbook_runs_after_pinned_helm_setup(self):
        root = Path(__file__).resolve().parent.parent.parent
        workflow = (root / ".github/workflows/helm-chart-tests.yml").read_text()
        self.assertLess(workflow.index("name: Set up Helm"), workflow.index("name: Test the release runbook"))


if __name__ == "__main__":
    unittest.main()
