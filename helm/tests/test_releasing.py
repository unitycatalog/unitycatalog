import os
import re
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest import mock

RELEASING = Path(__file__).resolve().parent.parent / "RELEASING.md"

# Stands in for `gh`. `gh run view ... -q <query>` applies the query to a run described by $GH_WORKFLOW, $GH_EVENT and
# $GH_CONCLUSION. `gh run download ... --dir <dir>` fails when $GH_DOWNLOAD_FAILS is set, and otherwise lays out two
# archives built from commit $GH_COMMIT in <dir>, corrupting those listed in $GH_CORRUPT. Every call is logged to
# $GH_LOG as its subcommand and run id.
GH_STUB = """#!/bin/sh
echo "$2 $3" >> "$GH_LOG"
if [ "$2" = view ]; then
  while [ $# -gt 0 ]; do [ "$1" = -q ] && query=$2; shift; done
  printf '{"workflowName":"%s","event":"%s","conclusion":"%s"}' "$GH_WORKFLOW" "$GH_EVENT" "$GH_CONCLUSION" | jq -r "$query"
  exit 0
fi
[ -z "$GH_DOWNLOAD_FAILS" ] || exit 1
while [ $# -gt 0 ]; do [ "$1" = --dir ] && dir=$2; shift; done
for image in unitycatalog unitycatalog-ui; do
  mkdir -p "$dir/$image-oci"
  (cd "$dir/$image-oci" && printf 'archive' > "$image.oci.tar" && shasum -a 256 "$image.oci.tar" > "$image.oci.tar.sha256")
  printf '%s\\n' "$GH_COMMIT" > "$dir/$image-oci/$image.commit"
done
for image in $GH_CORRUPT; do printf 'tampered' > "$dir/$image-oci/$image.oci.tar"; done
"""

SKOPEO_STUB = """#!/bin/sh
echo "$@" >> "$SKOPEO_LOG"
"""


class ReleaseImagesTest(unittest.TestCase):
    def publish(
        self,
        workflow="Release images",
        event="workflow_dispatch",
        conclusion="success",
        commit=None,
        corrupt="",
        download_fails=False,
        stale=False,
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
            subprocess.run(git + ["tag", "vX.Y.Z"], check=True)
            tag_commit = subprocess.run(git + ["rev-parse", "HEAD"], check=True, capture_output=True, text=True).stdout.strip()
            if stale:
                # valid, self-consistent archives left behind by an earlier release
                for image in ("unitycatalog", "unitycatalog-ui"):
                    old = Path(work, "release-images", f"{image}-oci")
                    old.mkdir(parents=True)
                    (old / f"{image}.oci.tar").write_text("old release")
                    (old / f"{image}.commit").write_text(tag_commit + "\n")
                    digest = subprocess.run(
                        ["shasum", "-a", "256", f"{image}.oci.tar"], cwd=old, check=True, capture_output=True, text=True
                    ).stdout
                    (old / f"{image}.oci.tar.sha256").write_text(digest)
            log = Path(tmp, "skopeo.log")
            log.touch()
            gh_log = Path(tmp, "gh.log")
            gh_log.touch()
            env = dict(
                os.environ,
                PATH=f"{bin_dir}:{os.environ['PATH']}",
                SKOPEO_LOG=str(log),
                GH_LOG=str(gh_log),
                GH_WORKFLOW=workflow,
                GH_EVENT=event,
                GH_CONCLUSION=conclusion,
                GH_COMMIT=commit or tag_commit,
                GH_CORRUPT=corrupt,
                GH_DOWNLOAD_FAILS="1" if download_fails else "",
            )
            result = subprocess.run(["bash", "-c", block], cwd=work, env=env, capture_output=True, text=True)
            self.gh_calls = gh_log.read_text().splitlines()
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
        result, _ = self.publish()
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertEqual(["view 123", "download 123"], self.gh_calls)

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

    def test_failed_download_does_not_publish_stale_archives(self):
        result, published = self.publish(download_fails=True, stale=True)
        self.assertNotEqual(0, result.returncode)
        self.assertEqual("", published)

    def test_failed_run_is_not_published(self):
        result, published = self.publish(conclusion="failure")
        self.assertNotEqual(0, result.returncode)
        self.assertEqual("", published)

    def test_run_of_another_workflow_is_not_published(self):
        result, published = self.publish(workflow="Other workflow")
        self.assertNotEqual(0, result.returncode)
        self.assertEqual("", published)

    def test_run_started_by_a_pull_request_is_not_published(self):
        result, published = self.publish(event="pull_request")
        self.assertNotEqual(0, result.returncode)
        self.assertEqual("", published)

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

    def test_packaged_chart_excludes_maintainer_tests(self):
        chart = Path(__file__).resolve().parent.parent
        with tempfile.TemporaryDirectory() as tmp:
            subprocess.run(["helm", "package", str(chart), "--destination", tmp], check=True, capture_output=True)
            archive = next(Path(tmp).glob("*.tgz"))
            names = subprocess.run(["tar", "tzf", str(archive)], check=True, capture_output=True, text=True).stdout
        self.assertIn("unitycatalog-chart/templates/tests/test-connection.yaml", names)
        self.assertNotIn("unitycatalog-chart/tests/test_releasing.py", names)

    def test_release_runbook_runs_after_pinned_helm_setup(self):
        root = Path(__file__).resolve().parent.parent.parent
        workflow = (root / ".github/workflows/helm-chart-tests.yml").read_text()
        self.assertLess(workflow.index("name: Set up Helm"), workflow.index("name: Test the release runbook"))


if __name__ == "__main__":
    unittest.main()
