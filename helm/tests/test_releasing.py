import os
import re
import subprocess
import tempfile
import unittest
from pathlib import Path

RELEASING = Path(__file__).resolve().parent.parent / "RELEASING.md"

GH_STUB = """#!/bin/sh
# stands in for `gh run download ... --dir <dir>`: lays out one good and one corrupt archive
dir=release-images
mkdir -p "$dir/unitycatalog-oci" "$dir/unitycatalog-ui-oci"
for image in unitycatalog unitycatalog-ui; do
  (cd "$dir/$image-oci" && printf 'archive' > "$image.oci.tar" && shasum -a 256 "$image.oci.tar" > "$image.oci.tar.sha256")
done
printf 'tampered' > "$dir/unitycatalog-oci/unitycatalog.oci.tar"
"""

SKOPEO_STUB = """#!/bin/sh
echo "$@" >> "$SKOPEO_LOG"
"""


class ReleaseImagesTest(unittest.TestCase):
    def test_checksum_failure_prevents_publishing_archive(self):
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
            log = Path(tmp, "skopeo.log")
            log.touch()
            env = dict(os.environ, PATH=f"{bin_dir}:{os.environ['PATH']}", SKOPEO_LOG=str(log))
            result = subprocess.run(["bash", "-c", block], cwd=work, env=env, capture_output=True, text=True)
            self.assertTrue(Path(work, "release-images/unitycatalog-oci/unitycatalog.oci.tar").exists(), result.stderr)
            self.assertNotEqual(0, result.returncode)
            self.assertIn("FAILED", result.stdout + result.stderr)
            published = log.read_text()
            self.assertNotIn("unitycatalog-oci/unitycatalog.oci.tar", published)


if __name__ == "__main__":
    unittest.main()
