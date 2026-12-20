from pathlib import Path
import os
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
CHECK_IMAGES = ROOT / "scripts" / "check-images.py"
PIN_IMAGES = ROOT / "scripts" / "pin-images.py"
VALUES = ROOT / "charts" / "clickhouse" / "values.yaml"

VALUES_TEMPLATE = """image:
  repository: clickhouse/clickhouse-server
  tag: "{tag}"
  digest: "{digest}"
"""


class CheckImagesTest(unittest.TestCase):
    def run_check(self, path: Path, require_digest: str = "0"):
        env = dict(os.environ, REQUIRE_DIGEST=require_digest)
        return subprocess.run(
            [sys.executable, str(CHECK_IMAGES), str(path)],
            capture_output=True,
            text=True,
            env=env,
        )

    def write_values(self, tag: str, digest: str) -> Path:
        tmp = tempfile.NamedTemporaryFile("w", suffix=".yaml", delete=False)
        tmp.write(VALUES_TEMPLATE.format(tag=tag, digest=digest))
        tmp.close()
        self.addCleanup(os.unlink, tmp.name)
        return Path(tmp.name)

    def test_latest_tag_is_rejected(self):
        result = self.run_check(self.write_values("latest", "sha256:abc"))
        self.assertEqual(result.returncode, 1)
        self.assertIn("ERROR", result.stdout)

    def test_missing_tag_is_rejected(self):
        result = self.run_check(self.write_values("", "sha256:abc"))
        self.assertEqual(result.returncode, 1)

    def test_missing_digest_warns_by_default(self):
        result = self.run_check(self.write_values("26.3", ""))
        self.assertEqual(result.returncode, 0)
        self.assertIn("WARN", result.stdout)

    def test_missing_digest_fails_in_strict_mode(self):
        result = self.run_check(self.write_values("26.3", ""), require_digest="1")
        self.assertEqual(result.returncode, 1)
        self.assertIn("ERROR", result.stdout)

    def test_pinned_image_passes_strict_mode(self):
        result = self.run_check(self.write_values("26.3", "sha256:abc"), require_digest="1")
        self.assertEqual(result.returncode, 0)

    def test_repository_values_file_passes(self):
        result = self.run_check(VALUES)
        self.assertEqual(result.returncode, 0)


class PinImagesTest(unittest.TestCase):
    def test_requires_values_path(self):
        result = subprocess.run(
            [sys.executable, str(PIN_IMAGES)], capture_output=True, text=True
        )
        self.assertEqual(result.returncode, 2)

    def test_missing_file_fails(self):
        result = subprocess.run(
            [sys.executable, str(PIN_IMAGES), "does-not-exist.yaml"],
            capture_output=True,
            text=True,
        )
        self.assertEqual(result.returncode, 2)


if __name__ == "__main__":
    unittest.main()
