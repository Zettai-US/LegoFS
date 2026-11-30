import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


SCRIPT = Path(__file__).resolve().parents[1] / "posix_directory_smoke.py"


class PosixDirectorySmokeTests(unittest.TestCase):
    def test_directory_helpers_and_cleanup(self):
        with tempfile.TemporaryDirectory() as temporary:
            result = subprocess.run(
                [sys.executable, str(SCRIPT), temporary],
                text=True,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                check=False,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            record = json.loads(result.stdout)
            self.assertEqual(
                record["schema_version"], "legofs.posix.directory-smoke.v1"
            )
            self.assertEqual(record["entry"], "payload.bin")
            self.assertEqual(record["size"], 0)
            self.assertTrue(record["cleaned"])
            self.assertEqual(list(Path(temporary).iterdir()), [])


if __name__ == "__main__":
    unittest.main()
