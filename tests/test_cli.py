"""Verify scan-upload-directory-shards through its installed CLI."""
import json
import subprocess
import tempfile
import unittest
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor


def command(*args, expected=0, input=None, cwd=None):
    """Run the installed command and require the expected exit status."""
    result = subprocess.run(["scan-upload-directory-shards", *args], input=input, text=True, cwd=cwd,
                            capture_output=True, timeout=12)
    if result.returncode != expected:
        raise AssertionError(f"status {result.returncode}: {result.stderr}")
    return result


class CommandTests(unittest.TestCase):
    """Exercise the external command and its resulting state."""


    def test_two_uploaders_and_rollover(self):
        """Associate all six inputs with unique retained paths and limited shard sizes."""
        with tempfile.TemporaryDirectory() as work:
            folder = Path(work)
            root = folder / "archive"
            scans = [folder / f"scan-{i}.scan" for i in range(6)]
            for scan in scans:
                scan.write_text(scan.name)
            with ThreadPoolExecutor(max_workers=2) as pool:
                pending = [pool.submit(command, root, scan, "2026-03-01T10:59:00Z", "--capacity", "2")
                           for scan in scans[:5]]
                paths = [root / json.loads(result.result().stdout)["path"] for result in pending]
            self.assertEqual(set(paths), set((root / "20260301T10").glob("*/*.scan")))
            self.assertEqual(sorted(len(list(p.glob("*.scan"))) for p in set(p.parent for p in paths)), [1, 2, 2])
            self.assertEqual([path.read_text() for path in paths], [scan.name for scan in scans[:5]])
            command(root, scans[0], "2026-03-01T10:59:00Z", "--capacity", "2", expected=2)
            result = command(root, scans[5], "2026-03-01T11:00:00Z", "--capacity", "2")
            self.assertEqual(json.loads(result.stdout)["path"], "20260301T11/0/scan-5.scan")
        print("Five concurrent-hour scans were placed in shards of 2, 2, and 1.")


if __name__ == "__main__":
    unittest.main()
