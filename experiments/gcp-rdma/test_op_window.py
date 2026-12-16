import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time
import unittest

HERE = Path(__file__).resolve().parent
SCRIPT = HERE / "op-window.sh"


@unittest.skipUnless(shutil.which("jq"), "jq is required by op-window.sh")
class OpWindowTests(unittest.TestCase):
    def _go(self, root, output):
        repo = root / "repo"
        repo.mkdir()
        go = root / "window-go.json"
        go.write_text(json.dumps({"repo": str(repo),
                                  "arguments": {"output": str(output)}}))
        return go

    def test_launch_sets_controller_first_stop_and_export_timeout(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            out = root / "out"
            go = self._go(root, out)
            bindir = root / "bin"
            bindir.mkdir()
            capture = root / "systemd-run.json"
            fake = bindir / "systemd-run"
            fake.write_text(
                "#!/usr/bin/env python3\n"
                "import json, sys\n"
                "open(%r, 'w').write(json.dumps(sys.argv[1:]))\n"
                % str(capture))
            fake.chmod(0o755)
            env = dict(os.environ, PATH=str(bindir) + ":" + os.environ["PATH"])
            result = subprocess.run(
                ["bash", str(SCRIPT), "launch", "test", str(go), str(out)],
                env=env, text=True, capture_output=True, check=True)
            argv = json.loads(capture.read_text())
            self.assertIn("KillMode=mixed", argv)
            self.assertIn("TimeoutStopSec=1800", argv)
            self.assertLess(argv.index("KillMode=mixed"),
                            argv.index("StandardOutput=append:" + str(out) + "/window.log"))
            self.assertIn("--unit=fair-test", argv)

    def test_stop_waits_for_cleanup_verified_after_unit_stops(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            out = root / "out"
            out.mkdir()
            go = self._go(root, out)
            state = out / "state.json"
            state.write_text(json.dumps({"cleanup_verified": True}))
            proc = subprocess.Popen(
                [sys.executable, "-c", "import time; time.sleep(60)",
                 "--go", str(go)])
            bindir = root / "bin"
            bindir.mkdir()
            marker = root / "stopped"
            systemctl = bindir / "systemctl"
            systemctl.write_text(
                "#!/bin/bash\n"
                "case \"$2\" in\n"
                "  show) echo %d ;;\n"
                "  is-active) [ -f %s ] && exit 3 || exit 0 ;;\n"
                "  stop) touch %s ;;\n"
                "esac\n" % (proc.pid, marker, marker))
            systemctl.chmod(0o755)
            env = dict(os.environ, PATH=str(bindir) + ":" + os.environ["PATH"])
            try:
                result = subprocess.run(
                    ["bash", str(SCRIPT), "stop", "test"], env=env,
                    text=True, capture_output=True, timeout=10)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertIn("cleanup_verified true", result.stdout)
                self.assertTrue(marker.is_file())
            finally:
                proc.terminate()
                proc.wait(timeout=5)

    def test_stop_fails_when_unit_exits_without_cleanup_verified(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            out = root / "out"
            out.mkdir()
            go = self._go(root, out)
            (out / "state.json").write_text(json.dumps({"cleanup_verified": False}))
            proc = subprocess.Popen(
                [sys.executable, "-c", "import time; time.sleep(60)",
                 "--go", str(go)])
            bindir = root / "bin"
            bindir.mkdir()
            marker = root / "stopped"
            systemctl = bindir / "systemctl"
            systemctl.write_text(
                "#!/bin/bash\n"
                "case \"$2\" in\n"
                "  show) echo %d ;;\n"
                "  is-active) [ -f %s ] && exit 3 || exit 0 ;;\n"
                "  stop) touch %s ;;\n"
                "esac\n" % (proc.pid, marker, marker))
            systemctl.chmod(0o755)
            env = dict(os.environ, PATH=str(bindir) + ":" + os.environ["PATH"])
            try:
                result = subprocess.run(
                    ["bash", str(SCRIPT), "stop", "test"], env=env,
                    text=True, capture_output=True, timeout=10)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("without cleanup_verified", result.stderr)
            finally:
                proc.terminate()
                proc.wait(timeout=5)


if __name__ == "__main__":
    unittest.main()
