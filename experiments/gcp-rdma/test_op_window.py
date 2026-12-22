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


    def test_launch_refuses_active_unit_and_shared_output(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            out = root / "out"
            go = self._go(root, out)
            bindir = root / "bin"
            bindir.mkdir()
            systemctl = bindir / "systemctl"
            systemctl.write_text(
                "#!/bin/bash\n"
                "case \"$2\" in\n"
                "  is-active) exit 0 ;;\n"
                "esac\n"
                "exit 1\n")
            systemctl.chmod(0o755)
            env = dict(os.environ, PATH=str(bindir) + ":" + os.environ["PATH"])
            result = subprocess.run(
                ["bash", str(SCRIPT), "launch", "test", str(go), str(out)],
                env=env, text=True, capture_output=True)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("already active", result.stderr)

        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            out = root / "out"
            target = self._go(root, out)
            active = root / "active-go.json"
            active.write_text(json.dumps({"repo": str(root / "repo"),
                                          "arguments": {"output": str(out)},
                                          "budget_document": str(root / "b-budget.json")}))
            proc = subprocess.Popen(
                [sys.executable, "-c", "import time; time.sleep(60)",
                 "--go", str(active)])
            bindir = root / "bin"
            bindir.mkdir()
            systemctl = bindir / "systemctl"
            systemctl.write_text(
                "#!/bin/bash\n"
                "case \"$2\" in\n"
                "  show) echo %d ;;\n"
                "  is-active) exit 1 ;;\n"
                "  list-units) echo 'fair-live.service loaded active running x' ;;\n"
                "esac\n" % proc.pid)
            systemctl.chmod(0o755)
            env = dict(os.environ, PATH=str(bindir) + ":" + os.environ["PATH"])
            try:
                result = subprocess.run(
                    ["bash", str(SCRIPT), "launch", "test", str(target), str(out)],
                    env=env, text=True, capture_output=True)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("already belongs to active", result.stdout + result.stderr)
            finally:
                proc.terminate()
                proc.wait(timeout=5)

    def test_extend_resolves_named_unit_with_two_active_units(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            out = root / "out"
            go = self._go(root, out)
            proc = subprocess.Popen(
                [sys.executable, "-c", "import time; time.sleep(60)",
                 "--go", str(go)])
            bindir = root / "bin"
            bindir.mkdir()
            capture = root / "extend-args.txt"
            systemctl = bindir / "systemctl"
            systemctl.write_text(
                "#!/bin/bash\n"
                "case \"$2\" in\n"
                "  is-active) [ \"$4\" = \"fair-target\" ] && exit 0 || exit 3 ;;\n"
                "  show) echo %d ;;\n"
                "esac\n"
                "exit 1\n" % proc.pid)
            systemctl.chmod(0o755)
            python3 = bindir / "python3"
            python3.write_text(
                "#!/bin/bash\n"
                "printf '%%s\\n' \"$@\" > %s\n" % str(capture))
            python3.chmod(0o755)
            env = dict(os.environ, PATH=str(bindir) + ":" + os.environ["PATH"])
            try:
                result = subprocess.run(
                    ["bash", str(SCRIPT), "extend", "5", "target"],
                    env=env, text=True, capture_output=True)
                self.assertEqual(result.returncode, 0, result.stderr)
                args = capture.read_text().splitlines()
                self.assertIn("--go", args)
                self.assertIn(str(go), args)
                self.assertIn("--minutes", args)
                self.assertIn("5", args)
            finally:
                proc.terminate()
                proc.wait(timeout=5)


if __name__ == "__main__":
    unittest.main()
