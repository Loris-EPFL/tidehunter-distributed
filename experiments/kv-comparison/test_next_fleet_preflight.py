"""The pre-launch checklist refuses a launch on any missed item."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

import next_fleet_preflight as preflight

ENGINE = "1" * 40
QUOTAS = [{"metric": name, "limit": 10_000_000, "usage": 0}
          for name in ("CPUS", "LOCAL_SSD_TOTAL_GB", "INSTANCES")]


def digest(data):
    return hashlib.sha256(data).hexdigest()


class LeftPortsTest(unittest.TestCase):
    def test_only_new_unlinked_ports_of_this_run_are_left_behind(self):
        import desktop_next_fleet_rehearsal as rehearsal

        with tempfile.TemporaryDirectory() as temp:
            for port, linked in (("999", False), ("1000", False), ("1002", False),
                                 ("1003", True), ("1320", False)):
                (Path(temp) / port / "subsystems").mkdir(parents=True)
                if linked:
                    (Path(temp) / port / "subsystems/nqn").mkdir()
            left = rehearsal.left_ports({"1000"}, 5, temp)
            self.assertEqual([port.name for port in left], ["1002"])


class PreflightTest(unittest.TestCase):
    def build(self, root):
        """One sealed package, two GOs, four tools, a clean rehearsal and gcloud."""
        package = root / "package"
        (package / "package/runtime/bin").mkdir(parents=True)
        tools = {"sharded-host": "sharded-wal", "native-host": "tidehunter",
                 "sharded-rocky": "sharded-wal", "native-rocky": "tidehunter"}
        self.receipts = []
        for name, features in tools.items():
            tool = root / name
            tool.write_bytes(name.encode())
            receipt = root / (name + ".build.json")
            receipt.write_text(json.dumps({"engine_commit": ENGINE, "features": features,
                                           "sha256": digest(name.encode())}))
            self.receipts.append(receipt)
        binaries = {"kv-research": b"kv", "paper-benchmark": b"paper",
                    "sui-tool": b"sharded-rocky", "sui-tool-native": b"native-rocky"}
        for name, data in binaries.items():
            (package / "package/runtime/bin" / name).write_bytes(data)
        source = package / "package/source/experiments/kv-comparison"
        source.mkdir(parents=True)
        (source / "next_fleet_campaign.py").write_text(
            f'W2_SUI_TOOL_SHA256 = "{digest(b"sharded-rocky")}"\n'
            f'W2N_SUI_TOOL_SHA256 = "{digest(b"native-rocky")}"\n')
        manifest = {"revision": "2" * 40, "files": {
            "runtime/bin/" + name: {"sha256": digest(data)} for name, data in binaries.items()},
            "sui_tool_engine": {"tools": {name: {"embedded_commit": ENGINE}
                                          for name in ("sui-tool", "sui-tool-native")}}}
        (package / "package/manifest.json").write_text(json.dumps(manifest))
        (package / "package/bundle.tar.gz").write_bytes(b"bundle")
        (package / "package-receipt.json").write_text(json.dumps({
            "sha256": digest(b"bundle"),
            "manifest_sha256": digest((package / "package/manifest.json").read_bytes())}))
        budget = root / "budget.json"
        budget.write_text(json.dumps({"campaign": {"spent_usd": 100.0, "cap_usd": 500.0}}))
        self.gos = []
        for index in range(2):
            go = root / f"go-{index}.json"
            go.write_text(json.dumps({
                "repo": str(root), "budget_document": str(budget), "watch_stop_usd": 500.0,
                "qualified_package": {"sha256": digest(b"bundle")},
                "arguments": {"package_dir": str(package), "spec": {"owner_hosts": 5},
                              "config": {"bucket": "artifacts", "project_id": "p",
                                         "machine_type": "z4m-highmem-16"}}}))
            self.gos.append(go)
        self.rehearsal = root / "rehearsal.json"
        self.rehearsal.write_text(json.dumps({
            "complete": True, "errors": [], "settings_check": [{"matched": True}],
            "owner_binary_sha256": digest(b"kv"), "paper_binary_sha256": digest(b"paper")}))
        (root / "quotas.json").write_text(json.dumps({"quotas": QUOTAS}))
        (root / "registry.json").write_text(json.dumps({"version": 2, "runs": {}}))
        gcloud = root / "bin/gcloud"
        gcloud.parent.mkdir()
        gcloud.write_text(
            "#!/bin/sh\n"
            f"[ -e {root}/fail-$1 ] && {{ echo denied >&2; exit 1; }}\n"
            f"[ -e {root}/fail-$1-$2 ] && {{ echo denied >&2; exit 1; }}\n"
            f"case $1 in auth) echo token ;; compute) cat {root}/quotas.json ;;\n"
            f"storage) [ \"$2\" = cat ] && cat {root}/registry.json; true ;; esac\n")
        gcloud.chmod(0o755)

    def run_checklist(self, change=None, ceiling=10_000):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            self.build(root)
            if change is not None:
                change(root)
            launched = root / "launched"
            argv = ["--engine", ENGINE, "--go", *map(str, self.gos),
                    "--sui-receipt", *map(str, self.receipts),
                    "--rehearsal", str(self.rehearsal), "--", "touch", str(launched)]
            code = f"""
import sys
from unittest import mock
sys.path.insert(0, {str(preflight.HERE)!r})
import next_fleet_preflight as p
with mock.patch.object(p.manual_campaign, "offline_preflight",
                       return_value={{"ceiling_cents": {ceiling}}}), \\
     mock.patch.object(p.cloud_package, "_engine_code_identity",
                       return_value=("c", {{}}, "t")), \\
     mock.patch.object(p.cloud_package, "_harness_only_revision_diff"):
    sys.exit(p.main({argv!r}))
"""
            result = subprocess.run(
                [sys.executable, "-c", code], capture_output=True, text=True, timeout=60,
                env=dict(os.environ, PATH=f"{root / 'bin'}:{os.environ['PATH']}"))
            return result.returncode, result.stdout, launched.exists()

    def test_an_earlier_rehearsal_counts_only_for_the_same_rust_tree(self):
        for same, extra, passes in ((True, True, True), (False, True, False), (True, False, False)):
            with self.subTest(same=same, extra=extra), tempfile.TemporaryDirectory() as temp:
                root = Path(temp)
                self.build(root)

                def git(*argv):
                    return subprocess.run(["git", "-C", str(root), "-c", "user.name=t",
                                           "-c", "user.email=t@t", *argv], check=True,
                                          capture_output=True, text=True).stdout.strip()

                git("init", "-q")
                (root / "lib.rs").write_text("a")
                git("add", "lib.rs")
                git("commit", "-qm", "a")
                first = git("rev-parse", "HEAD")
                (root / ("notes.py" if same else "lib.rs")).write_text("b")
                git("add", "-A", "--", "notes.py" if same else "lib.rs")
                git("commit", "-qm", "b")
                package = root / "package/package"
                manifest = json.loads((package / "manifest.json").read_text())
                manifest["revision"] = git("rev-parse", "HEAD")
                (package / "manifest.json").write_text(json.dumps(manifest))
                build = {key: "x" for key in ("builder_image", "rustc", "cargo", "codegen",
                                              "features", "target")}
                (package / "build.json").write_text(json.dumps(build))
                earlier = root / "earlier/package"
                earlier.mkdir(parents=True)
                (earlier / "build.json").write_text(json.dumps(build))
                (earlier / "manifest.json").write_text(json.dumps({"revision": first}))
                full = root / "full.json"
                full.write_text(json.dumps({
                    "complete": True, "errors": [], "settings_check": [{"matched": True}],
                    "owner_binary_sha256": "0", "paper_binary_sha256": "0",
                    "package": str(earlier / "runtime")}))
                run = root / "run.json"
                run.write_text(json.dumps({
                    "errors": [], "leak_check": {"work_state": "clean"},
                    "owner_binary_sha256": digest(b"kv"), "paper_binary_sha256": digest(b"paper"),
                    "cases": [{"case_id": "REH-NXW1-paper-probe-r0-a", "status": "completed"},
                              {"case_id": "REH-NXW1-paper-next-w1-4096-r0-b", "status": "completed"},
                              {"case_id": "REH-NXW3-paper-next-w3-4096-r0-c",
                               "status": "completed" if extra else "failed"}]}))
                args = mock.Mock(rehearsal=full, package_rehearsal=[run])
                pair = preflight.Pair(self.gos)
                pair.gos[0]["repo"] = str(root)
                if passes:
                    self.assertIn("bound by Rust tree", preflight.check_settings(pair, args))
                else:
                    with self.assertRaises(preflight.Miss):
                        preflight.check_settings(pair, args)

    def test_live_windows_count_and_a_repeated_go_counts_once(self):
        def live(cents):
            return lambda root: (root / "registry.json").write_text(json.dumps(
                {"version": 2, "runs": {"bench-a": {"reservation": {"cents": cents}}}}))

        def one_window(root):
            self.gos[1] = self.gos[0]

        # USD 100 spent, USD 500 stop, USD 300 per window.
        for name, change, passes in (
                ("one window", one_window, True),
                ("one window, USD 100 live", [one_window, live(10_000)], True),
                ("one window, USD 101 live", [one_window, live(10_100)], False),
                ("two windows", [], False)):
            with self.subTest(name):
                steps = change if isinstance(change, list) else [change]
                code, output, launched = self.run_checklist(
                    lambda root: [step(root) for step in steps], ceiling=30_000)
                self.assertEqual((code == 0, launched), (passes, passes), output)

    def test_every_item_passes_and_the_launch_runs(self):
        code, output, launched = self.run_checklist()
        self.assertEqual(code, 0, output)
        self.assertEqual(output.count("OK   "), len(preflight.CHECKS), output)
        self.assertTrue(launched)

    def test_one_miss_names_its_item_and_launches_nothing(self):
        def rewrite(name, **values):
            def change(root):
                path = root / name
                path.write_text(json.dumps(json.loads(path.read_text()) | values))
            return change

        cases = (
            ("package hash", lambda root: (root / "package/package/bundle.tar.gz")
             .write_bytes(b"other"), {}),
            ("W2 tool hashes", lambda root: (root / "package/package/source/experiments/"
             "kv-comparison/next_fleet_campaign.py").write_text(""), {}),
            ("engine commit", rewrite("native-host.build.json", engine_commit="3" * 40), {}),
            ("settings comparison",
             rewrite("rehearsal.json", settings_check=[{"matched": False}]), {}),
            ("settings comparison", rewrite("rehearsal.json", paper_binary_sha256="0"), {}),
            ("budget cap", None, {"ceiling": 100_000}),
            ("login", lambda root: (root / "fail-auth").touch(), {}),
            ("bucket", lambda root: (root / "fail-storage-ls").touch(), {}),
            ("quota for the pair", rewrite("quotas.json", quotas=[
                row | {"limit": 1} for row in QUOTAS]), {}),
        )
        for item, change, options in cases:
            with self.subTest(item=item):
                code, output, launched = self.run_checklist(change, **options)
                self.assertEqual(code, 1, output)
                self.assertFalse(launched)
                failed = [line for line in output.splitlines() if line.startswith("FAIL")]
                self.assertEqual([line.split(":")[0] for line in failed], ["FAIL " + item], output)


if __name__ == "__main__":
    unittest.main()
