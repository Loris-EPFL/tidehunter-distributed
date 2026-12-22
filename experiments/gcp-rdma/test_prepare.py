import tempfile
import json
import subprocess
import sys
from pathlib import Path
import unittest
from unittest.mock import patch

import prepare


class CheckoutAdmissionTest(unittest.TestCase):
    def test_clean_exact_revision_is_accepted(self):
        revision = 'a' * 40
        with tempfile.TemporaryDirectory() as directory, patch.object(prepare.cloud_package, 'command', side_effect=[revision, '']):
            prepare.checkout(Path(directory), revision)

    def test_dirty_or_different_revision_is_rejected(self):
        revision = 'a' * 40
        for actual, status in [(revision, ' M Cargo.lock'), ('b' * 40, '')]:
            with self.subTest(actual=actual, status=status), tempfile.TemporaryDirectory() as directory:
                with patch.object(prepare.cloud_package, 'command', side_effect=[actual, status]), self.assertRaises(ValueError):
                    prepare.checkout(Path(directory), revision)

    def test_dirty_requires_explicit_manual_opt_in_and_exact_revision(self):
        revision = 'a' * 40
        with patch.object(prepare.cloud_package, 'command', side_effect=[revision, ' M Cargo.lock']):
            prepare.checkout(Path('.'), revision, allow_dirty=True)
        with patch.object(prepare.cloud_package, 'command', side_effect=['b' * 40, ' M Cargo.lock']):
            with self.assertRaises(ValueError):
                prepare.checkout(Path('.'), revision, allow_dirty=True)

    def test_manual_dirty_preparation_rejects_unreviewed_spec(self):
        with tempfile.TemporaryDirectory() as directory:
            spec = Path(directory) / 'spec.json'
            spec.write_text('{}')
            with patch.object(prepare, 'checkout'), patch.object(prepare.cloud_package, 'inventory', return_value={}):
                with self.assertRaisesRegex(ValueError, 'exact reviewed manual spec'):
                    prepare.prepare(prepare.ROOT, Path(directory) / 'out', 'a' * 40, None, 1800,
                                    spec, manual_allow_dirty=True)

    def test_revision_must_be_full_commit(self):
        with self.assertRaises(ValueError):
            prepare.checkout(Path('.'), 'abc')

    def test_cli_passes_sui_tool_path_to_prepare(self):
        with tempfile.TemporaryDirectory() as directory:
            tool = Path(directory) / 'sui-tool'
            argv = ['prepare.py', '--output', str(Path(directory) / 'out'),
                    '--revision', 'a' * 40, '--fabric-prefix', directory,
                    '--sui-tool', str(tool)]
            with patch.object(sys, 'argv', argv), \
                 patch.object(prepare, 'prepare', return_value={}) as run, \
                 patch('builtins.print'):
                prepare.main()
            self.assertEqual(run.call_args.kwargs['sui_tool'], tool)

    def test_selected_industry_features_are_required(self):
        backends = ['tikv', 'cassandra', 'foundationdb', 'garnet', 'kvrocks']
        spec = {'suite': 'kv', 'backends': backends}
        prepare.admit_selected_features(spec, {'features': backends})
        for features in ([], *([name for name in backends if name != missing] for missing in backends)):
            with self.subTest(features=features), self.assertRaisesRegex(ValueError, 'lacks selected'):
                prepare.admit_selected_features(spec, {'features': features})
        prepare.admit_selected_features({'suite': 'kv', 'backends': ['native']}, {'features': []})


    def test_container_rejects_unresolved_image_and_ambiguous_mount(self):
        with patch.object(prepare.cloud_package, 'command', return_value='builder'):
            with self.assertRaisesRegex(ValueError, 'immutable'):
                prepare.container_build(Path('/engine'), Path('/output'), 'builder', 10, 9000, False)
        with patch.object(prepare.cloud_package, 'command', return_value='sha256:' + 'a' * 64):
            with self.assertRaisesRegex(ValueError, 'commas'):
                prepare.container_build(Path('/engine'), Path('/out,put'), 'builder', 10, 9000, False)

    def test_tools_spec_enables_container_admission_build(self):
        import manual_campaign
        with tempfile.TemporaryDirectory() as directory:
            spec = Path(directory) / 'spec.json'
            spec.write_text(json.dumps(manual_campaign.REVIEWED_SPECS['nvmeof_f9_tools']))
            with patch.object(prepare, 'checkout'), \
                 patch.object(prepare.cloud_package, 'inventory', return_value={}), \
                 patch.object(prepare.cloud_package, 'snapshot', return_value={'sha256': {}}), \
                 patch.object(prepare, 'container_build', side_effect=RuntimeError('captured')) as build:
                with self.assertRaisesRegex(ValueError, 'requires --build-container'):
                    prepare.prepare(prepare.ROOT, Path(directory) / 'host', 'a' * 40, None, 1800, spec)
                with self.assertRaisesRegex(RuntimeError, 'captured'):
                    prepare.prepare(prepare.ROOT, Path(directory) / 'out', 'a' * 40, None, 1800,
                                    spec, build_container='builder')
                self.assertEqual(build.call_args.kwargs, {'focused': True, 'admission_options': True})

    def test_container_build_applies_desktop_resource_limits(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with patch.object(prepare.cloud_package, 'command',
                              return_value='sha256:' + 'a' * 64), \
                 patch.object(prepare.cloud_package, 'dump'), \
                 patch.object(prepare.ci_prepare, 'bounded') as bounded, \
                 patch.object(prepare, 'remove_build_container'):
                prepare.container_build(root / 'engine', root / 'output', 'builder',
                                        600, 9000, False)
                self.assertNotIn('--device-write-bps', bounded.call_args.args[0])
                prepare.container_build(root / 'engine', root / 'output', 'builder',
                                        600, 9000, False, desktop_limits=True)
            argv = bounded.call_args.args[0]
            for flag, value in (
                    ('--memory', '16g'),
                    ('--memory-swap', '16g'),
                    ('--cpuset-cpus', '0-4,6-12,16-20,22-28'),
                    ('--cpu-shares', '2'),
                    ('--device-read-bps', '/dev/nvme0n1:20mb'),
                    ('--device-write-bps', '/dev/nvme0n1:20mb'),
                    ('--device-read-iops', '/dev/nvme0n1:300'),
                    ('--device-write-iops', '/dev/nvme0n1:300')):
                self.assertIn(flag, argv)
                self.assertEqual(argv[argv.index(flag) + 1], value)

    def test_standard_package_always_stages_the_full_profile_valkey_runtime(self):
        self.assertTrue(prepare.valkey_source_required(
            {"backends": ["tidehunter_nvme_rdma"]}, False))
        self.assertTrue(prepare.valkey_source_required(
            {"backends": ["valkey_rdma"]}, True))
        self.assertFalse(prepare.valkey_source_required(
            {"backends": ["native"]}, True))

    def test_admission_flag_reaches_container_packager(self):
        import os
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            setup = root / '.github/scripts/setup.sh'
            setup.parent.mkdir(parents=True)
            setup.write_text(':\n')
            output = root / 'output'
            fake_bin = output / 'container-home/cargo/bin'
            fake_bin.mkdir(parents=True)
            python = fake_bin / 'python3'
            python.write_text('#!/bin/bash\nprintf "%s\\n" "$@" > "$CAPTURE"\n')
            python.chmod(0o755)
            capture = root / 'argv'
            env = {**os.environ, 'TIDEHUNTER_GCP_BUILD_CHILD': '1', 'CAPTURE': str(capture)}
            script = prepare.ROOT / 'experiments/gcp-rdma/build-container.sh'
            subprocess.run(['bash', str(script), str(root), str(output), '600', '0', '1', '1'],
                           env=env, check=True, timeout=10, capture_output=True)
            argv = capture.read_text().splitlines()
            self.assertIn('--focused', argv)
            self.assertIn('--admission-options', argv)
            self.assertEqual(argv[:2], [str(root / 'experiments/kv-comparison/cloud_package.py'), 'build'])
            with patch.object(prepare.cloud_package, 'command', return_value='sha256:' + 'a' * 64), \
                 patch.object(prepare.cloud_package, 'dump'), \
                 patch.object(prepare.ci_prepare, 'bounded') as bounded, \
                 patch.object(prepare, 'remove_build_container'):
                prepare.container_build(root, output, 'builder', 600, 9000, False,
                                        focused=True, admission_options=True)
            self.assertEqual(bounded.call_args.args[0][-2:], ['1', '1'])

    def test_rocky_abi_rejects_newer_runtime_symbols(self):
        abi = {'version_requirements': {'GLIBC': ['2.34'], 'GLIBCXX': ['3.4.29']}}
        prepare.admit_rocky9_abi(abi)
        for family, version in [('GLIBC', '2.35'), ('GLIBCXX', '3.4.30')]:
            bad = {'version_requirements': dict(abi['version_requirements'], **{family: [version]})}
            with self.subTest(family=family), self.assertRaisesRegex(ValueError, family):
                prepare.admit_rocky9_abi(bad)

    def test_sui_tool_engine_code_comparison_allows_harness_only_commits(self):
        with tempfile.TemporaryDirectory() as directory:
            repo = Path(directory) / "repo"
            repo.mkdir()
            def git(*args):
                return subprocess.check_output(
                    ["git", "-C", str(repo), *args], text=True).strip()
            git("init", "-q")
            git("config", "user.email", "test@example.com")
            git("config", "user.name", "test")
            for path in prepare.cloud_package.ENGINE_COMPILED_PATHS:
                target = repo / path
                if target.suffix:
                    target.write_text(f"{path}\n")
                else:
                    target.mkdir(parents=True)
                    (target / "lib.rs").write_text(f"{path}\n")
            git("add", ".")
            git("commit", "-qm", "engine")
            engine_rev = git("rev-parse", "HEAD")
            marker = (b"/home/builder/.cargo/git/checkouts/tidehunter-distributed-"
                      b"b20caacb8256cb66/" + engine_rev[:7].encode() +
                      b"/tidehunter/src/lib.rs\n")
            tool = Path(directory) / "sui-tool"
            tool.write_bytes(b"elf" + marker)
            (repo / "experiments").mkdir()
            (repo / "experiments" / "harness.py").write_text("changed\n")
            git("add", ".")
            git("commit", "-qm", "harness only")
            harness_rev = git("rev-parse", "HEAD")
            admitted = prepare.cloud_package.admit_sui_tool_engine(
                tool, harness_rev, repo)
            self.assertEqual(admitted["embedded_commit"], engine_rev)
            self.assertEqual(admitted["package_revision"], harness_rev)
            self.assertRegex(admitted["tree_sha256"], r"^[0-9a-f]{64}$")
            pair = prepare.cloud_package.admit_sui_tool_engines(
                {"sui-tool": tool, "sui-tool-native": tool}, harness_rev, repo)
            self.assertEqual(set(pair["tools"]), {"sui-tool", "sui-tool-native"})
            self.assertEqual(pair["tree_sha256"], admitted["tree_sha256"])
            manifest = {
                "revision": harness_rev,
                "files": {
                    "runtime/bin/sui-tool": {"sha256": pair["sha256"]},
                    "runtime/bin/sui-tool-native": {"sha256": pair["sha256"]},
                },
                "sui_tool_engine": pair,
            }
            self.assertEqual(prepare.cloud_package.check_sui_tool_engine_metadata(manifest), pair)
            no_engine = dict(manifest)
            no_engine.pop("sui_tool_engine")
            with self.assertRaisesRegex(ValueError, "lacks recorded sui_tool_engine"):
                prepare.cloud_package.check_sui_tool_engine_metadata(no_engine)
            changed_digest = dict(manifest)
            changed_digest["files"] = dict(manifest["files"],
                                           **{"runtime/bin/sui-tool-native": {"sha256": "0" * 64}})
            with self.assertRaisesRegex(ValueError, "digest does not match engine metadata"):
                prepare.cloud_package.check_sui_tool_engine_metadata(changed_digest)
            partial_pair = dict(pair, tools={"sui-tool": pair["tools"]["sui-tool"]})
            partial_manifest = dict(manifest, sui_tool_engine=partial_pair)
            with self.assertRaisesRegex(ValueError, "does not cover its staged tools"):
                prepare.cloud_package.check_sui_tool_engine_metadata(partial_manifest)
            single = {"revision": harness_rev,
                      "files": {"runtime/bin/sui-tool": {"sha256": admitted["sha256"]}},
                      "sui_tool_engine": admitted}
            self.assertEqual(prepare.cloud_package.check_sui_tool_engine_metadata(single),
                             admitted)
            (repo / "docs").mkdir()
            (repo / "docs" / "notes.md").write_text("outside harness\n")
            git("add", ".")
            git("commit", "-qm", "non-harness change")
            docs_rev = git("rev-parse", "HEAD")
            with self.assertRaisesRegex(
                    ValueError, "differ outside the harness: docs/notes.md"):
                prepare.cloud_package.admit_sui_tool_engine(tool, docs_rev, repo)
            (repo / "tidehunter" / "lib.rs").write_text("engine code changed\n")
            git("add", ".")
            git("commit", "-qm", "engine code change")
            changed_rev = git("rev-parse", "HEAD")
            with self.assertRaisesRegex(ValueError, "differs from package revision.*tidehunter"):
                prepare.cloud_package.admit_sui_tool_engine(tool, changed_rev, repo)
            tool.write_bytes(b"elf without engine path")
            with self.assertRaisesRegex(ValueError, "lacks an embedded"):
                prepare.cloud_package.admit_sui_tool_engine(tool, harness_rev, repo)
            tool.write_bytes(marker + marker.replace(engine_rev[:7].encode(), b"0" * 7))
            with self.assertRaisesRegex(ValueError, "multiple TideHunter"):
                prepare.cloud_package.admit_sui_tool_engine(tool, harness_rev, repo)

    def _sui_engine_repo(self, root):
        repo = root / "repo"
        repo.mkdir()
        def git(*args):
            return subprocess.check_output(
                ["git", "-C", str(repo), *args], text=True).strip()
        git("init", "-q")
        git("config", "user.email", "test@example.com")
        git("config", "user.name", "test")
        for path in prepare.cloud_package.ENGINE_COMPILED_PATHS:
            target = repo / path
            if target.suffix:
                target.write_text(f"{path}\n")
            else:
                target.mkdir(parents=True)
                (target / "lib.rs").write_text(f"{path}\n")
        return repo, git

    def _tool_for(self, root, revision, name="sui-tool"):
        marker = (b"/home/builder/.cargo/git/checkouts/tidehunter-distributed-"
                  b"b20caacb8256cb66/" + revision[:7].encode() +
                  b"/tidehunter/src/lib.rs\n")
        tool = root / name
        tool.write_bytes(b"elf" + marker)
        return tool

    def test_sui_tool_engine_rejects_rename_from_outside_harness(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            repo, git = self._sui_engine_repo(root)
            (repo / "docs").mkdir()
            (repo / "docs" / "rename.md").write_text("move me into harness\n")
            git("add", ".")
            git("commit", "-qm", "engine")
            engine_rev = git("rev-parse", "HEAD")
            tool = self._tool_for(root, engine_rev)
            (repo / "experiments").mkdir()
            git("mv", "docs/rename.md", "experiments/rename.md")
            git("commit", "-qm", "rename engine-adjacent path into harness")
            package_rev = git("rev-parse", "HEAD")
            with self.assertRaisesRegex(
                    ValueError, "differ outside the harness: docs/rename.md"):
                prepare.cloud_package.admit_sui_tool_engine(tool, package_rev, repo)

    def test_sui_tool_engine_rejects_non_ancestor_package_revision(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            repo, git = self._sui_engine_repo(root)
            git("add", ".")
            git("commit", "-qm", "engine")
            engine_rev = git("rev-parse", "HEAD")
            (repo / "experiments").mkdir()
            (repo / "experiments" / "later.py").write_text("harness later\n")
            git("add", ".")
            git("commit", "-qm", "harness later")
            later_rev = git("rev-parse", "HEAD")
            tool = self._tool_for(root, later_rev)
            with self.assertRaisesRegex(
                    ValueError, "is not an ancestor of package revision"):
                prepare.cloud_package.admit_sui_tool_engine(tool, engine_rev, repo)

    def test_sui_tool_abi_checks_elf_identity(self):
        identity = {'needed': ['libc.so.6'],
                    'version_requirements': {'GLIBC': ['2.34'], 'GLIBCXX': [],
                                             'CXXABI': [], 'OPENSSL': []}}
        with tempfile.TemporaryDirectory() as directory:
            tool = Path(directory) / 'sui-tool'
            tool.write_bytes(b'elf')
            with patch.object(prepare.cloud_package, 'elf_identity',
                              return_value=identity) as elf, \
                 patch.object(prepare.cloud_package, 'abi_requirements',
                              return_value={'version_requirements': identity['version_requirements']}) as abi:
                prepare.admit_sui_tool_abi(tool)
            elf.assert_called_once_with(tool.resolve(), provider='gcp')
            abi.assert_called_once_with([identity])

class BuildContainerOwnershipTest(unittest.TestCase):
    def inspect_result(self, owner):
        container = {'Id': 'a' * 64, 'Name': '/owned',
                     'Config': {'Labels': {'io.tidehunter.gcp-build.owner': owner}}}
        return subprocess.CompletedProcess([], 0, json.dumps([container]), '')

    def test_foreign_container_is_preserved(self):
        with patch.object(prepare.subprocess, 'run', return_value=self.inspect_result('foreign')) as docker:
            with self.assertRaisesRegex(ValueError, 'unowned'):
                prepare.remove_build_container('owned', 'ours')
            self.assertEqual(docker.call_count, 1)

    def test_daemon_failure_does_not_claim_absence(self):
        result = subprocess.CompletedProcess([], 1, '', 'Cannot connect to the Docker daemon')
        with patch.object(prepare.subprocess, 'run', return_value=result):
            with self.assertRaisesRegex(RuntimeError, 'ownership'):
                prepare.remove_build_container('owned', 'ours')

    def test_container_exit_race_is_already_clean(self):
        absent = subprocess.CompletedProcess([], 1, '', 'No such container: ' + 'a' * 64)
        with patch.object(prepare.subprocess, 'run', side_effect=[self.inspect_result('ours'), absent]):
            prepare.remove_build_container('owned', 'ours')

class QualificationBackendSelectionTest(unittest.TestCase):
    def test_cloud_qualification_runs_the_admitted_set(self):
        arguments = prepare.qualification_backend_arguments(False, prepare.ci_prepare.BACKENDS)
        self.assertEqual(arguments[0], '--backends')
        selected = set(arguments[1].split(','))
        self.assertEqual(selected, set(prepare.ci_prepare.BACKENDS))
        self.assertNotIn('hybrid', selected)

    def test_focused_qualification_stays_native_only(self):
        self.assertEqual(
            prepare.qualification_backend_arguments(True, prepare.ci_prepare.BACKENDS),
            ['--backends', 'native'])

    def test_shared_manifest_names_the_hybrid_but_admission_does_not(self):
        # The cloud run reads the same ci.json; only the explicit admission set
        # keeps the local-only leased fixture out of it.
        manifest = json.loads((prepare.ROOT / 'experiments/kv-comparison/ci.json').read_text())
        self.assertIn('hybrid', manifest['backends'])
        self.assertNotIn('hybrid', prepare.ci_prepare.BACKENDS)


class TransferAdmissionTest(unittest.TestCase):
    def test_rejects_qualification_from_another_binary_before_rebinding(self):
        revision = 'a' * 40
        verified = {'source_sha256': 'b' * 64, 'binary_sha256': 'c' * 64, 'binary_blake2b512': 'd' * 128,
                    'manifest_sha256': 'e' * 64, 'abi': {'needed': [], 'version_requirements': {}}}
        source = {'revision': revision, 'dirty': False, 'sha256': {'Cargo.lock': 'e' * 64}}
        receipt = verified | {'source_revision': revision, 'sha256': 'f' * 64,
                              'qualification': {'engine_sha': revision, 'binary_sha256': '0' * 64,
                                                'binary_blake2b512': verified['binary_blake2b512']}}
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'package-receipt.json').write_text(json.dumps(receipt))
            (root / 'package').mkdir()
            (root / 'package/bundle.tar.gz').write_bytes(b'fixture')
            with patch.object(prepare, 'checkout'), \
                 patch.object(prepare.cloud_package, 'verify_directory', return_value=verified), \
                 patch.object(prepare.cloud_package, 'verify_archive', return_value=verified), \
                 patch.object(prepare.cloud_package, 'admit_source', return_value=source), \
                 patch.object(prepare.cloud_package, 'inventory', return_value=source['sha256']), \
                 patch.object(prepare.ci_prepare, 'sha', return_value='f' * 64), \
                 self.assertRaisesRegex(ValueError, 'qualification'):
                prepare.admit_transfer(root, revision)



class PaperClientDecisionTest(unittest.TestCase):
    """A parallel window builds and stages the paper client."""

    def test_parallel_and_paper_windows_require_the_client(self):
        self.assertTrue(prepare.wants_paper_client({'selection': 'fair_parallel_dist'}))
        self.assertTrue(prepare.wants_paper_client(
            {'selection': 'campaign_b_w4_paper_dist'}))
        self.assertFalse(prepare.wants_paper_client({'selection': 'campaign_b_w1'}))
        self.assertTrue(prepare.wants_paper_client({'selection': 'campaign_b_w1'}, True))
        self.assertFalse(prepare.wants_paper_client(
            {'selection': 'fair_parallel_dist'}, False))
        with self.assertRaises(ValueError):
            prepare.wants_paper_client({'selection': 'fair_parallel_dist'}, 'yes')

if __name__ == '__main__':
    unittest.main()
