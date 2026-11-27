import hashlib
import importlib.util
from pathlib import Path
import subprocess
import tempfile
import unittest

SCRIPT = Path(__file__).with_name('upload-linux-release.py')
BINS = ('copy_persistent copy_config_apply persistent_control funding_control ops_panel '
        'copy_run ghost_verify ghost_drift_report canary_probe lock_probe ingest_observe '
        'ingest_latency_report book_sampler').split()


class UploadTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.build = self.root / 'build'
        self.rel = self.build / 'target/x86_64-unknown-linux-gnu/release'
        self.rel.mkdir(parents=True)
        self.commit = 'a' * 40
        (self.build / 'COMMIT').write_text(self.commit + '\n')
        lines = []
        for name in BINS:
            # Only lock_probe may run; all other fixtures fail if invoked.
            body = '#!/bin/sh\nprintf "usage: lock_probe <lock-path>\\n" >&2\nexit 2\n' if name == 'lock_probe' else '#!/bin/sh\nexit 99\n'
            p = self.rel / name
            p.write_text(body)
            p.chmod(0o755)
            lines.append(hashlib.sha256(p.read_bytes()).hexdigest() + '  ' + name)
        (self.build / 'SHA256SUMS').write_text('\n'.join(lines) + '\n')
        spec = importlib.util.spec_from_file_location('upload', SCRIPT)
        self.module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(self.module)

    def install(self):
        archive, commit = self.module.prepare(self.build)
        command = self.module.remote_command(commit, str(self.root / 'releases'))
        return subprocess.run(['bash', '-c', command], input=archive, capture_output=True)

    def test_installs_manifests_and_runs_only_safe_probe(self):
        result = self.install()
        self.assertEqual(result.returncode, 0, result.stderr)
        dest = self.root / 'releases' / self.commit
        for name in ('COMMIT', 'SHA256SUMS'):
            self.assertEqual((dest / name).read_bytes(), (self.build / name).read_bytes())
        self.assertFalse((self.root / 'current').exists())

    def test_existing_release_is_never_overwritten(self):
        self.assertEqual(self.install().returncode, 0)
        marker = self.root / 'releases' / self.commit / 'COMMIT'
        marker.write_text('preserve')
        self.assertNotEqual(self.install().returncode, 0)
        self.assertEqual(marker.read_text(), 'preserve')

    def test_corrupt_binary_rejected_before_upload(self):
        (self.rel / 'copy_persistent').write_text('corrupt')
        with self.assertRaises(ValueError):
            self.module.prepare(self.build)
        self.assertFalse((self.root / 'releases').exists())

    def test_missing_manifest_entry_rejected(self):
        p = self.build / 'SHA256SUMS'
        p.write_text('\n'.join(p.read_text().splitlines()[:-1]) + '\n')
        with self.assertRaises(ValueError):
            self.module.prepare(self.build)

    def _git(self, repo, *args):
        return subprocess.run(
            ['git', '-C', str(repo), *args],
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()

    def _make_repo(self):
        repo = self.root / 'repo'
        repo.mkdir()
        self._git(repo, 'init')
        self._git(repo, 'config', 'user.email', 'test@example.invalid')
        self._git(repo, 'config', 'user.name', 'Test')
        (repo / 'f.txt').write_text('base\n')
        self._git(repo, 'add', 'f.txt')
        self._git(repo, 'commit', '-m', 'base')
        base = self._git(repo, 'rev-parse', 'HEAD')
        (repo / 'f.txt').write_text('main\n')
        self._git(repo, 'add', 'f.txt')
        self._git(repo, 'commit', '-m', 'main tip')
        main_tip = self._git(repo, 'rev-parse', 'HEAD')
        self._git(repo, 'update-ref', 'refs/remotes/origin/main', main_tip)
        self._git(repo, 'checkout', '-b', 'side', base)
        (repo / 'f.txt').write_text('side\n')
        self._git(repo, 'add', 'f.txt')
        self._git(repo, 'commit', '-m', 'side commit')
        side = self._git(repo, 'rev-parse', 'HEAD')
        return repo, base, main_tip, side

    def test_check_only_has_no_remote_side_effects(self):
        repo, _, main_tip, _ = self._make_repo()
        (self.build / 'COMMIT').write_text(main_tip + '\n')
        result = subprocess.run(
            ['python3', str(SCRIPT), str(self.build), '--check-only', '--repo', str(repo)],
            capture_output=True,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn(b'Linux execution not tested', result.stdout)
        self.assertFalse((self.root / 'releases').exists())

    def test_verify_on_main_accepts_origin_main_and_ancestors(self):
        repo, base, main_tip, _ = self._make_repo()
        self.module.verify_on_main(main_tip, repo_dir=repo)
        self.module.verify_on_main(base, repo_dir=repo)

    def test_verify_on_main_rejects_unmerged_side_branch_and_unknown_commit(self):
        repo, _, _, side = self._make_repo()
        with self.assertRaises(ValueError):
            self.module.verify_on_main(side, repo_dir=repo)
        with self.assertRaises(ValueError):
            self.module.verify_on_main('b' * 40, repo_dir=repo)

    def test_verify_on_main_rejects_missing_main_ref(self):
        repo, _, main_tip, _ = self._make_repo()
        self._git(repo, 'update-ref', '-d', 'refs/remotes/origin/main')
        with self.assertRaises(ValueError):
            self.module.verify_on_main(main_tip, repo_dir=repo)

    def test_check_only_rejects_commit_not_on_origin_main(self):
        repo, _, _, side = self._make_repo()
        (self.build / 'COMMIT').write_text(side + '\n')
        result = subprocess.run(
            ['python3', str(SCRIPT), str(self.build), '--check-only', '--repo', str(repo)],
            capture_output=True,
            text=True,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('origin/main', result.stderr)
        self.assertFalse((self.root / 'releases').exists())

    def test_host_allowlist_preserves_default_and_rejects_unapproved_host(self):
        self.assertEqual(self.module.resolve_host(None), 'aliyun-8-220-180-39')
        self.assertEqual(self.module.resolve_host(''), 'aliyun-8-220-180-39')
        self.assertEqual(self.module.resolve_host('aliyun-8-220-180-39'), 'aliyun-8-220-180-39')
        with self.assertRaises(ValueError):
            self.module.resolve_host('unapproved-host')

    def test_failed_probe_never_reports_ready(self):
        p = self.rel / 'lock_probe'
        p.write_text('#!/bin/sh\nexit 1\n')
        manifest = self.build / 'SHA256SUMS'
        lines = manifest.read_text().splitlines()
        manifest.write_text('\n'.join(hashlib.sha256(p.read_bytes()).hexdigest() + '  lock_probe' if line.endswith('  lock_probe') else line for line in lines) + '\n')
        result = self.install()
        self.assertNotEqual(result.returncode, 0)
        self.assertNotIn(b'verified release', result.stdout)


if __name__ == '__main__':
    unittest.main()
