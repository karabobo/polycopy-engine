#!/usr/bin/env python3
"""Upload a local build to a new immutable release directory; never switch/start."""
import argparse
import hashlib
import io
import os
from pathlib import Path
import re
import shlex
import subprocess
import sys
import tarfile

BINS = ('copy_persistent copy_config_apply persistent_control funding_control ops_panel '
        'copy_run ghost_verify ghost_drift_report canary_probe lock_probe ingest_observe '
        'ingest_latency_report book_sampler').split()
APPROVED_HOST = 'aliyun-8-220-180-39'
HOST = APPROVED_HOST
DEFAULT_MAIN_REF = 'origin/main'


def resolve_host(env_host=None):
    host = (env_host or '').strip() or APPROVED_HOST
    if host != APPROVED_HOST:
        raise ValueError(f'POLYCOPY_DEPLOY_HOST must remain {APPROVED_HOST}')
    return host


def verify_on_main(commit, repo_dir=None, main_ref=DEFAULT_MAIN_REF):
    if not re.fullmatch(r'[0-9a-f]{40}', commit):
        raise ValueError('COMMIT must contain a full Git commit hash')
    repo = Path(repo_dir) if repo_dir is not None else Path(__file__).resolve().parent.parent
    ref_check = subprocess.run(
        ['git', '-C', str(repo), 'rev-parse', '--verify', '--quiet', f'{main_ref}^{{commit}}'],
        capture_output=True,
        text=True,
    )
    if ref_check.returncode != 0:
        raise ValueError(
            f'cannot resolve {main_ref} in {repo}; fetch origin/main before releasing'
        )
    ancestry = subprocess.run(
        ['git', '-C', str(repo), 'merge-base', '--is-ancestor', commit, main_ref],
        capture_output=True,
        text=True,
    )
    if ancestry.returncode == 0:
        return
    if ancestry.returncode == 1:
        raise ValueError(
            f'commit {commit} is not reachable from {main_ref}; merge to main before releasing'
        )
    detail = ancestry.stderr.strip() or f'git exited with status {ancestry.returncode}'
    raise ValueError(
        f'failed to verify commit {commit} against {main_ref}: {detail}'
    )


def prepare(build):
    build = Path(build)
    commit_bytes = (build / 'COMMIT').read_bytes()
    commit = commit_bytes.decode().strip()
    if not re.fullmatch(r'[0-9a-f]{40}', commit):
        raise ValueError('COMMIT must contain a full Git commit hash')
    manifest_bytes = (build / 'SHA256SUMS').read_bytes()
    entries = {}
    for line in manifest_bytes.decode().splitlines():
        match = re.fullmatch(r'([0-9a-f]{64})  ([a-z_]+)', line)
        if not match or match[2] in entries:
            raise ValueError('invalid or duplicate checksum entry')
        entries[match[2]] = match[1]
    if set(entries) != set(BINS):
        raise ValueError('checksum manifest must contain exactly the release binaries')
    archive = io.BytesIO()
    with tarfile.open(fileobj=archive, mode='w') as tar:
        # Read and hash the same bytes that will be uploaded (no second read race).
        for name in BINS:
            path = build / 'target/x86_64-unknown-linux-gnu/release' / name
            if path.is_symlink() or not path.is_file() or not path.stat().st_mode & 0o111:
                raise ValueError(f'not a regular executable: {name}')
            data = path.read_bytes()
            if hashlib.sha256(data).hexdigest() != entries[name]:
                raise ValueError(f'checksum mismatch: {name}')
            info = tarfile.TarInfo('target/release/' + name)
            info.mode = 0o755
            info.size = len(data)
            tar.addfile(info, io.BytesIO(data))
        for name, data in [('COMMIT', commit_bytes), ('SHA256SUMS', manifest_bytes)]:
            info = tarfile.TarInfo(name)
            info.mode = 0o644
            info.size = len(data)
            tar.addfile(info, io.BytesIO(data))
    return archive.getvalue(), commit


def remote_command(commit, root='/opt/polycopy-engine/releases'):
    if not re.fullmatch(r'[0-9a-f]{40}', commit):
        raise ValueError('invalid commit')
    dest = shlex.quote(str(Path(root) / commit))
    # mkdir (not mkdir -p on the release) atomically refuses an existing path.
    # Keep failed uploads for diagnosis; never replace current or remove releases.
    return f'''set -eu
umask 022
mkdir -p {shlex.quote(root)}
mkdir {dest}
cd {dest}
tar -xf -
test "$(cat COMMIT)" = {shlex.quote(commit)}
(cd target/release && sha256sum -c ../../SHA256SUMS)
# Reviewed src/bin/lock_probe.rs: no arguments exits 2 before opening any file.
# Empty environment: no credentials, DB paths or service environment inherited.
set +e
env -i ./target/release/lock_probe > probe.log 2>&1
result=$?
set -e
test "$result" -eq 2
grep -Fx 'usage: lock_probe <lock-path>' probe.log
printf 'verified release %s; current unchanged; no services started\\n' {shlex.quote(commit)}
'''


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('build_dir')
    parser.add_argument('--check-only', action='store_true', help='validate/package locally; no SSH')
    parser.add_argument(
        '--repo',
        default=None,
        help='Git repository path for main reachability verification (defaults to this repository)',
    )
    parser.add_argument(
        '--main-ref',
        default=DEFAULT_MAIN_REF,
        help=f'Git ref that must contain the release commit (default: {DEFAULT_MAIN_REF})',
    )
    args = parser.parse_args()
    try:
        archive, commit = prepare(args.build_dir)
        verify_on_main(commit, repo_dir=args.repo, main_ref=args.main_ref)
        host = resolve_host(os.environ.get('POLYCOPY_DEPLOY_HOST'))
    except ValueError as exc:
        print(f'error: {exc}', file=sys.stderr)
        raise SystemExit(2) from exc
    if args.check_only:
        print(f'local package verified: {commit}; Linux execution not tested')
        return
    subprocess.run(['ssh', '-o', 'BatchMode=yes', '-o', 'StrictHostKeyChecking=yes',
                    '-o', 'ConnectTimeout=15', host, remote_command(commit)],
                   input=archive, check=True)


if __name__ == '__main__':
    main()
