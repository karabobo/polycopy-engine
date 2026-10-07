#!/usr/bin/env bash
# Make one SQLite-consistent, root-only copy-engine backup on the designated
# host. It does not stop a service or alter the source database.
#
# Usage: deploy/backup-db.sh [label]
#   label  optional, [a-z0-9-]{1,40}; appended to the file name, e.g.
#          polycopy-20261008T020000Z-pre-0022.sqlite
#
# The host has python3 but no sqlite3 CLI, so the copy uses Python's
# sqlite3 online-backup API (a consistent snapshot even while the engine
# writes; the source is opened read-only). Every failure prints a reason and
# exits non-zero; a half-written copy is removed.

set -Eeuo pipefail

readonly approved_host="aliyun-8-220-180-39"
host="${POLYCOPY_DEPLOY_HOST:-$approved_host}"
if [[ "$host" != "$approved_host" ]]; then
    echo "POLYCOPY_DEPLOY_HOST must remain $approved_host" >&2
    exit 2
fi

label="${1:-}"
if [[ -n "$label" && ! "$label" =~ ^[a-z0-9-]{1,40}$ ]]; then
    echo "label must match [a-z0-9-]{1,40}" >&2
    exit 2
fi

readonly database_path="/var/lib/polycopy-engine/polycopy.sqlite"
readonly backup_dir="/var/lib/polycopy-engine/backups"

ssh_args=(
    ssh
    -o BatchMode=yes
    -o PasswordAuthentication=no
    -o KbdInteractiveAuthentication=no
    -o StrictHostKeyChecking=yes
    -o ConnectTimeout=15
    "$host"
)

# Runs on the host as `python3 - <database> <backup-dir> [label]`. Kept free
# of host-specific paths so it can be exercised locally against a scratch
# database (see deploy/test_backup_db.sh).
read -r -d '' backup_program <<'PY' || true
import datetime, os, sqlite3, sys

source, directory = sys.argv[1], sys.argv[2]
label = sys.argv[3] if len(sys.argv) > 3 else ""


def fail(message):
    print(f"backup failed: {message}", file=sys.stderr)
    sys.exit(1)


if not os.path.isfile(source):
    fail(f"database not found at {source}")
os.umask(0o077)
os.makedirs(directory, mode=0o700, exist_ok=True)
os.chmod(directory, 0o700)
stamp = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
target = os.path.join(directory, f"polycopy-{stamp}{'-' + label if label else ''}.sqlite")
if os.path.exists(target):
    fail(f"{target} already exists")

try:
    # Read-only needs the WAL index (-shm), which only exists while some
    # connection is open. With no -wal file every committed page is already
    # in the main file, so it can be read as immutable instead; never open
    # the source read-write (that could checkpoint or create files).
    if os.path.exists(source + "-wal"):
        src = sqlite3.connect(f"file:{source}?mode=ro", uri=True)
    else:
        src = sqlite3.connect(f"file:{source}?mode=ro&immutable=1", uri=True)
    dst = sqlite3.connect(target)
    src.backup(dst)
    # The copy inherits WAL mode from the page header; make it a standalone
    # rollback-journal file so any tool can open it read-only later.
    dst.execute("PRAGMA journal_mode=DELETE")
    dst.close()
    src.close()
    check = sqlite3.connect(f"file:{target}?mode=ro", uri=True)
    integrity = check.execute("PRAGMA integrity_check").fetchone()[0]
    version = check.execute("SELECT MAX(version) FROM _sqlx_migrations").fetchone()[0]
    check.close()
except Exception as error:  # any partial copy is worse than none
    if os.path.exists(target):
        os.remove(target)
    fail(f"{type(error).__name__}: {error}")

if integrity != "ok":
    os.remove(target)
    fail(f"integrity_check returned {integrity!r}")
mode = oct(os.stat(target).st_mode & 0o777)
print(f"backup ok: {target} size={os.path.getsize(target)} schema_version={version} mode={mode}")
PY

remote_args=(python3 - "$database_path" "$backup_dir")
if [[ -n "$label" ]]; then
    remote_args+=("$label")
fi

if ! "${ssh_args[@]}" "${remote_args[@]}" <<<"$backup_program"; then
    echo "backup-db: no backup was made (see the reason above)" >&2
    exit 1
fi
