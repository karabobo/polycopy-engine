#!/usr/bin/env bash
# Make one SQLite-consistent, root-only copy-engine backup on the designated
# host. It does not stop a service or alter the source database.
#
# Usage: deploy/backup-db.sh [label]
#   label  optional, [a-z0-9-]{1,40}; appended to the file name, e.g.
#          polycopy-20261103-20261105T153146Z-pre-0042.sqlite
#
# The database is the one the engine actually uses: POLYCOPY_DB_PATH from the
# host's public engine environment, read on the host at backup time. A ledger
# rotation therefore needs no script change, and an archived ledger is never
# copied by mistake. The backup file name starts with that database's stem.
#
# The SSH target is the fixed alias below; define it in ~/.ssh/config (host,
# user and key) as described in docs/OPERATIONS.md "Backups".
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

readonly environment_file="/etc/polycopy-engine/persistent-public.env"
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

environment, directory = sys.argv[1], sys.argv[2]
label = sys.argv[3] if len(sys.argv) > 3 else ""


def fail(message):
    print(f"backup failed: {message}", file=sys.stderr)
    sys.exit(1)


def database_from(environment):
    # systemd EnvironmentFile syntax as used by this deployment: one
    # KEY=VALUE per line, optional surrounding quotes, # comments.
    try:
        with open(environment, encoding="utf-8") as handle:
            lines = handle.read().splitlines()
    except OSError as error:
        fail(f"cannot read engine environment {environment}: {error}")
    values = []
    for line in lines:
        line = line.strip()
        if line.startswith("export "):
            line = line[len("export "):].lstrip()
        key, sep, value = line.partition("=")
        if sep and key.strip() == "POLYCOPY_DB_PATH":
            value = value.strip()
            if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
                value = value[1:-1]
            values.append(value)
    if len(values) != 1:
        fail(f"{environment} must set POLYCOPY_DB_PATH exactly once (found {len(values)})")
    if not os.path.isabs(values[0]):
        fail(f"POLYCOPY_DB_PATH must be an absolute path, got {values[0]!r}")
    return values[0]


source = database_from(environment)
if not os.path.isfile(source):
    fail(f"database not found at {source}")
os.umask(0o077)
os.makedirs(directory, mode=0o700, exist_ok=True)
os.chmod(directory, 0o700)
stamp = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
stem = os.path.splitext(os.path.basename(source))[0]
target = os.path.join(directory, f"{stem}-{stamp}{'-' + label if label else ''}.sqlite")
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
print(f"backup ok: {target} source={source} size={os.path.getsize(target)} schema_version={version} mode={mode}")
PY

remote_args=(python3 - "$environment_file" "$backup_dir")
if [[ -n "$label" ]]; then
    remote_args+=("$label")
fi

if ! "${ssh_args[@]}" "${remote_args[@]}" <<<"$backup_program"; then
    echo "backup-db: no backup was made (see the reason above)" >&2
    exit 1
fi
