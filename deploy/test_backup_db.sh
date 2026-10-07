#!/usr/bin/env bash
# Offline check of the program deploy/backup-db.sh runs on the host: success,
# a missing source, and a corrupt source must each behave as documented.
# Uses a scratch directory only; never contacts the host.

set -Eeuo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
scratch="$(mktemp -d)"
trap 'rm -rf "$scratch"' EXIT

program="$(sed -n "/^read -r -d '' backup_program <<'PY'/,/^PY\$/p" "$here/backup-db.sh" | sed '1d;$d')"
[[ -n "$program" ]] || { echo "could not extract the backup program" >&2; exit 1; }

python3 - "$scratch/source.sqlite" <<'PY'
import sqlite3, sys
db = sqlite3.connect(sys.argv[1])
db.execute("PRAGMA journal_mode=WAL")
db.execute("CREATE TABLE _sqlx_migrations (version INTEGER)")
db.execute("INSERT INTO _sqlx_migrations VALUES (20), (21)")
db.commit()
db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
db.close()
PY
# Linux removes -wal/-shm when the last connection closes cleanly; macOS's
# system SQLite keeps them. Reproduce the server's state.
rm -f "$scratch/source.sqlite-wal" "$scratch/source.sqlite-shm"

# Engine stopped: no -wal/-shm on disk.
out="$(python3 - "$scratch/source.sqlite" "$scratch/backups" pre-test <<<"$program")"
[[ "$out" == "backup ok: $scratch/backups/polycopy-"*"-pre-test.sqlite size="*" schema_version=21 mode=0o600" ]] \
    || { echo "unexpected success output: $out" >&2; exit 1; }
[[ ! -e "$scratch/source.sqlite-wal" && ! -e "$scratch/source.sqlite-shm" ]] \
    || { echo "backup created WAL files next to the source" >&2; exit 1; }

# Engine running: a writer holds the database open with an uncheckpointed
# row in the WAL; the copy must include it.
sleep 1  # distinct timestamped file name
python3 - "$scratch/source.sqlite" "$scratch/backups" "$program" <<'PY'
import sqlite3, subprocess, sys
source, backups, program = sys.argv[1:]
writer = sqlite3.connect(source)
writer.execute("PRAGMA wal_autocheckpoint=0")
writer.execute("INSERT INTO _sqlx_migrations VALUES (22)")
writer.commit()
out = subprocess.run([sys.executable, "-", source, backups, "live"], input=program,
                     capture_output=True, text=True)
assert out.returncode == 0, out.stderr
assert "schema_version=22" in out.stdout, out.stdout
writer.close()
PY
[[ "$(stat -f '%Lp' "$scratch/backups" 2>/dev/null || stat -c '%a' "$scratch/backups")" == "700" ]] \
    || { echo "backup directory is not 0700" >&2; exit 1; }

if python3 - "$scratch/missing.sqlite" "$scratch/backups" <<<"$program" 2>"$scratch/err"; then
    echo "a missing source must fail" >&2; exit 1
fi
grep -q "^backup failed: database not found" "$scratch/err" || { cat "$scratch/err" >&2; exit 1; }

printf 'not a database' >"$scratch/corrupt.sqlite"
before="$(ls "$scratch/backups" | wc -l)"
if python3 - "$scratch/corrupt.sqlite" "$scratch/backups" corrupt <<<"$program" 2>"$scratch/err"; then
    echo "a corrupt source must fail" >&2; exit 1
fi
grep -q "^backup failed: .*not a database" "$scratch/err" || { cat "$scratch/err" >&2; exit 1; }
[[ "$(ls "$scratch/backups" | wc -l)" == "$before" ]] || { echo "a failed backup left a file" >&2; exit 1; }

echo "backup-db program: 4 cases ok"
