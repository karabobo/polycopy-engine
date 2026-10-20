#!/usr/bin/env python3
"""Offline schedule operator. Stop the engine first; never submits orders."""

import argparse
import fcntl
import json
import os
import sqlite3
import tempfile
from contextlib import closing
from pathlib import Path


def checked_backup(database: Path, target: Path) -> None:
    # Publish only a complete, synced snapshot. link() is atomic/no-overwrite;
    # both paths are inside the operator-selected private backup directory.
    fd, temporary = tempfile.mkstemp(prefix=".lane-backup-", dir=target.parent)
    try:
        with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True)) as source:
            with closing(sqlite3.connect(temporary)) as backup:
                source.backup(backup)
                backup.execute("PRAGMA journal_mode=DELETE")
                if backup.execute("PRAGMA integrity_check").fetchone()[0] != "ok":
                    raise ValueError("integrity check failed")
        os.fsync(fd)
        os.link(temporary, target)
        directory_fd = os.open(target.parent, os.O_RDONLY)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
    except (OSError, sqlite3.Error, ValueError) as error:
        raise ValueError(f"backup failed; schedule unchanged: {error}") from error
    finally:
        os.close(fd)
        os.unlink(temporary)


def require_drained(db: sqlite3.Connection) -> None:
    checks = (
        ("nonterminal intents", "SELECT COUNT(*) FROM copy_intents WHERE status NOT IN ('completed','rejected','cancelled','dead_letter','partially_filled')"),
        ("unfinished attempts", "SELECT COUNT(*) FROM order_attempts WHERE status NOT IN ('finalized','rejected')"),
        ("queued events", "SELECT COUNT(*) FROM leader_event_execution_queue"),
        ("open reconciliation cases", "SELECT COUNT(*) FROM reconciliation_cases WHERE resolved_at IS NULL"),
        ("paused fuse", "SELECT COUNT(*) FROM persistent_execution_fuse"),
    )
    for label, query in checks:
        if db.execute(query).fetchone()[0]:
            raise ValueError(f"{label} remain; drain or reconcile before changing lanes")


def change_lanes(database: Path, backup: Path, expected: int, lanes: int) -> None:
    with closing(sqlite3.connect(database.as_uri() + "?mode=rw", uri=True,
                                isolation_level=None, timeout=5)) as db:
        db.execute("BEGIN IMMEDIATE")
        try:
            row = db.execute("SELECT shard_scheme_version,shard_algorithm,lane_count FROM execution_schedule WHERE id=1").fetchone()
            if row != (1, "hash_mod_lane_count", expected):
                raise ValueError("schedule differs from the expected version, algorithm or lane count")
            require_drained(db)
            checked_backup(database, backup)
            db.execute("UPDATE execution_schedule SET lane_count=?, updated_at=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE id=1", (lanes,))
            db.execute("COMMIT")
        except BaseException:
            if db.in_transaction:
                db.execute("ROLLBACK")
            raise
    print(json.dumps({"previous_lanes": expected, "lane_count": lanes,
                      "backup": str(backup), "restart_required": True}))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", type=Path, required=True)
    parser.add_argument("--backup", type=Path, required=True)
    parser.add_argument("--expected-lanes", type=int, required=True)
    parser.add_argument("--lanes", type=int, required=True)
    args = parser.parse_args()
    if not all(1 <= count <= 4294967295 for count in (args.lanes, args.expected_lanes)):
        parser.error("lane counts must be positive u32 values")
    try:
        # Match EngineLock's .sqlite.lock, held for the engine's full lifetime.
        # Require its existing file: a mistyped path must never create a DB/lock.
        # Do not resolve symlinks: Rust appends .lock to the configured path,
        # not to its realpath. A file alias must use that same alias's lock.
        database = args.database.absolute()
        with open(str(database) + ".lock", "r+b") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            change_lanes(database, args.backup.resolve(),
                         args.expected_lanes, args.lanes)
    except (OSError, sqlite3.Error, ValueError) as error:
        parser.exit(1, f"lane change refused: {error}\n")


if __name__ == "__main__":
    main()
