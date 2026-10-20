"""Offline operator tests; never access the production host."""

import fcntl
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


class LaneScheduleChange(unittest.TestCase):
    def setUp(self):
        self.scratch = tempfile.TemporaryDirectory()
        self.addCleanup(self.scratch.cleanup)
        self.database = Path(self.scratch.name) / "engine.sqlite"
        self.backup = Path(self.scratch.name) / "before.sqlite"
        with sqlite3.connect(self.database) as db:
            for migration in sorted((ROOT / "migrations").glob("*.sql")):
                db.executescript(migration.read_text())
            db.execute("INSERT INTO execution_schedule VALUES (1,1,'hash_mod_lane_count',1,'old')")
            db.execute("INSERT INTO accounts (id,label,signing_address,signature_type) VALUES (1,'test','synthetic-signer','eoa')")
            db.execute("INSERT INTO leader_config (id,label) VALUES (2,'synthetic-leader')")
            db.execute("INSERT INTO leader_events (id,canonical_event_key,leader_id,condition_id,token_id,outcome_index,side,size,price,occurred_at,observed_at) VALUES (1,'synthetic-event',2,'synthetic-condition','1001',0,'BUY','10','0.5','2026-01-01T00:00:00Z','2026-01-01T00:00:01Z')")
            db.execute("INSERT INTO copy_intents (id,event_id,account_id,leader_id,token_id,side,config_snapshot_json,config_snapshot_hash,shard_scheme_version,lane_count,shard_id,status) VALUES (1,1,1,2,'1001','BUY','{}','synthetic-policy',1,1,0,'completed')")

    def run_operator(self, expected="1", lanes="3"):
        return subprocess.run(
            [sys.executable, str(ROOT / "deploy/set_lane_count.py"),
             "--database", str(self.database), "--backup", str(self.backup),
             "--expected-lanes", expected, "--lanes", lanes],
            capture_output=True, text=True, timeout=10,
        )

    def rows(self, database, table):
        with sqlite3.connect(database) as db:
            return db.execute(f'SELECT * FROM "{table}" ORDER BY rowid').fetchall()

    def test_three_lanes_change_only_the_schedule_and_preserve_a_private_backup(self):
        old_intents = self.rows(self.database, "copy_intents")
        result = self.run_operator()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.rows(self.database, "execution_schedule")[0][1:4],
                         (1, "hash_mod_lane_count", 3))
        self.assertEqual(self.rows(self.backup, "execution_schedule")[0][3], 1)
        self.assertEqual(self.rows(self.database, "copy_intents"), old_intents)
        self.assertEqual(self.rows(self.backup, "copy_intents"), old_intents)
        self.assertEqual(self.backup.stat().st_mode & 0o777, 0o600)
        with sqlite3.connect(self.backup) as db:
            self.assertEqual(db.execute("PRAGMA integrity_check").fetchone()[0], "ok")


if __name__ == "__main__":
    unittest.main()
