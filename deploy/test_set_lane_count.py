"""Offline operator tests; never access the production host."""

import fcntl
import resource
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
        Path(str(self.database) + ".lock").touch()
        with sqlite3.connect(self.database) as db:
            for migration in sorted((ROOT / "migrations").glob("*.sql")):
                db.executescript(migration.read_text())
            db.execute("INSERT INTO execution_schedule VALUES (1,1,'hash_mod_lane_count',1,'old')")
            db.execute("INSERT INTO accounts (id,label,signing_address,signature_type) VALUES (1,'test','synthetic-signer','eoa')")
            db.execute("INSERT INTO leader_config (id,label) VALUES (2,'synthetic-leader')")
            db.execute("INSERT INTO leader_events (id,canonical_event_key,leader_id,condition_id,token_id,outcome_index,side,size,price,occurred_at,observed_at) VALUES (1,'synthetic-event',2,'synthetic-condition','1001',0,'BUY','10','0.5','2026-01-01T00:00:00Z','2026-01-01T00:00:01Z')")
            db.execute("INSERT INTO copy_intents (id,event_id,account_id,leader_id,token_id,side,config_snapshot_json,config_snapshot_hash,shard_scheme_version,lane_count,shard_id,status) VALUES (1,1,1,2,'1001','BUY','{}','synthetic-policy',1,1,0,'completed')")

    def run_operator(self, expected="1", lanes="3", database=None, file_size_limit=None):
        return subprocess.run(
            [sys.executable, str(ROOT / "deploy/set_lane_count.py"),
             "--database", str(database or self.database), "--backup", str(self.backup),
             "--expected-lanes", expected, "--lanes", lanes],
            capture_output=True, text=True, timeout=10,
            preexec_fn=(lambda: resource.setrlimit(resource.RLIMIT_FSIZE,
                        (file_size_limit, file_size_limit))) if file_size_limit else None,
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

    def assert_refused_without_changes(self):
        before = self.rows(self.database, "execution_schedule")
        result = self.run_operator()
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn("lane change refused", result.stderr)
        self.assertEqual(self.rows(self.database, "execution_schedule"), before)
        self.assertFalse(self.backup.exists())

    def test_running_engine_lock_refuses_the_change(self):
        with open(str(self.database) + ".lock", "r+b") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            self.assert_refused_without_changes()

    def test_every_nonterminal_intent_blocks_a_schedule_change(self):
        for status in ("pending", "in_progress", "needs_reconcile"):
            with self.subTest(status=status):
                with sqlite3.connect(self.database) as db:
                    db.execute("UPDATE copy_intents SET status=?", (status,))
                self.assert_refused_without_changes()

    def test_an_unfinished_attempt_blocks_even_when_its_intent_looks_terminal(self):
        with sqlite3.connect(self.database) as db:
            db.execute("INSERT INTO order_attempts (id,intent_id,attempt_number,envelope_json,status,requested_qty) VALUES (1,1,1,'{}','prepared','10')")
        for status in ("prepared", "submitting", "uncertain", "accepted", "error"):
            with self.subTest(status=status):
                with sqlite3.connect(self.database) as db:
                    db.execute("UPDATE order_attempts SET status=?", (status,))
                self.assert_refused_without_changes()

    def test_queued_events_block_the_change(self):
        with sqlite3.connect(self.database) as db:
            db.execute("INSERT INTO leader_event_execution_queue VALUES (1,1)")
        self.assert_refused_without_changes()

    def test_open_reconciliation_blocks_the_change(self):
        with sqlite3.connect(self.database) as db:
            db.execute("INSERT INTO reconciliation_cases (account_id,token_id,case_type,detail) VALUES (1,'1001','unknown_submission','synthetic-case')")
        self.assert_refused_without_changes()

    def test_a_paused_fuse_is_preserved_and_blocks_activation(self):
        with sqlite3.connect(self.database) as db:
            db.execute("INSERT INTO persistent_execution_fuse (account_id,paused_at,reason,actor_source) VALUES (1,'2026-01-01T00:00:00Z','synthetic-pause','operator')")
        self.assert_refused_without_changes()
        self.assertEqual(len(self.rows(self.database, "persistent_execution_fuse")), 1)

    def test_stale_expected_schedule_is_refused(self):
        with sqlite3.connect(self.database) as db:
            db.execute("UPDATE execution_schedule SET lane_count=2")
        self.assert_refused_without_changes()

    def test_failed_schedule_write_rolls_back_and_keeps_the_backup(self):
        with sqlite3.connect(self.database) as db:
            db.execute("CREATE TRIGGER fail_change AFTER UPDATE ON execution_schedule BEGIN SELECT RAISE(ABORT,'synthetic-write-failure'); END")
        result = self.run_operator()
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(self.rows(self.database, "execution_schedule")[0][3], 1)
        self.assertEqual(self.rows(self.backup, "execution_schedule")[0][3], 1)

    def test_existing_backup_is_never_overwritten(self):
        self.backup.write_text("synthetic-existing-backup")
        result = self.run_operator()
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(self.backup.read_text(), "synthetic-existing-backup")
        self.assertEqual(self.rows(self.database, "execution_schedule")[0][3], 1)

    def test_operator_does_not_create_a_missing_database(self):
        self.database.unlink()
        result = self.run_operator()
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse(self.database.exists())
        self.assertFalse(self.backup.exists())

    def test_replay_with_the_old_expected_count_cannot_repeat_the_write(self):
        self.assertEqual(self.run_operator().returncode, 0)
        original = self.rows(self.database, "execution_schedule")
        result = self.run_operator()
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(self.rows(self.database, "execution_schedule"), original)

    def test_symlink_database_uses_the_same_input_path_lock_as_the_engine(self):
        alias = self.database.with_name("alias.sqlite")
        alias.symlink_to(self.database)
        with open(str(alias) + ".lock", "w+b") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            result = self.run_operator(database=alias)
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertEqual(self.rows(self.database, "execution_schedule")[0][3], 1)
        self.assertFalse(self.backup.exists())

    def test_wal_backup_and_change_leave_all_financial_tables_untouched(self):
        with sqlite3.connect(self.database) as writer:
            writer.execute("PRAGMA journal_mode=WAL")
            writer.execute("INSERT INTO order_attempts (id,intent_id,attempt_number,envelope_json,status,requested_qty,filled_qty,accounted_filled_qty,receipt_json) VALUES (1,1,1,'{}','finalized','10','4','4','{\"synthetic\":true}')")
            writer.execute("INSERT INTO position_lots (account_id,leader_id,token_id,qty) VALUES (1,2,'1001','4')")
            writer.execute("INSERT INTO persistent_budget_reservations (order_attempt_id,account_id,amount_usdc,reserved_at) VALUES (1,1,'2.04','2026-01-01T00:00:00Z')")
            writer.execute("UPDATE copy_intents SET status='partially_filled'")
            writer.commit()
            tables = [r[0] for r in writer.execute("SELECT name FROM sqlite_master WHERE type='table' AND name != 'execution_schedule'")]
            before = {t: self.rows(self.database, t) for t in tables}
            self.assertTrue(Path(str(self.database) + "-wal").stat().st_size > 0)
            result = self.run_operator()
            self.assertEqual(result.returncode, 0, result.stderr)
            for table in tables:
                with self.subTest(table=table):
                    self.assertEqual(self.rows(self.database, table), before[table])
                    self.assertEqual(self.rows(self.backup, table), before[table])

    def test_failed_backup_does_not_publish_a_recovery_file(self):
        before = self.rows(self.database, "execution_schedule")
        result = self.run_operator(file_size_limit=1024)
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(self.rows(self.database, "execution_schedule"), before)
        self.assertFalse(self.backup.exists())
        self.assertIn("backup", result.stderr)

    def test_zero_negative_and_overflow_counts_are_rejected_before_writing(self):
        for expected, lanes in (("1", "0"), ("1", "-1"), ("1", "4294967296"),
                                ("4294967296", "3")):
            with self.subTest(expected=expected, lanes=lanes):
                result = self.run_operator(expected=expected, lanes=lanes)
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(self.rows(self.database, "execution_schedule")[0][3], 1)
                self.assertFalse(self.backup.exists())


if __name__ == "__main__":
    unittest.main()
