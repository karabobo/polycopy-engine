"""Offline unit tests for tools/audit_pnl_health.py using synthetic SQLite & mocked HTTP."""

from __future__ import annotations

from decimal import Decimal
import io
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch
import urllib.error

import audit_pnl_health as audit

SYNTH_ACCOUNT = "0x" + "1" * 40
SYNTH_LEADER_ADDR = "0x" + "2" * 40
CID_WIN = "0x" + "a" * 64
CID_LOSE = "0x" + "b" * 64
CID_OPEN = "0x" + "c" * 64
CID_SOLD = "0x" + "d" * 64
CID_UNFILLED = "0x" + "e" * 64
CID_FAILED = "0x" + "f" * 64


def create_synthetic_ledger(path: str) -> None:
    conn = sqlite3.connect(path)
    conn.executescript(
        """
        CREATE TABLE _sqlx_migrations (version INTEGER PRIMARY KEY);
        INSERT INTO _sqlx_migrations VALUES (48);

        CREATE TABLE accounts (
            id INTEGER PRIMARY KEY,
            label TEXT NOT NULL,
            signature_type TEXT NOT NULL,
            funder_address TEXT NOT NULL,
            execution_strategy TEXT
        );
        INSERT INTO accounts VALUES (1, 'synth-acct', 'proxy', '""" + SYNTH_ACCOUNT + """', 'post_only_gtd_v1');

        CREATE TABLE venue_cash_cache_state (
            account_id INTEGER PRIMARY KEY,
            observed_balance TEXT,
            observed_allowance TEXT,
            observed_issued_at_ms INTEGER,
            last_failure_reason TEXT,
            last_failure_at_ms INTEGER
        );
        INSERT INTO venue_cash_cache_state VALUES (1, '500.25', '999999', 1700000000000, NULL, NULL);

        CREATE TABLE reconciliation_cases (
            id INTEGER PRIMARY KEY,
            case_type TEXT,
            intent_id INTEGER,
            detail TEXT,
            opened_at TEXT,
            resolved_at TEXT
        );

        CREATE TABLE persistent_execution_fuse (
            account_id INTEGER PRIMARY KEY,
            reason TEXT,
            paused_at TEXT
        );

        CREATE TABLE leader_config (
            id INTEGER PRIMARY KEY,
            label TEXT NOT NULL,
            enabled INTEGER NOT NULL,
            activation_at TEXT
        );
        INSERT INTO leader_config VALUES (1, 'alpha-leader', 1, '2026-11-01T00:00:00Z');
        INSERT INTO leader_config VALUES (2, 'beta-leader', 0, '2026-11-01T00:00:00Z');

        CREATE TABLE leader_wallet_aliases (
            id INTEGER PRIMARY KEY,
            leader_id INTEGER NOT NULL,
            address TEXT NOT NULL,
            enabled INTEGER NOT NULL
        );
        INSERT INTO leader_wallet_aliases VALUES (1, 1, '""" + SYNTH_LEADER_ADDR + """', 1);

        CREATE TABLE leader_policy (
            leader_id INTEGER PRIMARY KEY,
            execution_strategy TEXT,
            max_order_shares TEXT,
            max_order_notional TEXT
        );
        INSERT INTO leader_policy VALUES (1, NULL, '100', '100');
        INSERT INTO leader_policy VALUES (2, 'fak_first_v1', NULL, '5');

        CREATE TABLE leader_events (
            id INTEGER PRIMARY KEY,
            leader_id INTEGER NOT NULL,
            side TEXT NOT NULL,
            price TEXT NOT NULL,
            size TEXT NOT NULL,
            occurred_at TEXT NOT NULL,
            condition_id TEXT NOT NULL,
            token_id TEXT NOT NULL
        );

        CREATE TABLE copy_intents (
            id INTEGER PRIMARY KEY,
            account_id INTEGER NOT NULL,
            event_id INTEGER NOT NULL,
            token_id TEXT NOT NULL,
            status TEXT NOT NULL,
            rejection_reason TEXT,
            planned_price TEXT,
            created_at TEXT NOT NULL
        );

        CREATE TABLE order_attempts (
            id INTEGER PRIMARY KEY,
            intent_id INTEGER NOT NULL,
            status TEXT NOT NULL,
            accounted_filled_qty TEXT NOT NULL,
            receipt_json TEXT,
            envelope_json TEXT,
            created_at TEXT NOT NULL
        );

        CREATE TABLE venue_cash_receipt_watermarks (
            attempt_id INTEGER PRIMARY KEY,
            principal TEXT NOT NULL,
            fee TEXT NOT NULL
        );

        CREATE TABLE user_trade_members (
            attempt_id INTEGER NOT NULL,
            trade_id TEXT NOT NULL,
            identity_json TEXT NOT NULL,
            confirmed INTEGER NOT NULL
        );

        CREATE TABLE position_lots (
            account_id INTEGER NOT NULL,
            leader_id INTEGER NOT NULL,
            token_id TEXT NOT NULL,
            qty TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );
        """
    )

    # 1) alpha-leader BUY token_win @ leader 0.30, filled 100 sh for $31.00 (watermark, +$1 slip) -> resolves WIN ($100)
    # 2) alpha-leader BUY token_lose @ leader 0.60, filled 100 sh for $60.00 (watermark) -> resolves LOSE ($0)
    # 3) alpha-leader BUY token_open @ leader 0.40, filled 50 sh for $20.00 (watermark) -> live open @ 0.50 ($25)
    # 4) alpha-leader BUY token_unfilled @ leader 0.55 -> UNFILLED_GTD -> resolves LOSE ($0)
    # 5) alpha-leader BUY token_failed @ leader 0.70, filled 10 sh for $7.00 -> CLOB lookup fails (unknown!)
    # 6) beta-leader BUY + SELL token_sold -> bought 20 sh @ 0.50 ($10 + $0.20 fee), sold 20 sh @ 0.60 ($12 via confirmed_members)
    events = [
        (1, 1, "BUY", "0.30", "8000", "2026-11-15T10:00:00Z", CID_WIN, "tok-win"),
        (2, 1, "BUY", "0.60", "5000", "2026-11-16T10:00:00Z", CID_LOSE, "tok-lose"),
        (3, 1, "BUY", "0.40", "6000", "2026-11-17T10:00:00Z", CID_OPEN, "tok-open"),
        (4, 1, "BUY", "0.55", "4000", "2026-11-18T10:00:00Z", CID_UNFILLED, "tok-unfilled"),
        (5, 1, "BUY", "0.70", "4000", "2026-11-19T10:00:00Z", CID_FAILED, "tok-failed"),
        (6, 2, "BUY", "0.50", "500", "2026-11-15T11:00:00Z", CID_SOLD, "tok-sold"),
        (7, 2, "SELL", "0.60", "500", "2026-11-15T12:00:00Z", CID_SOLD, "tok-sold"),
    ]
    conn.executemany("INSERT INTO leader_events VALUES (?,?,?,?,?,?,?,?)", events)

    intents = [
        (1, 1, 1, "tok-win", "completed", None, "0.31", "2026-11-15T10:00:01Z"),
        (2, 1, 2, "tok-lose", "completed", None, "0.60", "2026-11-16T10:00:01Z"),
        (3, 1, 3, "tok-open", "completed", None, "0.40", "2026-11-17T10:00:01Z"),
        (4, 1, 4, "tok-unfilled", "cancelled", "post-only GTD expired or cancelled without a fill", "0.55", "2026-11-18T10:00:01Z"),
        (5, 1, 5, "tok-failed", "completed", None, "0.70", "2026-11-19T10:00:01Z"),
        (6, 1, 6, "tok-sold", "completed", None, "0.50", "2026-11-15T11:00:01Z"),
        (7, 1, 7, "tok-sold", "completed", None, "0.60", "2026-11-15T12:00:01Z"),
    ]
    conn.executemany("INSERT INTO copy_intents VALUES (?,?,?,?,?,?,?,?)", intents)

    attempts = [
        (10, 1, "finalized", "100", "{}", json.dumps({"order_type": "GTD", "price": "0.31"}), "2026-11-15T10:00:02Z"),
        (11, 2, "finalized", "100", "{}", json.dumps({"order_type": "GTD", "price": "0.60"}), "2026-11-16T10:00:02Z"),
        (12, 3, "finalized", "50", "{}", json.dumps({"order_type": "GTD", "price": "0.40"}), "2026-11-17T10:00:02Z"),
        (13, 4, "finalized", "0", "{}", json.dumps({"order_type": "GTD", "price": "0.55"}), "2026-11-18T10:00:02Z"),
        (14, 5, "finalized", "10", "{}", json.dumps({"order_type": "GTD", "price": "0.70"}), "2026-11-19T10:00:02Z"),
        (15, 6, "finalized", "20", "{}", json.dumps({"order_type": "FAK", "price": "0.50"}), "2026-11-15T11:00:02Z"),
        (16, 7, "finalized", "20", "{}", json.dumps({"order_type": "FAK", "price": "0.60"}), "2026-11-15T12:00:02Z"),
    ]
    conn.executemany("INSERT INTO order_attempts VALUES (?,?,?,?,?,?,?)", attempts)

    watermarks = [
        (10, "31.00", "0"),
        (11, "60.00", "0"),
        (12, "20.00", "0"),
        (14, "7.00", "0"),
        (15, "10.00", "0.20"),
    ]
    conn.executemany("INSERT INTO venue_cash_receipt_watermarks VALUES (?,?,?)", watermarks)

    conn.execute(
        "INSERT INTO user_trade_members VALUES (?,?,?,?)",
        (16, "t-16", json.dumps(["0xord", CID_SOLD, "tok-sold", "SELL", "0.60", "20"]), 1),
    )

    lots = [
        (1, 1, "tok-win", "100", "2026-11-15T10:01:00Z"),
        (1, 1, "tok-lose", "100", "2026-11-16T10:01:00Z"),
        (1, 1, "tok-open", "50", "2026-11-17T10:01:00Z"),
    ]
    conn.executemany("INSERT INTO position_lots VALUES (?,?,?,?,?)", lots)
    conn.commit()
    conn.close()


class AuditPnlHealthTests(unittest.TestCase):
    def setUp(self):
        self.tmpdir = tempfile.TemporaryDirectory()
        self.db_path = os.path.join(self.tmpdir.name, "ledger.sqlite")
        create_synthetic_ledger(self.db_path)

    def tearDown(self):
        self.tmpdir.cleanup()

    def test_parse_env_db_path_strict(self):
        env_file = Path(self.tmpdir.name) / "public.env"
        env_file.write_text('# comment\nexport POLYCOPY_DB_PATH="/var/lib/a.sqlite"\n', encoding="utf-8")
        self.assertEqual(audit.parse_env_db_path(str(env_file)), "/var/lib/a.sqlite")

        env_file.write_text("POLYCOPY_DB_PATH=relative.sqlite\n", encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "absolute"):
            audit.parse_env_db_path(str(env_file))

        env_file.write_text("POLYCOPY_DB_PATH=/a.sqlite\nPOLYCOPY_DB_PATH=/b.sqlite\n", encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "found 2"):
            audit.parse_env_db_path(str(env_file))

    def test_open_readonly_refuses_writes(self):
        conn = audit.open_readonly_db(self.db_path)
        try:
            with self.assertRaises(sqlite3.OperationalError):
                conn.execute("DELETE FROM accounts")
        finally:
            conn.close()

    def test_mask_address(self):
        self.assertEqual(audit.mask_address(SYNTH_ACCOUNT), "0x1111...1111")
        self.assertEqual(audit.mask_address(SYNTH_ACCOUNT, show_full=True), SYNTH_ACCOUNT)

    def test_ledger_audit_exact_decimal_math_and_unknown_preservation(self):
        def mock_fetch(url: str):
            if CID_WIN in url:
                return {
                    "closed": True,
                    "question": "Win Q",
                    "tokens": [
                        {"token_id": "tok-win", "outcome": "Yes", "price": "1", "winner": True},
                        {"token_id": "tok-win-opp", "outcome": "No", "price": "0", "winner": False},
                    ],
                }
            if CID_LOSE in url:
                return {
                    "closed": True,
                    "question": "Lose Q",
                    "tokens": [
                        {"token_id": "tok-lose", "outcome": "Yes", "price": "0", "winner": False},
                        {"token_id": "tok-lose-opp", "outcome": "No", "price": "1", "winner": True},
                    ],
                }
            if CID_OPEN in url:
                return {
                    "closed": False,
                    "question": "Open Q",
                    "tokens": [
                        {"token_id": "tok-open", "outcome": "Yes", "price": "0.50", "winner": False},
                        {"token_id": "tok-open-opp", "outcome": "No", "price": "0.50", "winner": False},
                    ],
                }
            if CID_SOLD in url:
                return {
                    "closed": True,
                    "question": "Sold Q",
                    "tokens": [
                        {"token_id": "tok-sold", "outcome": "Yes", "price": "1", "winner": True},
                        {"token_id": "tok-sold-opp", "outcome": "No", "price": "0", "winner": False},
                    ],
                }
            if CID_UNFILLED in url:
                return {
                    "closed": True,
                    "question": "Unfilled Q",
                    "tokens": [
                        {"token_id": "tok-unfilled", "outcome": "Yes", "price": "0", "winner": False},
                        {"token_id": "tok-unfilled-opp", "outcome": "No", "price": "1", "winner": True},
                    ],
                }
            if CID_FAILED in url:
                raise urllib.error.HTTPError(url, 500, "boom", {}, None)
            if "status=OPEN" in url:
                return {
                    "data": [
                        {
                            "token_id": "tok-open",
                            "title": "Open Q",
                            "outcome": "Yes",
                            "current_size": "50",
                            "current_price": "0.50",
                            "current_value": "25.00",
                            "total_cost_usdc": "20.00",
                            "unrealized_pnl": "5.00",
                            "redeemable": False,
                        },
                        # Polymarket v2 status=OPEN also includes redeemable items; must not double-count.
                        {
                            "token_id": "tok-lose",
                            "title": "Lose Q",
                            "outcome": "Yes",
                            "current_size": "100",
                            "current_price": "0.0",
                            "current_value": "0.00",
                            "total_cost_usdc": "60.00",
                            "unrealized_pnl": "-60.00",
                            "redeemable": True,
                        },
                    ],
                    "pagination": {"has_more": False, "next_cursor": None},
                }
            if "status=REDEEMABLE" in url:
                return {
                    "data": [
                        {
                            "token_id": "tok-win",
                            "title": "Win Q",
                            "outcome": "Yes",
                            "current_size": "100",
                            "current_price": "1.0",
                            "current_value": "100.00",
                            "total_cost_usdc": "31.00",
                            "total_pnl": "69.00",
                            "redeemable": True,
                            "end_date": "2026-11-16",
                        },
                        {
                            "token_id": "tok-lose",
                            "title": "Lose Q",
                            "outcome": "Yes",
                            "current_size": "100",
                            "current_price": "0.0",
                            "current_value": "0.00",
                            "total_cost_usdc": "60.00",
                            "total_pnl": "-60.00",
                            "redeemable": True,
                        },
                    ],
                    "pagination": {"has_more": False, "next_cursor": None},
                }
            raise AssertionError(f"unexpected URL: {url}")

        report = audit.run_ledger_audit(self.db_path, workers=2, fetcher=mock_fetch)

        # CLOB failure on CID_FAILED must stay explicit unknown, not silently zeroed inside price bucket
        self.assertEqual(report["meta"]["clob_conditions_errors"], 1)

        alpha = report["leaders_pnl"]["alpha-leader"]
        self.assertEqual(alpha["buy_usdc"], Decimal("118.00"))  # 31 + 60 + 20 + 7
        self.assertEqual(alpha["buy_slippage_usdc"], Decimal("1.00"))  # 31 vs 30 on tok-win
        self.assertEqual(alpha["resolved_payout_usdc"], Decimal("100.00"))
        self.assertEqual(alpha["open_mark_usdc"], Decimal("25.00"))
        self.assertEqual(alpha["wins"], 1)
        self.assertEqual(alpha["losses"], 1)
        self.assertEqual(alpha["open_tokens"], 1)
        self.assertEqual(alpha["unknown_tokens"], 1)
        # Net PnL = 100 + 25 - 118 = +7.00 (and unknown_tokens=1 flags incomplete!)
        self.assertEqual(alpha["net_pnl_usdc"], Decimal("7.00"))
        self.assertEqual(alpha["price_buckets"]["<0.35"]["net_pnl"], Decimal("69.00"))
        self.assertEqual(alpha["price_buckets"][">=0.65"]["unknown"], 1)

        beta = report["leaders_pnl"]["beta-leader"]
        self.assertEqual(beta["buy_usdc"], Decimal("10.00"))
        self.assertEqual(beta["fees_usdc"], Decimal("0.20"))
        self.assertEqual(beta["sell_usdc"], Decimal("12.00"))
        self.assertEqual(beta["sold_out_tokens"], 1)
        self.assertEqual(beta["net_pnl_usdc"], Decimal("1.80"))

        # Redeemable summary separates winners ($100) from $0 losers
        red = report["redeemable"]
        self.assertEqual(red["redeemable_winners_count"], 1)
        self.assertEqual(red["redeemable_winners_value_usdc"], Decimal("100.00"))
        self.assertEqual(red["redeemable_losers_count"], 1)
        self.assertEqual(red["live_open_count"], 1)

        # Position lots audit detects 1 unredeemed winner, 1 loser, 1 live
        la = report["lots_audit"]
        self.assertEqual(la["total_non_dust_lots"], 3)
        self.assertEqual(la["resolved_winners_unredeemed"], 1)
        self.assertEqual(la["resolved_losers"], 1)
        self.assertEqual(la["live_unresolved"], 1)

        # Adverse selection includes UNFILLED_GTD with 0% WR (-100% EV)
        adv_map = {(r["leader"], r["category"]): r for r in report["adverse_selection"]}
        unfilled = adv_map[("alpha-leader", "UNFILLED_GTD")]
        self.assertEqual(unfilled["tokens"], 1)
        self.assertEqual(unfilled["losses"], 1)
        self.assertEqual(unfilled["ev_resolved_pct"], Decimal("-100"))

        rendered = audit.format_ledger_report(report)
        self.assertIn("0x1111...1111", rendered)
        self.assertNotIn(SYNTH_ACCOUNT, rendered)
        self.assertIn("INCOMPLETE: 1 unknown tokens", rendered)

    def test_offline_mode_makes_zero_http_calls(self):
        def boom(_url: str):
            raise AssertionError("offline mode must not make HTTP requests")

        report = audit.run_ledger_audit(self.db_path, offline=True, fetcher=boom)
        self.assertTrue(report["meta"]["offline"])
        self.assertIsNone(report["redeemable"])
        self.assertEqual(report["leaders_pnl"]["alpha-leader"]["buy_usdc"], Decimal("118.00"))
        self.assertEqual(report["leaders_pnl"]["alpha-leader"]["unknown_tokens"], 4)

    def test_leader_history_backtest_thresholds_and_chronological_first_buy(self):
        trades = [
            # Token A: first buy is $400 (ts=100), second buy is $3000 (ts=200) -> MUST use first buy ($400)!
            {"side": "BUY", "token_id": "A", "price": "0.40", "size": "7500", "timestamp": 200},
            {"side": "BUY", "token_id": "A", "price": "0.40", "size": "1000", "timestamp": 100},
            # Token B: first buy $2500 @ 0.25 -> WIN
            {"side": "BUY", "token_id": "B", "price": "0.25", "size": "10000", "timestamp": 300},
            # Token C: first buy $2400 @ 0.80 -> LOSE
            {"side": "BUY", "token_id": "C", "price": "0.80", "size": "3000", "timestamp": 400},
            # SELL ignored
            {"side": "SELL", "token_id": "B", "price": "0.50", "size": "5000", "timestamp": 350},
        ]
        settlement = {
            "A": {"resolved": True, "price": Decimal("1")},
            "B": {"resolved": True, "price": Decimal("1")},
            "C": {"resolved": True, "price": Decimal("0")},
        }
        bt = audit.backtest_first_buys(
            trades=trades,
            settlement_by_token=settlement,
            thresholds=[Decimal("0"), Decimal("2000")],
            fixed_shares=Decimal("100"),
            fixed_usdc=Decimal("50"),
        )
        self.assertEqual(bt["unique_first_buy_tokens"], 3)
        self.assertEqual(bt["resolved_first_buy_tokens"], 3)

        th_all, th_2k = bt["thresholds"]
        # At >= $2000, Token A ($400 first buy, even though 2nd buy was $3000) MUST be excluded!
        self.assertEqual(th_all["markets"], 3)
        self.assertEqual(th_2k["markets"], 2)
        # B ($25 cost -> $100) + C ($80 cost -> $0): fixed 100 shares spent=$105, pnl=-$5
        self.assertEqual(th_2k["fixed_shares_spent_usdc"], Decimal("105.00"))
        self.assertEqual(th_2k["fixed_shares_pnl_usdc"], Decimal("-5.00"))
        # Fixed $50: B pays $50/0.25 = $200, C pays $0 -> spent=$100, pnl=+$100 (+100% ROI)
        self.assertEqual(th_2k["fixed_usdc_pnl_usdc"], Decimal("100"))
        self.assertEqual(th_2k["fixed_usdc_roi_pct"], Decimal("100"))

    def test_leader_history_settles_from_clob_not_survivor_positions(self):
        # Positions API only returns the winning token (losers are paged away);
        # the backtest must still count the losing first BUY via CLOB settlement.
        cid_w, cid_l, cid_o = "0x" + "1" * 64, "0x" + "2" * 64, "0x" + "3" * 64
        trades = [
            {"side": "BUY", "token_id": "W", "condition_id": cid_w, "price": "0.50", "size": "100", "timestamp": 1},
            {"side": "BUY", "token_id": "L", "condition_id": cid_l, "price": "0.50", "size": "100", "timestamp": 2},
            {"side": "BUY", "token_id": "O", "condition_id": cid_o, "price": "0.50", "size": "100", "timestamp": 3},
        ]
        markets = {
            cid_w: {"closed": True, "tokens": [{"token_id": "W", "winner": True, "price": 1}, {"token_id": "W2", "winner": False, "price": 0}]},
            cid_l: {"closed": True, "tokens": [{"token_id": "L", "winner": False, "price": 0}, {"token_id": "L2", "winner": True, "price": 1}]},
            cid_o: {"closed": False, "tokens": [{"token_id": "O", "winner": False, "price": 0.5}, {"token_id": "O2", "winner": False, "price": 0.5}]},
        }
        calls = []

        def fetcher(url: str):
            calls.append(url)
            if "/v2/trades" in url:
                return {"data": trades, "pagination": {"has_more": False}}
            if "/v2/positions" in url:
                if "status=CLOSED" in url:
                    return {"data": [{"token_id": "W", "current_price": 1.0}], "pagination": {"has_more": False}}
                return {"data": [], "pagination": {"has_more": False}}
            for cid, market in markets.items():
                if url.endswith("/markets/" + cid):
                    return market
            raise AssertionError(f"unexpected url {url}")

        report = audit.run_leader_history_audit(
            address=SYNTH_LEADER_ADDR,
            leader_label="synthetic",
            thresholds=[Decimal("0")],
            fixed_usdc=Decimal("5"),
            fetcher=fetcher,
        )
        row = report["thresholds"][0]
        self.assertEqual((row["wins"], row["losses"]), (1, 1))
        self.assertEqual(row["fixed_usdc_pnl_usdc"], Decimal("0"))
        self.assertEqual(report["resolved_first_buy_tokens"], 2)
        self.assertEqual(report["settlement"]["unresolved"], 1)
        self.assertEqual(report["settlement"]["lookup_errors"], 0)
        self.assertFalse(any("/v2/positions" in u for u in calls))

    def test_leader_history_market_sample_is_deterministic_and_reported(self):
        trades = [
            {"side": "BUY", "token_id": f"T{i}", "condition_id": f"0x{i:064x}", "price": "0.5", "size": "10", "timestamp": i}
            for i in range(10)
        ]

        def fetcher(url: str):
            if "/v2/trades" in url:
                return {"data": trades, "pagination": {"has_more": False}}
            cid = url.rsplit("/", 1)[1]
            i = int(cid, 16)
            win = i % 2 == 0
            return {"closed": True, "tokens": [
                {"token_id": f"T{i}", "winner": win, "price": 0},
                {"token_id": f"U{i}", "winner": not win, "price": 0},
            ]}

        def run():
            return audit.run_leader_history_audit(
                address=SYNTH_LEADER_ADDR, leader_label="s", thresholds=[Decimal("0")],
                max_markets=4, fetcher=fetcher,
            )

        a, b = run(), run()
        self.assertEqual(a["settlement"]["conditions_total"], 10)
        self.assertEqual(a["settlement"]["conditions_sampled"], 4)
        self.assertEqual(a["resolved_first_buy_tokens"], 4)
        self.assertEqual(a["settlement"]["sampled_condition_ids"], b["settlement"]["sampled_condition_ids"])
        self.assertIn("SAMPLED", audit.format_history_report(a))

    def test_leader_history_lookup_error_is_not_counted_as_loss(self):
        trades = [{"side": "BUY", "token_id": "X", "condition_id": "0x" + "9" * 64, "price": "0.5", "size": "10", "timestamp": 1}]

        def fetcher(url: str):
            if "/v2/trades" in url:
                return {"data": trades, "pagination": {"has_more": False}}
            raise urllib.error.URLError("down")

        report = audit.run_leader_history_audit(
            address=SYNTH_LEADER_ADDR, leader_label="s", thresholds=[Decimal("0")], fetcher=fetcher,
        )
        self.assertEqual(report["resolved_first_buy_tokens"], 0)
        self.assertEqual(report["settlement"]["lookup_errors"], 1)
        self.assertIn("INCOMPLETE", audit.format_history_report(report))

    def test_cli_offline_json_roundtrip(self):
        buf = io.StringIO()
        with patch("sys.stdout", buf):
            rc = audit.main(["ledger", "--db", self.db_path, "--offline", "--json"])
        self.assertEqual(rc, 0)
        parsed = json.loads(buf.getvalue())
        self.assertEqual(parsed["meta"]["schema_version"], 48)
        self.assertIn("alpha-leader", parsed["leaders_pnl"])


if __name__ == "__main__":
    unittest.main()
