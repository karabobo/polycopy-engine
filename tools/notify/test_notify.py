"""Tests for the Feishu notifier. Run: python3 -m unittest tools/notify/test_notify.py"""

import json
import os
import sqlite3
import sys
import tempfile
import time
import unittest
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import notify  # noqa: E402

# Tests never reach Gamma; a test that needs a market installs its own lookup.
notify.market_lookup = lambda condition_id: None


class FakeSender:
    def __init__(self):
        self.sent = []

    def send(self, card, description, dedup=""):
        self.sent.append((card["header"]["title"]["content"], description, card))
        return True

    def titles(self):
        return [title for title, _, _ in self.sent]


def iso(seconds):
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(seconds)) + ".000Z"


def budget_db(cap="600", window=86400):
    db = sqlite3.connect(":memory:")
    db.execute(
        "CREATE TABLE persistent_execution_config (id INTEGER PRIMARY KEY, account_id INTEGER,"
        " rolling_budget_usdc TEXT, budget_window_seconds INTEGER)"
    )
    db.execute(
        "CREATE TABLE persistent_budget_reservations (id INTEGER PRIMARY KEY, account_id INTEGER,"
        " amount_usdc TEXT, reserved_at TEXT, state TEXT)"
    )
    db.execute("INSERT INTO persistent_execution_config VALUES (1, 1, ?, ?)", (cap, window))
    return db


def reserve(db, amount, at, state="reserved", account=1):
    db.execute(
        "INSERT INTO persistent_budget_reservations (account_id, amount_usdc, reserved_at, state)"
        " VALUES (?, ?, ?, ?)",
        (account, str(amount), iso(at), state),
    )


def intent(**overrides):
    base = {
        "id": 1, "status": "in_progress", "reason": "", "planned_price": "0.5",
        "leader_price": "0.48", "leader_id": 2, "side": "BUY", "limit_price": "0.50",
        "budget": "5.0", "size": "10", "order_type": "GTD", "expires_at": "2026-09-29T05:20:20Z",
        "filled_qty": None, "attempt_status": "accepted",
    }
    base.update(overrides)
    return base


def notification_db():
    db = sqlite3.connect(":memory:")
    for migration in sorted((Path(__file__).resolve().parents[2] / "migrations").glob("*.sql")):
        db.executescript(migration.read_text())
    db.execute("INSERT INTO accounts (id,label,signing_address,signature_type) VALUES (1,'test','synthetic-signer','eoa')")
    db.execute("INSERT INTO leader_config (id,label) VALUES (2,'synthetic-leader')")
    return db


def notice_event(db, event_id, *, realtime=False, queued=False, status=None, reason=""):
    db.execute(
        "INSERT INTO leader_events (id,canonical_event_key,leader_id,condition_id,token_id,"
        "outcome_index,side,size,price,occurred_at,observed_at,realtime_observed)"
        " VALUES (?,?,2,'synthetic-condition','1001',0,'BUY','10','0.5',?,?,?)",
        (event_id, f"synthetic-event-{event_id}", "2026-01-01T00:00:00Z", "2026-01-01T00:00:01Z", int(realtime)),
    )
    db.execute(
        "INSERT INTO leader_event_observations (leader_event_id,source,payload) VALUES (?,?,?)",
        (event_id, "activity_ws" if realtime else "activity_backfill",
         json.dumps({"payload": {"title": "Synthetic market", "outcome": "Up", "eventSlug": "synthetic-market"}})),
    )
    if queued:
        db.execute("INSERT INTO leader_event_execution_queue VALUES (1,?)", (event_id,))
    if status:
        db.execute(
            "INSERT INTO copy_intents (id,event_id,account_id,leader_id,token_id,side,config_snapshot_json,"
            "config_snapshot_hash,shard_scheme_version,lane_count,shard_id,status,rejection_reason)"
            " VALUES (?,?,1,2,'1001','BUY','{}','synthetic-policy',1,1,0,?,?)",
            (event_id, event_id, status, reason),
        )


class ExecutionSources(unittest.TestCase):
    def test_zero_accounted_quantity_survives_database_projection(self):
        db = notification_db()
        self.addCleanup(db.close)
        notice_event(db, 1, status="completed")
        db.execute("INSERT INTO order_attempts (id,intent_id,attempt_number,envelope_json,status,requested_qty,accounted_filled_qty) VALUES (1,1,1,?, 'finalized','10','0')",
                   (json.dumps({"order_type": "FAK"}),))
        row = notify.intent_rows(db, 0, [])[0]
        self.assertEqual(row["filled_qty"], "0")
        self.assertEqual(row["execution_state"], "")
        self.assertEqual(notify.outcome_kind(row), "fak_unfilled")
        row["filled_qty"] = None
        self.assertEqual(notify.outcome_kind(row), "result_unknown")

    def test_real_rest_debug_payload_keeps_market_metadata_and_escaped_text(self):
        db = notification_db()
        self.addCleanup(db.close)
        notice_event(db, 1, status="rejected", reason="signal age exceeds policy")
        raw = r'Activity { proxy_wallet: synthetic-signer, timestamp: 1767225600, title: Some("Synthetic \"market\" \\ chart \u{200b}"), event_slug: Some("synthetic-market"), outcome: Some("Up"), name: None }'
        db.execute("UPDATE leader_event_observations SET payload=?", (raw,))
        event = notify.new_leader_events(db, 0)[0]
        self.assertEqual(event["title"], 'Synthetic "market" \\ chart \u200b')
        card = notify.not_copied_card(notify.intent_rows(db, 0, [])[0], "test", "")
        text = json.dumps(card, ensure_ascii=False)
        self.assertIn("买入 Up", text)
        self.assertIn("https://polymarket.com/event/synthetic-market", text)

    def test_queued_rest_signal_is_shown_as_participating_not_audit_only(self):
        db = notification_db()
        self.addCleanup(db.close)
        notice_event(db, 1, queued=True)
        card = notify.leader_card(notify.new_leader_events(db, 0)[0], "test", "")
        text = json.dumps(card, ensure_ascii=False)
        self.assertIn("REST 信号", text)
        self.assertIn("参与跟单", text)
        self.assertNotIn("不会跟单", text)

    def test_rest_with_an_intent_stays_participating_after_queue_consumption(self):
        db = notification_db()
        self.addCleanup(db.close)
        notice_event(db, 1, status="pending")
        card = notify.leader_card(notify.new_leader_events(db, 0)[0], "test", "")
        self.assertIn("参与跟单", card["header"]["title"]["content"])

    def test_only_record_only_rest_events_are_summarized(self):
        db = notification_db()
        self.addCleanup(db.close)
        for event_id in range(1, 6):
            notice_event(db, event_id, queued=True)
        for event_id in range(6, 11):
            notice_event(db, event_id)
        sender, state = FakeSender(), {"event_cursor": 0}
        notify.process_events(db, state, sender, {})
        self.assertEqual(len(sender.sent), 6)
        self.assertEqual(sum("参与跟单" in title for title in sender.titles()), 5)
        self.assertEqual(sum("仅记录" in title for title in sender.titles()), 1)
        self.assertEqual(state["event_cursor"], 10)

    def test_unqueued_rest_does_not_invent_an_expiry_or_a_permanent_skip(self):
        db = notification_db()
        self.addCleanup(db.close)
        notice_event(db, 1)
        text = json.dumps(notify.leader_card(notify.new_leader_events(db, 0)[0], "test", ""), ensure_ascii=False)
        self.assertIn("尚未进入跟单流程", text)
        self.assertNotIn("已过时效", text)
        self.assertNotIn("不会跟单", text)

    def test_refusal_card_identifies_the_market_direction_and_rest_source(self):
        db = notification_db()
        self.addCleanup(db.close)
        notice_event(db, 1, status="rejected", reason="account per-order notional exceeded: requested=12 cap=10")
        row = notify.intent_rows(db, 0, [])[0]
        card = notify.not_copied_card(row, "test", "")
        text = json.dumps(card, ensure_ascii=False)
        for expected in ("Synthetic market", "买入 Up", "REST", "本单本金：12 USDC", "超出：2 USDC"):
            self.assertIn(expected, text)
        self.assertIn("https://polymarket.com/event/synthetic-market", text)

    def test_ws_and_rest_observations_keep_one_event_and_show_both_sources(self):
        db = notification_db()
        self.addCleanup(db.close)
        notice_event(db, 1, realtime=True, status="rejected", reason="signal age exceeds policy")
        db.execute("INSERT INTO leader_event_observations (leader_event_id,source,payload) VALUES (1,'activity_backfill','{}')")
        self.assertEqual(len(notify.new_leader_events(db, 0)), 1)
        row = notify.intent_rows(db, 0, [])[0]
        self.assertIn("WS + REST", json.dumps(notify.not_copied_card(row, "test", ""), ensure_ascii=False))

    def test_partial_ws_metadata_is_completed_from_rest_without_overwriting_ws(self):
        for ws, expected_title in (({}, "Synthetic market"), ({"title": "WS market"}, "WS market")):
            with self.subTest(ws=ws):
                db = notification_db()
                self.addCleanup(db.close)
                notice_event(db, 1, status="rejected", reason="signal age exceeds policy")
                db.execute("UPDATE leader_events SET realtime_observed=1")
                db.execute("INSERT INTO leader_event_observations (leader_event_id,source,payload) VALUES (1,'activity_ws',?)",
                           (json.dumps({"payload": ws}),))
                for row in (notify.new_leader_events(db, 0)[0], notify.intent_rows(db, 0, [])[0]):
                    self.assertEqual(row["title"], expected_title)
                    self.assertEqual(row["outcome"], "Up")
                    self.assertEqual(row["event_slug"], "synthetic-market")


def card_fields(card):
    out = {}
    for element in card["elements"]:
        for field in element.get("fields", []):
            label, _, value = field["text"]["content"].partition("\n")
            out[label.strip("*")] = value
    return out


class FakCardsFromLedger(unittest.TestCase):
    """Cards read from a real-schema ledger (synthetic ids)."""

    def attempt(self, db, attempt_id, number, envelope, status, filled="0", failure=None):
        db.execute(
            "INSERT INTO order_attempts (id,intent_id,attempt_number,envelope_json,status,requested_qty,"
            "accounted_filled_qty,failure_detail) VALUES (?,1,?,?,?,'10',?,?)",
            (attempt_id, number, json.dumps(envelope), status, filled, failure),
        )

    def feedback(self, db, attempt_id, source, principal):
        db.execute(
            "INSERT INTO order_feedback_events (attempt_id,event_key,payload_json,source,applied_at)"
            " VALUES (?,?,?,?,'2026-01-01T00:00:00Z')",
            (attempt_id, f"synthetic-{source}", json.dumps({"execution": "matched", "principal": principal}), source),
        )

    def test_sell_fak_card_shows_actual_proceeds_and_price(self):
        # 2026-11-24 attempt 377 (authentic-ski-33d0): SELL 4.5 @ limit 0.23
        # filled at 0.24 for 1.08 USDC, but the card showed "-" for both.
        db = notification_db()
        self.addCleanup(db.close)
        notice_event(db, 1, status="completed")
        db.execute("UPDATE copy_intents SET side='SELL' WHERE id=1")
        db.execute("UPDATE leader_events SET side='SELL', price='0.25' WHERE id=1")
        self.attempt(db, 1, 1, {"order_type": "FAK", "side": "SELL", "price": "0.23", "size": "4.5",
                                "buy_budget_usdc": None}, "finalized", filled="4.5")
        self.feedback(db, 1, "user_ws_confirmed", "1.08")
        self.feedback(db, 1, "settlement", None)
        row = notify.intent_rows(db, 0, [])[0]
        card = notify.fak_card(row, "x", "")
        text = json.dumps(card, ensure_ascii=False)
        self.assertIn("收入", text)
        self.assertIn("1.08 USDC", text)
        self.assertEqual(card_fields(card)["实收均价"], "0.24")
        self.assertNotIn("花费", text)

    def test_buy_fak_card_spends_confirmed_principal_not_budget(self):
        db = notification_db()
        self.addCleanup(db.close)
        notice_event(db, 1, status="completed")
        self.attempt(db, 1, 1, {"order_type": "FAK", "side": "BUY", "price": "0.83", "size": "9",
                                "buy_budget_usdc": "8.00"}, "finalized", filled="9.148147")
        self.feedback(db, 1, "settlement", "7.409999")
        card = notify.fak_card(notify.intent_rows(db, 0, [])[0], "x", "")
        text = json.dumps(card, ensure_ascii=False)
        self.assertIn("7.41 USDC", text)
        self.assertEqual(card_fields(card)["实付均价"], "0.81")

    def test_fak_rejected_then_gtd_gets_its_own_fallback_cards(self):
        # 2026-11-24 intent 1063: FAK refused "no orders found to match",
        # 140 s GTD rested and expired; only generic maker cards were sent.
        db = notification_db()
        self.addCleanup(db.close)
        notice_event(db, 1, status="in_progress")
        self.attempt(db, 1, 1, {"order_type": "FAK", "side": "BUY", "price": "0.73", "size": "19"}, "rejected",
                     failure='error(400) {"error":"no orders found to match with FAK order."}')
        self.attempt(db, 2, 2, {"order_type": "GTD", "side": "BUY", "price": "0.72", "size": "18.73",
                                "expires_at": "2026-01-01T00:02:20Z"}, "accepted")
        row = notify.intent_rows(db, 0, [])[0]
        self.assertEqual(notify.outcome_kind(row), "resting")
        card = notify.resting_card(row, "x", "")
        self.assertEqual(card["header"]["title"]["content"], "FAK 未成交 · 已转挂单")
        text = json.dumps(card, ensure_ascii=False)
        self.assertIn("盘口无对手盘", text)
        self.assertIn("0.73", text)
        db.execute("UPDATE copy_intents SET status='cancelled',"
                   " rejection_reason='post-only GTD expired or cancelled without a fill' WHERE id=1")
        db.execute("UPDATE order_attempts SET status='finalized' WHERE id=2")
        expired = notify.maker_expired_card(notify.intent_rows(db, 0, [])[0], "x", "")
        self.assertEqual(expired["header"]["title"]["content"], "FAK 未成交 · 后备挂单到期取消")
        db.execute("UPDATE copy_intents SET status='completed', rejection_reason=NULL WHERE id=1")
        db.execute("UPDATE order_attempts SET accounted_filled_qty='18.73' WHERE id=2")
        filled = notify.maker_filled_card(notify.intent_rows(db, 0, [])[0], "x", "")
        self.assertEqual(filled["header"]["title"]["content"], "FAK 未成交 · 后备挂单成交")
        self.assertIn("盘口无对手盘", card_fields(filled)["FAK 结果"])

    def test_plain_gtd_cards_are_unchanged(self):
        db = notification_db()
        self.addCleanup(db.close)
        notice_event(db, 1, status="in_progress")
        self.attempt(db, 1, 1, {"order_type": "GTD", "side": "BUY", "price": "0.5", "size": "10"}, "accepted")
        card = notify.resting_card(notify.intent_rows(db, 0, [])[0], "x", "")
        self.assertEqual(card["header"]["title"]["content"], "开始挂单(maker,等对手成交)")


class ReasonText(unittest.TestCase):
    def test_malformed_limit_numbers_are_preserved_without_inventing_a_shortfall(self):
        raw = "account rolling budget exhausted: used=80 requested=NaN cap=100"
        text = json.dumps(notify.not_copied_card(intent(status="rejected", reason=raw), "test", ""), ensure_ascii=False)
        self.assertIn("requested=NaN", text)
        self.assertNotIn("缺口：", text)

    def test_market_share_minimum_and_usdc_minimum_have_distinct_causes(self):
        cases = [
            ("maker-only envelope preparation failed: maker-only GTD size 2.0 is below market minimum 5 shares",
             "未跟上 · 低于市场最小股数", "本单股数：2.0 shares", "市场最低：5 shares"),
            ("post-only GTD size 3.6 is below market minimum 5 shares",
             "未跟上 · 低于市场最小股数", "本单股数：3.6 shares", "市场最低：5 shares"),
            ("size_ratio target 3.6 sh rounds to 3.6 sh at price 0.15: 0.5 USDC; requires positive shares and at least 1 USDC",
             "未跟上 · 低于最小下单金额", "本单金额：0.5 USDC", "交易所最低：1 USDC"),
        ]
        for raw, title, amount, minimum in cases:
            with self.subTest(raw=raw):
                card = notify.not_copied_card(intent(status="rejected", reason=raw), "test", "")
                self.assertEqual(card["header"]["title"]["content"], title)
                text = json.dumps(card, ensure_ascii=False)
                self.assertIn(amount, text)
                self.assertIn(minimum, text)

    def test_leader_limit_card_explains_required_remaining_and_shortfall(self):
        card = notify.not_copied_card(intent(
            status="rejected", reason="leader 2 rolling budget exhausted: used=9.36 requested=9.3590 cap=10"
        ), "test", "")
        self.assertEqual(card["header"]["title"]["content"], "未跟上 · Leader 额度不足")
        text = json.dumps(card, ensure_ascii=False)
        for amount in ("本次需要：9.359 USDC", "剩余额度：0.64 USDC", "缺口：8.719 USDC", "已占用：9.36 / 10 USDC"):
            self.assertIn(amount, text)

    def test_single_order_limit_is_distinct_from_collateral_and_market_limits(self):
        cases = [
            ("account per-order notional exceeded: requested=12 cap=10", "未跟上 · 单笔本金超限"),
            ("fixed-share buy budget exceeds available collateral", "未跟上 · 可用资金不足"),
            ("market direction already has a copy order for this account", "未跟上 · 同方向已有跟单"),
            ("signal age exceeds policy", "未跟上 · 信号过期"),
        ]
        for raw, title in cases:
            with self.subTest(raw=raw):
                card = notify.not_copied_card(intent(status="rejected", reason=raw), "test", "")
                self.assertEqual(card["header"]["title"]["content"], title)

    def test_engine_budget_wording_is_translated(self):
        self.assertTrue(
            notify._reason("leader 2 rolling budget exhausted: used=9.36 requested=9.3590 cap=10")
            .startswith("该 leader 的滚动额度不足")
        )
        account = notify._reason("account rolling budget exhausted: used=595 requested=8 cap=600")
        self.assertTrue(account.startswith("账户滚动额度不足"))
        self.assertIn("已占用：595 / 600 USDC", account)
        self.assertTrue(
            notify._reason("account per-order notional exceeded: requested=12 cap=10").startswith("本单本金超过账户单笔上限")
        )
        self.assertEqual(
            notify._reason("computed buy notional is below the CLOB minimum of 1 USDC"),
            "金额低于交易所 1 USDC 下单门槛",
        )
        self.assertEqual(
            notify._reason(
                "maker-only price floor: best ask fell below the leader price "
                "(leader=0.5472 maker=0.53 gap=0.0172 max=0.015)"
            ),
            "卖一价已跌到 leader 成交价下方,挂单价低于下限,未挂单 "
            "(leader=0.5472 maker=0.53 gap=0.0172 max=0.015)",
        )
        self.assertTrue(
            notify._reason("unexpected repeated no-FAK rejection after maker fallback selection")
            .startswith("吃单未成交、转挂单后")
        )
        self.assertEqual(
            notify._reason("no positive tick-aligned maker price below the best ask"),
            "卖一价太低,算不出有效的挂单价,未挂单",
        )
        self.assertEqual(
            notify._reason("taker fee parameters unavailable: market lookup failed"),
            "取不到该市场的吃单手续费参数,未下单 market lookup failed",
        )
        self.assertEqual(notify._reason("something new"), "something new")

    def test_only_the_account_rolling_refusal_is_suppressed(self):
        self.assertTrue(notify.is_account_budget_refusal("account rolling budget exhausted: used=1"))
        self.assertFalse(notify.is_account_budget_refusal("leader 2 rolling budget exhausted: used=1"))


class AccountBudget(unittest.TestCase):
    def test_counts_reserved_rows_inside_the_window_like_the_engine(self):
        db = budget_db()
        now = time.time()
        reserve(db, 100, now - 3600)
        reserve(db, 50.5, now - 60)
        reserve(db, 400, now - 90000)  # outside the 24 h window
        reserve(db, 70, now - 60, state="released_pre_boundary")
        reserve(db, 80, now - 60, account=2)
        budget = notify.account_budget(db, now)
        self.assertAlmostEqual(budget["used"], 150.5)
        self.assertEqual(budget["cap"], 600.0)
        self.assertEqual(budget["oldest"], iso(now - 3600))

    def test_missing_runtime_row_means_no_budget(self):
        db = budget_db()
        db.execute("DELETE FROM persistent_execution_config")
        self.assertIsNone(notify.account_budget(db))


class Kinds(unittest.TestCase):
    def test_each_order_path_gets_its_own_card(self):
        self.assertEqual(notify.outcome_kind(intent()), "resting")
        self.assertEqual(notify.outcome_kind(intent(attempt_status="submitting")), "pending")
        self.assertEqual(notify.outcome_kind(intent(status="completed", attempt_status="finalized", filled_qty="10")), "maker_filled")
        self.assertEqual(
            notify.outcome_kind(intent(status="completed", order_type="FAK", attempt_status="finalized", filled_qty="10")),
            "fak_filled",
        )
        self.assertEqual(
            notify.outcome_kind(intent(status="cancelled", reason=notify.GTD_EXPIRED_REASON)), "maker_expired"
        )
        self.assertEqual(
            notify.outcome_kind(intent(status="rejected", order_type="FAK", reason="venue found no")), "not_copied"
        )

    def test_partial_fill_is_settled_only_when_its_attempt_is_final(self):
        self.assertFalse(notify.is_settled(intent(status="partially_filled", attempt_status="accepted")))
        self.assertTrue(notify.is_settled(intent(status="partially_filled", attempt_status="finalized")))
        self.assertFalse(notify.is_settled(intent(status="in_progress")))

    def test_maker_fill_spends_filled_shares_at_its_price(self):
        card = notify.maker_filled_card(
            intent(status="completed", filled_qty="4", size="10", limit_price="0.50"), "leader2-ratio-maker", ""
        )
        self.assertEqual(card["header"]["title"]["content"], "挂单部分成交")
        text = json.dumps(card, ensure_ascii=False)
        self.assertIn("2.00 USDC", text)
        self.assertIn("leader2-ratio-maker", text)
        # A fee taken in shares is not a partial fill.
        full = notify.maker_filled_card(intent(status="completed", filled_qty="9.9912", size="10"), "x", "")
        self.assertEqual(full["header"]["title"]["content"], "挂单成交")


class FreshAskFallback(unittest.TestCase):
    def test_fallback_without_fresh_ask_is_translated(self):
        reason = "post-only GTD fallback needs a fresh best ask"
        self.assertIn("不按旧价挂单", notify._reason(reason))
        self.assertEqual(notify.refusal_category(reason), "盘口不可用")


class Flow(unittest.TestCase):
    def setUp(self):
        self.rows = []
        self._intent_rows, self._identity = notify.intent_rows, notify.leader_identity
        notify.intent_rows = lambda db, after, watching: [r for r in self.rows if r["id"] > after or r["id"] in watching]
        notify.leader_identity = lambda db, leader_id: ("leader2-fixed-5-shares", "0xabcd…1234")

    def tearDown(self):
        notify.intent_rows, notify.leader_identity = self._intent_rows, self._identity

    def test_resting_is_announced_once_then_the_fill(self):
        sender, state = FakeSender(), {"intent_cursor": 0, "watching": []}
        names = {"leader2-fixed-5-shares": "leader2-ratio-maker"}
        self.rows = [intent(id=7)]
        notify.process_intents(None, state, sender, names)
        notify.process_intents(None, state, sender, names)
        self.assertEqual(sender.titles(), ["开始挂单(maker,等对手成交)"])
        self.assertIn("leader2-ratio-maker", json.dumps(sender.sent[0][2], ensure_ascii=False))
        self.rows = [intent(id=7, status="completed", attempt_status="finalized", filled_qty="10")]
        notify.process_intents(None, state, sender, names)
        self.assertEqual(sender.titles()[-1], "挂单成交")
        self.assertEqual(state["watching"], [])
        self.assertEqual(state["rested"], [])

    def test_market_wait_is_announced_once_then_expires_without_fill_claim(self):
        sender, state = FakeSender(), {"intent_cursor": 0, "watching": []}
        self.rows = [intent(status="pending", attempt_status="", order_type="", reason="waiting for prior market direction order")]
        notify.process_intents(None, state, sender, {})
        notify.process_intents(None, state, sender, {})
        self.assertEqual(sender.titles(), ["等待前单结果 · 尚未下单"])
        self.assertEqual(state["watching"], [1])
        self.rows = [intent(status="cancelled", attempt_status="", order_type="", reason="market entry wait expired")]
        notify.process_intents(None, state, sender, {})
        self.assertEqual(state["watching"], [])
        self.assertEqual(state["entry_waiting"], [])
        self.assertIn("信号已过期", json.dumps(sender.sent[-1][2], ensure_ascii=False))

    def test_fak_acceptance_is_not_silent_and_zero_fill_is_not_a_fill(self):
        sender, state = FakeSender(), {"intent_cursor": 0, "watching": []}
        self.rows = [intent(order_type="FAK")]
        notify.process_intents(None, state, sender, {})
        notify.process_intents(None, state, sender, {})
        self.assertEqual(sender.titles(), ["FAK 已受理 · 等待结果确认"])
        self.rows = [intent(order_type="FAK", status="completed", attempt_status="finalized", filled_qty="0")]
        notify.process_intents(None, state, sender, {})
        self.assertEqual(sender.titles()[-1], "FAK 已结束 · 未成交")
        self.assertNotIn("花费", json.dumps(sender.sent[-1][2], ensure_ascii=False))
        self.assertEqual(state["watching"], [])

    def test_matched_fak_awaiting_confirmation_gets_only_the_fill_card(self):
        # 2026-11-24/25 production (authentic-ski-33d0): every FAK the venue
        # matched at submit got an orange "result not confirmed" card ~1 s in
        # and the green fill card ~8 s later when the trade confirmed.
        sender, state = FakeSender(), {"intent_cursor": 0, "watching": []}
        self.rows = [intent(order_type="FAK", execution_state="matched")]
        notify.process_intents(None, state, sender, {})
        self.assertEqual(sender.titles(), [])
        self.assertEqual(state["watching"], [1])
        self.rows = [intent(order_type="FAK", status="completed", attempt_status="finalized",
                            execution_state="closed", filled_qty="9.148147")]
        notify.process_intents(None, state, sender, {})
        self.assertEqual(sender.titles(), ["FAK 吃单跟单成交"])
        self.assertEqual(state["watching"], [])

    def test_delayed_fak_pending_card_names_the_delay(self):
        sender, state = FakeSender(), {"intent_cursor": 0, "watching": []}
        self.rows = [intent(order_type="FAK", execution_state="delayed")]
        notify.process_intents(None, state, sender, {})
        self.assertEqual(sender.titles(), ["FAK 已受理 · 等待结果确认"])
        self.assertIn("DELAYED", json.dumps(sender.sent[0][2], ensure_ascii=False))

    def test_failed_pending_and_final_notifications_are_retried(self):
        sender, state = FakeSender(), {"intent_cursor": 0, "watching": []}
        original = sender.send
        sender.send = lambda *args, **kwargs: False
        self.rows = [intent(order_type="FAK")]
        notify.process_intents(None, state, sender, {})
        self.assertEqual(state["fak_pending"], [])
        sender.send = original
        notify.process_intents(None, state, sender, {})
        self.assertEqual(len(sender.sent), 1)
        self.rows = [intent(order_type="FAK", status="completed", attempt_status="finalized", filled_qty="2")]
        sender.send = lambda *args, **kwargs: False
        notify.process_intents(None, state, sender, {})
        self.assertEqual(state["watching"], [1])
        sender.send = original
        notify.process_intents(None, state, sender, {})
        self.assertEqual(sender.titles()[-1], "FAK 吃单跟单成交")
        self.assertEqual(state["watching"], [])

    def test_account_refusal_is_visible_even_below_the_nearly_full_warning_mark(self):
        db = budget_db(cap="100")
        self.addCleanup(db.close)
        reserve(db, 80, time.time() - 60)
        sender, state = FakeSender(), {"intent_cursor": 0, "watching": []}
        self.rows = [intent(status="rejected", reason="account rolling budget exhausted: used=80 requested=25 cap=100")]
        notify.process_intents(db, state, sender, {})
        self.assertEqual(sender.titles(), ["未跟上 · 账户额度不足"])
        text = json.dumps(sender.sent[0][2], ensure_ascii=False)
        self.assertIn("剩余额度：20 USDC", text)
        self.assertIn("缺口：5 USDC", text)
        self.assertEqual(state["budget_skipped"], 1)

    def test_warning_threshold_does_not_erase_earlier_account_refusals(self):
        db = budget_db(cap="100")
        self.addCleanup(db.close)
        reserve(db, 80, time.time() - 60)
        sender, state = FakeSender(), {"intent_cursor": 0, "watching": []}
        self.rows = [intent(status="rejected", reason="account rolling budget exhausted: used=80 requested=25 cap=100")]
        notify.process_intents(db, state, sender, {})
        db.execute("UPDATE persistent_budget_reservations SET amount_usdc='95'")
        notify.check_budget(db, state, sender)
        db.execute("DELETE FROM persistent_budget_reservations")
        notify.check_budget(db, state, sender)
        self.assertIn("1 个", json.dumps(sender.sent[-1][2], ensure_ascii=False))

    def test_account_budget_refusals_keep_warning_counts_and_individual_causes(self):
        db = budget_db(cap="100")
        now = time.time()
        reserve(db, 95, now - 3600)
        sender, state = FakeSender(), {"intent_cursor": 0, "watching": []}
        refusal = "account rolling budget exhausted: used=95 requested=8 cap=100"
        self.rows = [intent(id=i, status="rejected", order_type="GTD", reason=refusal) for i in (1, 2, 3)]
        notify.process_intents(db, state, sender, {})
        self.assertEqual(sender.titles(), ["账户额度即将用满"] + ["未跟上 · 账户额度不足"] * 3)
        self.assertIn("95.00 / 100 USDC(95%)", json.dumps(sender.sent[0][2], ensure_ascii=False))
        self.assertEqual(state["budget_skipped"], 3)
        # The window rolls: usage falls below the clear mark.
        db.execute("DELETE FROM persistent_budget_reservations")
        self.assertTrue(notify.check_budget(db, state, sender))
        self.assertEqual(sender.titles()[-1], "账户额度已恢复")
        self.assertIn("3 个", json.dumps(sender.sent[-1][2], ensure_ascii=False))

    def test_budget_warning_has_hysteresis(self):
        db = budget_db(cap="100")
        now = time.time()
        reserve(db, 91, now - 60)
        sender, state = FakeSender(), {}
        self.assertTrue(notify.check_budget(db, state, sender))
        db.execute("UPDATE persistent_budget_reservations SET amount_usdc = '85'")
        self.assertFalse(notify.check_budget(db, state, sender), "85% is between the marks")
        self.assertEqual(sender.titles(), ["账户额度即将用满"])


class Backfill(unittest.TestCase):
    def setUp(self):
        self._events, self._identity = notify.new_leader_events, notify.leader_identity
        notify.leader_identity = lambda db, leader_id: ("leader2-fixed-5-shares", "")

    def tearDown(self):
        notify.new_leader_events, notify.leader_identity = self._events, self._identity

    def event(self, event_id, realtime):
        return {
            "id": event_id, "leader_id": 2, "side": "BUY", "size": "10", "price": "0.5",
            "outcome_index": 0, "occurred_at": "2026-09-29T05:17:00.000Z", "realtime": realtime,
            "title": "BTC up", "outcome": "Up", "event_slug": "btc",
        }

    def test_many_backfilled_trades_become_one_card_and_live_ones_stay_single(self):
        events = [self.event(i, realtime=False) for i in range(1, 6)] + [self.event(6, realtime=True)]
        notify.new_leader_events = lambda db, after: events
        sender, state = FakeSender(), {"event_cursor": 0}
        notify.process_events(None, state, sender, {})
        self.assertEqual(
            sorted(sender.titles()),
            sorted(["买入 · Leader 出手(实时)", "Leader 成交 · REST 仅记录 5 笔"]),
        )
        self.assertEqual(state["event_cursor"], 6)

    def test_a_few_backfilled_trades_are_marked_individually(self):
        notify.new_leader_events = lambda db, after: [self.event(1, realtime=False)]
        sender = FakeSender()
        notify.process_events(None, {"event_cursor": 0}, sender, {})
        self.assertEqual(sender.titles(), ["买入 · Leader 出手(REST 仅记录)"])


class DisplayNames(unittest.TestCase):
    def test_reads_display_names_and_tolerates_a_missing_file(self):
        with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as handle:
            json.dump({"leaders": [{"label": "leader2-fixed-5-shares", "display_name": "leader2-ratio-maker"},
                                   {"label": "leader-fixed-5-shares"}]}, handle)
        try:
            self.assertEqual(notify.display_names(handle.name), {"leader2-fixed-5-shares": "leader2-ratio-maker"})
        finally:
            os.unlink(handle.name)
        self.assertEqual(notify.display_names("/nonexistent/trading-config.json"), {})





class FeedHealthTests(unittest.TestCase):
    def test_stalled_rest_alerts_once_and_recovers_without_trades(self):
        db = notification_db()
        db.execute("UPDATE leader_config SET enabled=1, activation_at='2026-01-01T00:00:00Z'")
        db.execute("INSERT INTO leader_wallet_aliases(leader_id,address,enabled) VALUES(2,'synthetic',1)")
        db.execute("INSERT INTO activity_rest_cursors(leader_id,address,complete_through) VALUES(2,'synthetic','2026-01-01T00:00:00Z')")
        state, sender = {}, FakeSender()
        now = 1767225900  # 2026-01-01 00:05 UTC
        self.assertTrue(notify.check_feed_health(db,state,sender,now=now,active=True))
        self.assertIn('回填落后',sender.titles()[0])
        self.assertFalse(notify.check_feed_health(db,state,sender,now=now+1,active=True))
        db.execute("UPDATE activity_rest_cursors SET complete_through='2026-01-01T00:05:00Z'")
        self.assertTrue(notify.check_feed_health(db,state,sender,now=now+2,active=True))
        self.assertIn('当前无落后跟随对象',sender.titles()[-1])

    def test_stopped_engine_does_not_report_stale_feed(self):
        db=notification_db();state={};sender=FakeSender()
        db.execute("UPDATE leader_config SET enabled=1, activation_at='2020-01-01T00:00:00Z'")
        db.execute("INSERT INTO leader_wallet_aliases(leader_id,address,enabled) VALUES(2,'synthetic',1)")
        self.assertFalse(notify.check_feed_health(db,state,sender,now=1767225900,active=False))
        self.assertEqual(sender.sent,[])

    def test_failed_alert_is_retried(self):
        db=notification_db();state={}
        db.execute("UPDATE leader_config SET enabled=1, activation_at='2020-01-01T00:00:00Z'")
        db.execute("INSERT INTO leader_wallet_aliases(leader_id,address,enabled) VALUES(2,'synthetic',1)")
        class FailedSender:
            def send(self,*args,**kwargs):return False
        self.assertFalse(notify.check_feed_health(db,state,FailedSender(),now=1767225900,active=True))
        self.assertNotIn('rest_feed_lagging',state)


class EngineDownReminderTests(unittest.TestCase):
    # OPS-04: on 2026-11-14 one engine-down card was sent at 06:22 CST and
    # nothing more for 12 hours. While the engine stays down, remind hourly.
    def test_down_engine_is_reminded_hourly_until_it_recovers(self):
        state={};sender=FakeSender();start=1767225600.0
        self.assertTrue(notify.check_engine(state,sender,active=False,now=start))
        self.assertIn('引擎已停止',sender.titles()[-1])
        self.assertFalse(notify.check_engine(state,sender,active=False,now=start+1800))
        self.assertEqual(len(sender.sent),1)
        self.assertTrue(notify.check_engine(state,sender,active=False,now=start+3600))
        self.assertIn('引擎仍未运行',sender.titles()[-1])
        self.assertFalse(notify.check_engine(state,sender,active=False,now=start+3700))
        self.assertTrue(notify.check_engine(state,sender,active=False,now=start+7200))
        self.assertEqual(len(sender.sent),3)
        self.assertTrue(notify.check_engine(state,sender,active=True,now=start+7300))
        self.assertIn('引擎已恢复运行',sender.titles()[-1])
        self.assertFalse(notify.check_engine(state,sender,active=True,now=start+20000))
        self.assertEqual(len(sender.sent),4)

    def test_running_engine_sends_nothing(self):
        state={};sender=FakeSender()
        self.assertFalse(notify.check_engine(state,sender,active=True,now=1767225600.0))
        self.assertEqual(sender.sent,[])

    def test_failed_engine_card_is_retried_on_the_next_check(self):
        class FailedSender:
            def send(self,*args,**kwargs):return False
        state={};sender=FakeSender()
        self.assertFalse(notify.check_engine(state,FailedSender(),active=False,now=1767225600.0))
        self.assertTrue(state.get("engine_active",True))
        self.assertTrue(notify.check_engine(state,sender,active=False,now=1767225615.0))
        self.assertIn('引擎已停止',sender.titles()[-1])

    def test_reminders_survive_a_notifier_restart(self):
        state={"engine_active":False,"engine_down_since":1767225600.0,"engine_down_reminded":1767225600.0}
        sender=FakeSender()
        self.assertTrue(notify.check_engine(state,sender,active=False,now=1767225600.0+3600))
        self.assertIn('1 小时',json.dumps(sender.sent[-1],ensure_ascii=False))


class EngineCheckUnknownTests(unittest.TestCase):
    # Ported from the 2026-11-13 server-side edit: a failed systemctl call is
    # not evidence that the engine started or stopped.
    def test_failed_systemctl_reports_unknown_not_running(self):
        from unittest import mock
        with mock.patch.object(notify.subprocess,"run",side_effect=OSError("synthetic")):
            self.assertIsNone(notify.engine_active())

    def test_unknown_state_neither_alerts_nor_recovers(self):
        for state in ({}, {"engine_active":False,"engine_down_since":1767225600.0,"engine_down_reminded":1767225600.0}):
            before=dict(state);sender=FakeSender()
            self.assertFalse(notify.check_engine(state,sender,active=None,now=1767225600.0+7200))
            self.assertEqual(sender.sent,[])
            self.assertEqual(state,before)


if __name__ == "__main__":
    unittest.main()


class MarketTitleFallback(unittest.TestCase):
    """A V3 OrderFilled signal lands before any Activity observation."""

    def setUp(self):
        notify._market_cache.clear()
        self.calls = []

        def lookup(condition_id):
            self.calls.append(condition_id)
            return {"conditionId": condition_id, "question": "Synthetic chain market",
                    "outcomes": '["Yes", "No"]', "events": [{"slug": "synthetic-chain-event"}]}

        self.addCleanup(setattr, notify, "market_lookup", notify.market_lookup)
        self.addCleanup(notify._market_cache.clear)
        notify.market_lookup = lookup

    def chain_only_event(self, db, event_id, outcome_index=1):
        db.execute(
            "INSERT INTO leader_events (id,canonical_event_key,leader_id,condition_id,token_id,"
            "outcome_index,side,size,price,occurred_at,observed_at,realtime_observed)"
            " VALUES (?,?,2,'0xsynthetic-condition','1001',?,'BUY','10','0.5',?,?,1)",
            (event_id, f"synthetic-chain-{event_id}", outcome_index,
             "2026-01-01T00:00:00Z", "2026-01-01T00:00:01Z"),
        )
        db.execute(
            "INSERT INTO leader_event_observations (leader_event_id,source,payload) VALUES (?,'onchain_ws','{}')",
            (event_id,),
        )

    def test_chain_only_event_card_names_the_market(self):
        db = notification_db()
        self.addCleanup(db.close)
        self.chain_only_event(db, 1)
        event = notify.new_leader_events(db, 0)[0]
        self.assertEqual(event["title"], "Synthetic chain market")
        self.assertEqual(event["outcome"], "No")
        self.assertEqual(event["event_slug"], "synthetic-chain-event")
        text = json.dumps(notify.leader_card(event, "test", ""), ensure_ascii=False)
        self.assertNotIn("标题未知", text)

    def test_chain_only_intent_names_the_market(self):
        db = notification_db()
        self.addCleanup(db.close)
        self.chain_only_event(db, 1, outcome_index=0)
        db.execute(
            "INSERT INTO copy_intents (id,event_id,account_id,leader_id,token_id,side,config_snapshot_json,"
            "config_snapshot_hash,shard_scheme_version,lane_count,shard_id,status,rejection_reason)"
            " VALUES (1,1,1,2,'1001','BUY','{}','synthetic-policy',1,1,0,'rejected','synthetic')"
        )
        intent = notify.intent_rows(db, 0, [])[0]
        self.assertEqual(intent["title"], "Synthetic chain market")
        self.assertEqual(intent["outcome"], "Yes")

    def test_activity_title_wins_and_skips_the_lookup(self):
        db = notification_db()
        self.addCleanup(db.close)
        notice_event(db, 1, realtime=True)
        event = notify.new_leader_events(db, 0)[0]
        self.assertEqual(event["title"], "Synthetic market")
        self.assertEqual(self.calls, [])

    def test_one_lookup_per_market_and_a_failed_lookup_keeps_the_placeholder(self):
        db = notification_db()
        self.addCleanup(db.close)
        self.chain_only_event(db, 1)
        self.chain_only_event(db, 2)
        notify.new_leader_events(db, 0)
        self.assertEqual(self.calls, ["0xsynthetic-condition"])
        notify._market_cache.clear()
        notify.market_lookup = lambda condition_id: None
        event = notify.new_leader_events(db, 0)[0]
        self.assertEqual(event["title"], "")
        text = json.dumps(notify.leader_card(event, "test", ""), ensure_ascii=False)
        self.assertIn("标题未知", text)
