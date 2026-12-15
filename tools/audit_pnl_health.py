#!/usr/bin/env python3
"""Read-only PnL, adverse-selection, redeemable-capital, and leader-history audit.

Strictly read-only:
  * Opens SQLite with `mode=ro` URI only; never migrates, writes, or takes EngineLock.
  * Never reads private keys, API credentials, or `/etc/polycopy-engine/credentials/`.
  * Uses `decimal.Decimal` for all monetary, quantity, price, and ROI calculations.
  * Uses only Polymarket public read endpoints (Data API v2 with cursor pagination
    and CLOB `/markets/<condition_id>`). Failed market lookups are reported explicitly
    as `unknown` rather than silently priced at zero.

Examples:
  # Audit active ledger using POLYCOPY_DB_PATH from /etc/polycopy-engine/persistent-public.env
  python3 tools/audit_pnl_health.py ledger

  # Audit a specific SQLite copy (offline ledger-only stats, no HTTP)
  python3 tools/audit_pnl_health.py ledger --db /path/to/copy.sqlite --offline

  # Filter by time window or output machine-readable JSON
  python3 tools/audit_pnl_health.py ledger --since 2026-11-19T00:00:00Z --json

  # Backtest a leader's public multi-month first-BUY history (fixed shares vs fixed USDC)
  python3 tools/audit_pnl_health.py leader-history --leader leader-new --thresholds 0,500,1000,2000,3000
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import hashlib
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal, InvalidOperation
import json
import os
from pathlib import Path
import sqlite3
import sys
import time
from typing import Any, Callable, Iterable, Optional
import urllib.error
import urllib.parse
import urllib.request

DEFAULT_ENV_FILE = "/etc/polycopy-engine/persistent-public.env"
DATA_API_BASE = "https://data-api.polymarket.com"
CLOB_API_BASE = "https://clob.polymarket.com"
USER_AGENT = "polycopy-readonly-audit/1.0"

ZERO = Decimal("0")
ONE = Decimal("1")
HUNDRED = Decimal("100")
DUST_QTY = Decimal("0.01")
PRICE_LOW_BOUND = Decimal("0.35")
PRICE_HIGH_BOUND = Decimal("0.65")


def dec(value: Any) -> Decimal:
    """Parse any scalar into an exact Decimal; blank/invalid values return Decimal(0)."""
    if value is None or value == "":
        return ZERO
    if isinstance(value, Decimal):
        return value
    try:
        return Decimal(str(value))
    except InvalidOperation:
        return ZERO


def parse_optional_dec(value: Any) -> Optional[Decimal]:
    if value is None or value == "":
        return None
    if isinstance(value, Decimal):
        return value
    try:
        return Decimal(str(value))
    except InvalidOperation:
        return None


def mask_address(address: Optional[str], show_full: bool = False) -> str:
    if not address:
        return "(none)"
    addr = address.strip()
    if show_full or len(addr) <= 12:
        return addr
    return f"{addr[:6]}...{addr[-4:]}"


def parse_env_db_path(env_path: str) -> str:
    """Read unique absolute POLYCOPY_DB_PATH from a systemd EnvironmentFile."""
    try:
        lines = Path(env_path).read_text(encoding="utf-8").splitlines()
    except OSError as exc:
        raise ValueError(f"cannot read env file {env_path}: {exc}") from exc

    found: list[str] = []
    for raw in lines:
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export "):].lstrip()
        key, sep, val = line.partition("=")
        if sep and key.strip() == "POLYCOPY_DB_PATH":
            cleaned = val.strip()
            if len(cleaned) >= 2 and cleaned[0] == cleaned[-1] and cleaned[0] in ("'", '"'):
                cleaned = cleaned[1:-1]
            found.append(cleaned)

    if len(found) != 1 or not os.path.isabs(found[0]):
        raise ValueError(
            f"expected exactly one absolute POLYCOPY_DB_PATH in {env_path}, found {len(found)}"
        )
    return found[0]


def resolve_db_path(db_arg: Optional[str], env_file: Optional[str]) -> str:
    if db_arg:
        return db_arg
    env_val = os.environ.get("POLYCOPY_DB_PATH", "").strip()
    if env_val:
        return env_val
    return parse_env_db_path(env_file or DEFAULT_ENV_FILE)


def open_readonly_db(db_path: str) -> sqlite3.Connection:
    """Open SQLite strictly read-only without creating files or running migrations."""
    if not os.path.isfile(db_path):
        raise FileNotFoundError(f"SQLite ledger not found: {db_path}")
    encoded = urllib.parse.quote(os.path.abspath(db_path))
    conn = sqlite3.connect(f"file:{encoded}?mode=ro", uri=True, timeout=5)
    conn.row_factory = sqlite3.Row
    return conn


def existing_tables(conn: sqlite3.Connection) -> set[str]:
    return {
        row[0]
        for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")
    }


def fetch_json_retry(
    url: str,
    timeout: int = 20,
    max_attempts: int = 4,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> Any:
    """GET public JSON with bounded retry honoring Retry-After on HTTP 429/503."""
    last_error: Optional[Exception] = None
    for attempt in range(max_attempts):
        req = urllib.request.Request(
            url,
            headers={"User-Agent": USER_AGENT, "Accept": "application/json"},
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            last_error = exc
            if exc.code in (429, 503) and attempt + 1 < max_attempts:
                retry_after = exc.headers.get("Retry-After") if exc.headers else None
                wait_s = 0.7 * (attempt + 1)
                if retry_after:
                    try:
                        wait_s = min(max(float(retry_after), 0.2), 15.0)
                    except ValueError:
                        pass
                sleep_fn(wait_s)
                continue
            raise
        except urllib.error.URLError as exc:
            last_error = exc
            if attempt + 1 < max_attempts:
                sleep_fn(0.7 * (attempt + 1))
                continue
            raise
    assert last_error is not None
    raise last_error


def fetch_v2_positions(
    user_address: str,
    status: str,
    max_pages: int = 10,
    fetcher: Callable[[str], Any] = fetch_json_retry,
) -> list[dict[str, Any]]:
    """Fetch cursor-paginated Polymarket Data API v2 positions for one status."""
    out: list[dict[str, Any]] = []
    cursor: Optional[str] = None
    for _ in range(max_pages):
        params: dict[str, str] = {
            "user": user_address,
            "limit": "500",
            "status": status,
        }
        if cursor:
            params["cursor"] = cursor
        url = f"{DATA_API_BASE}/v2/positions?{urllib.parse.urlencode(params)}"
        resp = fetcher(url)
        rows = resp.get("data") if isinstance(resp, dict) else resp
        if not rows:
            break
        out.extend(rows)
        pag = resp.get("pagination") if isinstance(resp, dict) else None
        if not isinstance(pag, dict) or not pag.get("has_more") or not pag.get("next_cursor"):
            break
        cursor = str(pag["next_cursor"])
    return out


def fetch_v2_trades(
    user_address: str,
    max_pages: int = 8,
    fetcher: Callable[[str], Any] = fetch_json_retry,
) -> list[dict[str, Any]]:
    """Fetch cursor-paginated Polymarket Data API v2 trades."""
    out: list[dict[str, Any]] = []
    cursor: Optional[str] = None
    for _ in range(max_pages):
        params: dict[str, str] = {"user": user_address, "limit": "1000"}
        if cursor:
            params["cursor"] = cursor
        url = f"{DATA_API_BASE}/v2/trades?{urllib.parse.urlencode(params)}"
        resp = fetcher(url)
        rows = resp.get("data") if isinstance(resp, dict) else resp
        if not rows:
            break
        out.extend(rows)
        pag = resp.get("pagination") if isinstance(resp, dict) else None
        if not isinstance(pag, dict) or not pag.get("has_more") or not pag.get("next_cursor"):
            break
        cursor = str(pag["next_cursor"])
    return out


def fetch_clob_markets(
    condition_ids: Iterable[str],
    workers: int = 6,
    fetcher: Callable[[str], Any] = fetch_json_retry,
) -> tuple[dict[str, dict[str, Any]], dict[str, str]]:
    """Fetch authoritative CLOB market settlement metadata by condition_id.

    Returns (token_info_by_token_id, errors_by_condition_id).
    Never fabricates a price or outcome for a failed condition lookup.
    """
    unique_cids = sorted({cid for cid in condition_ids if cid})
    if not unique_cids:
        return {}, {}

    def _one(cid: str) -> tuple[str, Any, Optional[str]]:
        url = f"{CLOB_API_BASE}/markets/{urllib.parse.quote(cid)}"
        try:
            return cid, fetcher(url), None
        except Exception as exc:  # noqa: BLE001
            return cid, None, str(exc)

    token_info: dict[str, dict[str, Any]] = {}
    errors: dict[str, str] = {}
    max_workers = max(1, min(workers, len(unique_cids)))
    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        for cid, market, err in pool.map(_one, unique_cids):
            if err or not isinstance(market, dict):
                errors[cid] = err or "non-object market response"
                continue
            tokens = market.get("tokens") or []
            any_winner = any(bool(tok.get("winner")) for tok in tokens)
            closed = bool(market.get("closed"))
            question = str(market.get("question") or "")
            for tok in tokens:
                tid = str(tok.get("token_id") or "")
                if not tid:
                    continue
                winner = bool(tok.get("winner"))
                raw_price = parse_optional_dec(tok.get("price"))
                final_price = (ONE if winner else ZERO) if any_winner else raw_price
                token_info[tid] = {
                    "condition_id": cid,
                    "price": final_price,
                    "raw_price": raw_price,
                    "winner": winner,
                    "resolved": any_winner,
                    "closed": closed,
                    "outcome": str(tok.get("outcome") or "?"),
                    "question": question,
                }
    return token_info, errors


def price_bucket(price: Decimal) -> str:
    if price < PRICE_LOW_BOUND:
        return "<0.35"
    if price >= PRICE_HIGH_BOUND:
        return ">=0.65"
    return "0.35-0.65"


def load_ledger_data(
    conn: sqlite3.Connection,
    since: Optional[str] = None,
    until: Optional[str] = None,
    leader_filter: Optional[str] = None,
) -> dict[str, Any]:
    """Read all required tables from a SQLite ledger strictly read-only."""
    tables = existing_tables(conn)

    schema_version = None
    if "_sqlx_migrations" in tables:
        row = conn.execute("SELECT MAX(version) FROM _sqlx_migrations").fetchone()
        schema_version = row[0] if row else None

    account_row = conn.execute("SELECT * FROM accounts ORDER BY id LIMIT 1").fetchone()
    account = dict(account_row) if account_row else {}

    cash_snapshot = None
    if "venue_cash_cache_state" in tables:
        row = conn.execute(
            "SELECT account_id, observed_balance, observed_allowance, observed_issued_at_ms, "
            "last_failure_reason, last_failure_at_ms FROM venue_cash_cache_state LIMIT 1"
        ).fetchone()
        cash_snapshot = dict(row) if row else None

    open_cases = []
    if "reconciliation_cases" in tables:
        open_cases = [
            dict(r)
            for r in conn.execute(
                "SELECT id, case_type, intent_id, detail, opened_at "
                "FROM reconciliation_cases WHERE resolved_at IS NULL ORDER BY id"
            )
        ]

    fuses = []
    if "persistent_execution_fuse" in tables:
        fuses = [dict(r) for r in conn.execute("SELECT * FROM persistent_execution_fuse")]

    leaders = [
        dict(r)
        for r in conn.execute(
            "SELECT l.id, l.label, l.enabled, l.activation_at, p.* "
            "FROM leader_config l LEFT JOIN leader_policy p ON p.leader_id = l.id "
            "ORDER BY l.id"
        )
    ]

    clauses = ["1=1"]
    params: list[Any] = []
    if since:
        clauses.append("ci.created_at >= ?")
        params.append(since)
    if until:
        clauses.append("ci.created_at <= ?")
        params.append(until)
    if leader_filter:
        clauses.append("l.label = ?")
        params.append(leader_filter)

    intents = [
        dict(r)
        for r in conn.execute(
            "SELECT ci.id AS intent_id, ci.account_id, ci.event_id, ci.token_id, "
            "ci.status AS intent_status, ci.rejection_reason, ci.planned_price, "
            "ci.created_at, e.leader_id, l.label AS leader_label, e.side, "
            "e.price AS leader_price, e.size AS leader_size, e.occurred_at, e.condition_id "
            "FROM copy_intents ci "
            "JOIN leader_events e ON e.id = ci.event_id "
            "JOIN leader_config l ON l.id = e.leader_id "
            f"WHERE {' AND '.join(clauses)} "
            "ORDER BY ci.id",
            params,
        )
    ]

    attempts_by_intent: dict[int, list[dict[str, Any]]] = {}
    for r in conn.execute(
        "SELECT id, intent_id, status, accounted_filled_qty, receipt_json, envelope_json, created_at "
        "FROM order_attempts ORDER BY id"
    ):
        attempts_by_intent.setdefault(r["intent_id"], []).append(dict(r))

    watermarks: dict[int, tuple[Decimal, Decimal]] = {}
    if "venue_cash_receipt_watermarks" in tables:
        for r in conn.execute("SELECT attempt_id, principal, fee FROM venue_cash_receipt_watermarks"):
            watermarks[int(r["attempt_id"])] = (dec(r["principal"]), dec(r["fee"]))

    confirmed_members: dict[int, tuple[Decimal, Decimal]] = {}
    if "user_trade_members" in tables:
        for r in conn.execute(
            "SELECT attempt_id, identity_json FROM user_trade_members WHERE confirmed = 1"
        ):
            try:
                idj = json.loads(r["identity_json"] or "[]")
            except ValueError:
                continue
            if isinstance(idj, list) and len(idj) >= 6:
                price = dec(idj[4])
                qty = dec(idj[5])
                if price > ZERO and qty > ZERO:
                    aid = int(r["attempt_id"])
                    prev_q, prev_u = confirmed_members.get(aid, (ZERO, ZERO))
                    confirmed_members[aid] = (prev_q + qty, prev_u + qty * price)

    lot_clauses = ["CAST(pl.qty AS REAL) >= 0.01"]
    lot_params: list[Any] = []
    if leader_filter:
        lot_clauses.append("l.label = ?")
        lot_params.append(leader_filter)
    lots = [
        dict(r)
        for r in conn.execute(
            "SELECT l.label AS leader_label, pl.leader_id, pl.token_id, pl.qty, pl.updated_at "
            "FROM position_lots pl JOIN leader_config l ON l.id = pl.leader_id "
            f"WHERE {' AND '.join(lot_clauses)} ORDER BY l.label, CAST(pl.qty AS REAL) DESC",
            lot_params,
        )
    ]

    # Map token_id -> condition_id from leader_events for position_lots that may predate --since
    lot_token_cids: dict[str, str] = {}
    if lots:
        for r in conn.execute(
            "SELECT DISTINCT token_id, condition_id FROM leader_events "
            "WHERE token_id IS NOT NULL AND condition_id IS NOT NULL"
        ):
            lot_token_cids[str(r["token_id"])] = str(r["condition_id"])

    ev_range = dict(
        conn.execute(
            "SELECT COUNT(*) AS n, MIN(occurred_at) AS first_at, MAX(occurred_at) AS last_at "
            "FROM leader_events"
        ).fetchone()
    )

    return {
        "schema_version": schema_version,
        "account": account,
        "cash_snapshot": cash_snapshot,
        "open_cases": open_cases,
        "fuses": fuses,
        "leaders": leaders,
        "intents": intents,
        "attempts_by_intent": attempts_by_intent,
        "watermarks": watermarks,
        "confirmed_members": confirmed_members,
        "lots": lots,
        "lot_token_cids": lot_token_cids,
        "event_range": ev_range,
    }


def resolve_attempt_cashflow(
    attempt: dict[str, Any],
    side: str,
    watermarks: dict[int, tuple[Decimal, Decimal]],
    confirmed_members: dict[int, tuple[Decimal, Decimal]],
) -> tuple[Decimal, Decimal, str, str]:
    """Return (usdc_principal, fee_usdc, order_type, source_label) using exact Decimals."""
    aid = int(attempt["id"])
    qty = dec(attempt.get("accounted_filled_qty"))
    try:
        env = json.loads(attempt.get("envelope_json") or "{}")
    except ValueError:
        env = {}
    otype = str(env.get("order_type") or "?")

    if side == "BUY" and aid in watermarks and watermarks[aid][0] > ZERO:
        principal, fee = watermarks[aid]
        return principal, fee, otype, "watermark"

    if aid in confirmed_members:
        m_qty, m_usdc = confirmed_members[aid]
        if m_qty > ZERO and abs(m_qty - qty) <= DUST_QTY:
            return m_usdc, ZERO, otype, "confirmed_members"

    return qty * dec(env.get("price")), ZERO, otype, "envelope_price"


def compute_leader_pnl(
    intents: list[dict[str, Any]],
    attempts_by_intent: dict[int, list[dict[str, Any]]],
    watermarks: dict[int, tuple[Decimal, Decimal]],
    confirmed_members: dict[int, tuple[Decimal, Decimal]],
    token_info: dict[str, dict[str, Any]],
    pos_by_token: dict[str, dict[str, Any]],
    counterfactual_usdc: Decimal = Decimal("50"),
) -> tuple[dict[str, dict[str, Any]], dict[str, int]]:
    """Compute exact per-leader cashflows, slippage, price-bucket PnL, and counterfactuals."""
    leader_stats: dict[str, dict[str, Any]] = {}
    leader_tokens: dict[tuple[str, str], dict[str, Any]] = {}
    cashflow_sources: dict[str, int] = {}

    for it in intents:
        lbl = str(it["leader_label"])
        side = str(it["side"]).upper()
        tid = str(it["token_id"])
        lp = dec(it["leader_price"])
        st = leader_stats.setdefault(
            lbl,
            {
                "buy_intents": 0,
                "buy_filled": 0,
                "sell_intents": 0,
                "sell_filled": 0,
                "buy_usdc": ZERO,
                "buy_qty": ZERO,
                "buy_leader_equiv": ZERO,
                "sell_usdc": ZERO,
                "sell_qty": ZERO,
                "sell_leader_equiv": ZERO,
                "fees": ZERO,
                "by_order_type": {},
            },
        )
        if side == "BUY":
            st["buy_intents"] += 1
        else:
            st["sell_intents"] += 1

        filled_any = False
        for att in attempts_by_intent.get(int(it["intent_id"]), []):
            qty = dec(att.get("accounted_filled_qty"))
            if qty <= ZERO:
                continue
            filled_any = True
            usdc, fee, otype, src = resolve_attempt_cashflow(
                att, side, watermarks, confirmed_members
            )
            cashflow_sources[src] = cashflow_sources.get(src, 0) + 1
            st["fees"] += fee

            ot_entry = st["by_order_type"].setdefault(
                f"{side}_{otype}",
                {"fills": 0, "qty": ZERO, "usdc": ZERO, "leader_equiv": ZERO},
            )
            ot_entry["fills"] += 1
            ot_entry["qty"] += qty
            ot_entry["usdc"] += usdc
            ot_entry["leader_equiv"] += qty * lp

            lt = leader_tokens.setdefault(
                (lbl, tid),
                {
                    "buy_qty": ZERO,
                    "buy_usdc": ZERO,
                    "sell_qty": ZERO,
                    "sell_usdc": ZERO,
                    "fees": ZERO,
                    "first_lp": lp,
                },
            )
            lt["fees"] += fee
            if side == "BUY":
                st["buy_usdc"] += usdc
                st["buy_qty"] += qty
                st["buy_leader_equiv"] += qty * lp
                lt["buy_qty"] += qty
                lt["buy_usdc"] += usdc
            else:
                st["sell_usdc"] += usdc
                st["sell_qty"] += qty
                st["sell_leader_equiv"] += qty * lp
                lt["sell_qty"] += qty
                lt["sell_usdc"] += usdc

        if filled_any:
            if side == "BUY":
                st["buy_filled"] += 1
            else:
                st["sell_filled"] += 1

    results: dict[str, dict[str, Any]] = {}
    for lbl, st in sorted(leader_stats.items()):
        resolved_payout = ZERO
        open_mark = ZERO
        wins = losses = sold_out = open_tokens = unknown_tokens = 0
        cf_pnl = ZERO
        cf_count = 0
        buckets: dict[str, dict[str, Any]] = {
            "<0.35": {"n": 0, "held_wins": 0, "spent": ZERO, "net_pnl": ZERO, "unknown": 0},
            "0.35-0.65": {"n": 0, "held_wins": 0, "spent": ZERO, "net_pnl": ZERO, "unknown": 0},
            ">=0.65": {"n": 0, "held_wins": 0, "spent": ZERO, "net_pnl": ZERO, "unknown": 0},
        }

        for (l2, tid), lt in leader_tokens.items():
            if l2 != lbl:
                continue
            rem = max(lt["buy_qty"] - lt["sell_qty"], ZERO)
            ti = token_info.get(tid)
            pos = pos_by_token.get(tid)
            val = ZERO
            is_unknown = False

            if rem < DUST_QTY:
                sold_out += 1
            elif ti and ti["resolved"] and ti["price"] is not None:
                val = rem * ti["price"]
                resolved_payout += val
                if ti["winner"]:
                    wins += 1
                else:
                    losses += 1
            elif pos and pos.get("redeemable"):
                cp = dec(pos.get("current_price"))
                val = rem * cp
                resolved_payout += val
                if cp >= Decimal("0.5"):
                    wins += 1
                else:
                    losses += 1
            elif pos and parse_optional_dec(pos.get("current_price")) is not None:
                val = rem * dec(pos.get("current_price"))
                open_mark += val
                open_tokens += 1
            elif ti and ti["price"] is not None:
                val = rem * ti["price"]
                open_mark += val
                open_tokens += 1
            else:
                unknown_tokens += 1
                is_unknown = True

            avg_entry = (lt["buy_usdc"] / lt["buy_qty"]) if lt["buy_qty"] > ZERO else lt["first_lp"]
            bk = buckets[price_bucket(avg_entry)]
            bk["n"] += 1
            bk["spent"] += lt["buy_usdc"]
            if is_unknown:
                bk["unknown"] += 1
            else:
                bk["net_pnl"] += lt["sell_usdc"] + val - lt["buy_usdc"] - lt["fees"]
                if rem >= DUST_QTY and ti and ti["resolved"] and ti["winner"]:
                    bk["held_wins"] += 1

            if ti and ti["resolved"] and ti["price"] is not None and avg_entry > ZERO:
                cf_count += 1
                cf_pnl += (counterfactual_usdc / avg_entry) * ti["price"] - counterfactual_usdc

        total_spent = st["buy_usdc"] + st["fees"]
        total_value = st["sell_usdc"] + resolved_payout + open_mark
        net_pnl = total_value - total_spent
        roi_pct = (net_pnl / total_spent * HUNDRED) if total_spent > ZERO else ZERO
        cf_roi_pct = (
            (cf_pnl / (counterfactual_usdc * cf_count) * HUNDRED)
            if cf_count > 0 and counterfactual_usdc > ZERO
            else ZERO
        )
        resolved_total = wins + losses
        win_rate_pct = (Decimal(wins) / Decimal(resolved_total) * HUNDRED) if resolved_total else ZERO

        results[lbl] = {
            "buy_intents": st["buy_intents"],
            "buy_filled": st["buy_filled"],
            "sell_intents": st["sell_intents"],
            "sell_filled": st["sell_filled"],
            "buy_usdc": st["buy_usdc"],
            "buy_leader_equiv": st["buy_leader_equiv"],
            "buy_slippage_usdc": st["buy_usdc"] - st["buy_leader_equiv"],
            "sell_usdc": st["sell_usdc"],
            "sell_leader_equiv": st["sell_leader_equiv"],
            "sell_slippage_usdc": st["sell_leader_equiv"] - st["sell_usdc"],
            "fees_usdc": st["fees"],
            "resolved_payout_usdc": resolved_payout,
            "open_mark_usdc": open_mark,
            "wins": wins,
            "losses": losses,
            "win_rate_pct": win_rate_pct,
            "sold_out_tokens": sold_out,
            "open_tokens": open_tokens,
            "unknown_tokens": unknown_tokens,
            "net_pnl_usdc": net_pnl,
            "roi_pct": roi_pct,
            "counterfactual_fixed_usdc": counterfactual_usdc,
            "counterfactual_resolved_count": cf_count,
            "counterfactual_pnl_usdc": cf_pnl,
            "counterfactual_roi_pct": cf_roi_pct,
            "by_order_type": st["by_order_type"],
            "price_buckets": buckets,
        }

    return results, cashflow_sources


def classify_buy_intent(
    intent: dict[str, Any],
    attempts: list[dict[str, Any]],
) -> str:
    filled_qty = sum((dec(a.get("accounted_filled_qty")) for a in attempts), ZERO)
    otypes = []
    filled_otypes = []
    for a in attempts:
        try:
            ot = str(json.loads(a.get("envelope_json") or "{}").get("order_type") or "?")
        except ValueError:
            ot = "?"
        otypes.append(ot)
        if dec(a.get("accounted_filled_qty")) > ZERO:
            filled_otypes.append(ot)

    reason = str(intent.get("rejection_reason") or "")
    status = str(intent.get("intent_status") or "")

    if filled_qty > ZERO:
        return f"FILLED_{filled_otypes[-1]}"
    if "GTD" in reason or "GTD" in otypes:
        return "UNFILLED_GTD"
    if "deadline" in reason:
        return "CANCELLED_DEADLINE"
    if "signal age" in reason:
        return "REJECTED_SIGNAL_AGE"
    if "first buy" in reason:
        return "REJECTED_FIRST_BUY_RULE"
    if "collateral" in reason or "budget" in reason:
        return "REJECTED_NO_COLLATERAL"
    if "market direction" in reason or "market entry" in reason:
        return "REJECTED_MARKET_SLOT"
    return f"OTHER_{status}"


def compute_adverse_selection(
    intents: list[dict[str, Any]],
    attempts_by_intent: dict[int, list[dict[str, Any]]],
    token_info: dict[str, dict[str, Any]],
) -> list[dict[str, Any]]:
    """Compare equal-$100-notional post-signal EV across BUY intent outcome categories.

    Deduplicates by unique (leader, category, token_id) so repeated signals on one
    market do not distort category averages.
    """
    buckets: dict[tuple[str, str], dict[str, Any]] = {}
    seen: set[tuple[str, str, str]] = set()

    for it in intents:
        if str(it["side"]).upper() != "BUY":
            continue
        lbl = str(it["leader_label"])
        tid = str(it["token_id"])
        lp = dec(it["leader_price"])
        if lp <= ZERO or lp >= ONE:
            continue
        cat = classify_buy_intent(it, attempts_by_intent.get(int(it["intent_id"]), []))
        key_dup = (lbl, cat, tid)
        if key_dup in seen:
            continue
        seen.add(key_dup)

        ti = token_info.get(tid)
        b = buckets.setdefault(
            (lbl, cat),
            {
                "leader": lbl,
                "category": cat,
                "tokens": 0,
                "resolved": 0,
                "unknown": 0,
                "wins": 0,
                "losses": 0,
                "sum_lp": ZERO,
                "sum_dp": ZERO,
                "sum_ev_res": ZERO,
            },
        )
        b["tokens"] += 1
        b["sum_lp"] += lp
        if not ti or ti["price"] is None:
            b["unknown"] += 1
            continue
        b["sum_dp"] += ti["price"] - lp
        if ti["resolved"]:
            b["resolved"] += 1
            eq_ev = (HUNDRED / lp) * ti["price"] - HUNDRED
            b["sum_ev_res"] += eq_ev
            if ti["winner"]:
                b["wins"] += 1
            else:
                b["losses"] += 1

    rows: list[dict[str, Any]] = []
    for _, b in sorted(buckets.items()):
        known_n = b["tokens"] - b["unknown"]
        res_n = b["resolved"]
        rows.append(
            {
                "leader": b["leader"],
                "category": b["category"],
                "tokens": b["tokens"],
                "resolved": res_n,
                "unknown": b["unknown"],
                "wins": b["wins"],
                "losses": b["losses"],
                "win_rate_pct": (Decimal(b["wins"]) / Decimal(res_n) * HUNDRED) if res_n else ZERO,
                "avg_leader_price": b["sum_lp"] / Decimal(b["tokens"]),
                "avg_price_change": (b["sum_dp"] / Decimal(known_n)) if known_n else ZERO,
                "ev_resolved_pct": (b["sum_ev_res"] / Decimal(res_n)) if res_n else ZERO,
            }
        )
    return rows


def summarize_redeemable(
    open_positions: list[dict[str, Any]],
    redeemable_positions: list[dict[str, Any]],
) -> dict[str, Any]:
    """Separate redeemable winning USDC, $0 losing redeemable items, and live open positions."""
    winners: list[dict[str, Any]] = []
    losers_count = 0
    losers_cost = ZERO
    losers_shares = ZERO

    for p in redeemable_positions:
        sz = dec(p.get("current_size"))
        cv = dec(p.get("current_value"))
        cp = dec(p.get("current_price"))
        cost = dec(p.get("total_cost_usdc"))
        if sz < Decimal("0.001"):
            continue
        if cv > DUST_QTY or cp >= Decimal("0.5"):
            winners.append(
                {
                    "token_id": str(p.get("token_id") or ""),
                    "title": str(p.get("title") or ""),
                    "outcome": str(p.get("outcome") or "?"),
                    "shares": sz,
                    "current_value_usdc": cv,
                    "cost_usdc": cost,
                    "total_pnl_usdc": dec(p.get("total_pnl")),
                    "end_date": str(p.get("end_date") or ""),
                }
            )
        else:
            losers_count += 1
            losers_cost += cost
            losers_shares += sz

    winners.sort(key=lambda item: item["current_value_usdc"], reverse=True)

    redeemable_ids = {
        str(p.get("token_id") or "") for p in redeemable_positions if p.get("token_id")
    }
    live_open = [
        {
            "token_id": str(p.get("token_id") or ""),
            "title": str(p.get("title") or ""),
            "outcome": str(p.get("outcome") or "?"),
            "shares": dec(p.get("current_size")),
            "current_price": dec(p.get("current_price")),
            "current_value_usdc": dec(p.get("current_value")),
            "cost_usdc": dec(p.get("total_cost_usdc")),
            "unrealized_pnl_usdc": dec(p.get("unrealized_pnl")),
        }
        for p in open_positions
        if dec(p.get("current_size")) >= Decimal("0.001")
        and not p.get("redeemable")
        and str(p.get("token_id") or "") not in redeemable_ids
    ]
    live_open.sort(key=lambda item: item["current_value_usdc"], reverse=True)

    return {
        "redeemable_winners_count": len(winners),
        "redeemable_winners_value_usdc": sum((w["current_value_usdc"] for w in winners), ZERO),
        "redeemable_winners_shares": sum((w["shares"] for w in winners), ZERO),
        "redeemable_winners": winners,
        "redeemable_losers_count": losers_count,
        "redeemable_losers_cost_usdc": losers_cost,
        "redeemable_losers_shares": losers_shares,
        "live_open_count": len(live_open),
        "live_open_value_usdc": sum((item["current_value_usdc"] for item in live_open), ZERO),
        "live_open_cost_usdc": sum((item["cost_usdc"] for item in live_open), ZERO),
        "live_open": live_open,
    }


def audit_position_lots(
    lots: list[dict[str, Any]],
    token_info: dict[str, dict[str, Any]],
    pos_by_token: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    """Classify non-dust SQLite position_lots into resolved dead lots vs live lots."""
    res_win_unredeemed = res_win_redeemed = res_losers = live = unknown = 0
    res_win_shares = res_lose_shares = live_shares = ZERO

    for lot in lots:
        tid = str(lot["token_id"])
        qty = dec(lot["qty"])
        ti = token_info.get(tid)
        pos = pos_by_token.get(tid)

        if ti and ti["resolved"]:
            if ti["winner"]:
                res_win_shares += qty
                if pos and pos.get("redeemable"):
                    res_win_unredeemed += 1
                else:
                    res_win_redeemed += 1
            else:
                res_losers += 1
                res_lose_shares += qty
        elif pos and pos.get("redeemable"):
            if dec(pos.get("current_price")) >= Decimal("0.5"):
                res_win_unredeemed += 1
                res_win_shares += qty
            else:
                res_losers += 1
                res_lose_shares += qty
        elif ti:
            live += 1
            live_shares += qty
        else:
            unknown += 1

    return {
        "total_non_dust_lots": len(lots),
        "resolved_winners_unredeemed": res_win_unredeemed,
        "resolved_winners_already_redeemed": res_win_redeemed,
        "resolved_winners_shares": res_win_shares,
        "resolved_losers": res_losers,
        "resolved_losers_shares": res_lose_shares,
        "live_unresolved": live,
        "live_unresolved_shares": live_shares,
        "unknown": unknown,
    }


def first_buys_by_token(trades: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """Chronological first BUY trade per token."""
    def _ts_key(t: dict[str, Any]) -> tuple[int, str]:
        raw = t.get("timestamp") or t.get("match_time") or t.get("created_at") or 0
        try:
            return (0, f"{int(raw):020d}")
        except (ValueError, TypeError):
            return (1, str(raw))

    first_buy: dict[str, dict[str, Any]] = {}
    for tr in sorted(trades, key=_ts_key):
        if str(tr.get("side") or "").upper() != "BUY":
            continue
        tid = str(tr.get("token_id") or tr.get("asset") or "")
        if not tid or tid in first_buy:
            continue
        first_buy[tid] = tr
    return first_buy


def sample_condition_ids(condition_ids: Iterable[str], max_markets: Optional[int]) -> list[str]:
    """Deterministic, order-independent sample (by SHA-256 of the condition id)."""
    unique = sorted({cid for cid in condition_ids if cid})
    if max_markets is None or max_markets <= 0 or len(unique) <= max_markets:
        return unique
    ranked = sorted(unique, key=lambda cid: hashlib.sha256(cid.encode("utf-8")).hexdigest())
    return sorted(ranked[:max_markets])


def backtest_first_buys(
    trades: list[dict[str, Any]],
    settlement_by_token: dict[str, dict[str, Any]],
    thresholds: list[Decimal],
    fixed_shares: Decimal = Decimal("100"),
    fixed_usdc: Decimal = Decimal("50"),
) -> dict[str, Any]:
    """Compare sizing & thresholds over chronological first BUYs.

    Outcomes come only from authoritative market settlement (``fetch_clob_markets``
    token info with ``resolved`` and a 0/1 ``price``). Positions are never used:
    the Data API position listing is ranked by PnL and truncated, so losing
    positions fall off the end and would bias the win rate upward.
    """
    first_buy = first_buys_by_token(trades)

    resolved_items: list[dict[str, Any]] = []
    for tid, tr in first_buy.items():
        info = settlement_by_token.get(tid)
        if not info or not info.get("resolved"):
            continue
        cp = info.get("price")
        if cp not in (ZERO, ONE):
            continue
        lp = dec(tr.get("price"))
        sz = dec(tr.get("size"))
        if lp <= ZERO or lp >= ONE or sz <= ZERO:
            continue
        resolved_items.append(
            {
                "token_id": tid,
                "price": lp,
                "size": sz,
                "notional": lp * sz,
                "final": cp,
                "win": cp == ONE,
            }
        )

    summaries: list[dict[str, Any]] = []
    for threshold in thresholds:
        items = [x for x in resolved_items if x["notional"] >= threshold]
        n = len(items)
        if n == 0:
            summaries.append({"threshold_usdc": threshold, "markets": 0})
            continue
        wins = sum(1 for x in items if x["win"])
        sh_cost = sum((fixed_shares * x["price"] for x in items), ZERO)
        sh_pay = sum((fixed_shares * x["final"] for x in items), ZERO)
        sh_pnl = sh_pay - sh_cost
        sh_roi = (sh_pnl / sh_cost * HUNDRED) if sh_cost > ZERO else ZERO
        avg_bet = sh_cost / Decimal(n)

        usdc_cost = fixed_usdc * Decimal(n)
        usdc_pay = sum(((fixed_usdc / x["price"]) * x["final"] for x in items), ZERO)
        usdc_pnl = usdc_pay - usdc_cost
        usdc_roi = (usdc_pnl / usdc_cost * HUNDRED) if usdc_cost > ZERO else ZERO
        same_cap_pnl = (usdc_pnl / fixed_usdc) * avg_bet if fixed_usdc > ZERO else ZERO

        bk_out: dict[str, dict[str, Any]] = {}
        for bk_name in ("<0.35", "0.35-0.65", ">=0.65"):
            sub = [x for x in items if price_bucket(x["price"]) == bk_name]
            if not sub:
                continue
            bw = sum(1 for x in sub if x["win"])
            bc1 = sum((fixed_shares * x["price"] for x in sub), ZERO)
            bp1 = sum((fixed_shares * x["final"] for x in sub), ZERO) - bc1
            bc2 = fixed_usdc * Decimal(len(sub))
            bp2 = sum(((fixed_usdc / x["price"]) * x["final"] for x in sub), ZERO) - bc2
            bk_out[bk_name] = {
                "markets": len(sub),
                "win_rate_pct": Decimal(bw) / Decimal(len(sub)) * HUNDRED,
                "fixed_shares_spent": bc1,
                "fixed_shares_pnl": bp1,
                "fixed_shares_roi_pct": (bp1 / bc1 * HUNDRED) if bc1 > ZERO else ZERO,
                "fixed_usdc_pnl": bp2,
                "fixed_usdc_roi_pct": (bp2 / bc2 * HUNDRED) if bc2 > ZERO else ZERO,
            }

        summaries.append(
            {
                "threshold_usdc": threshold,
                "markets": n,
                "wins": wins,
                "losses": n - wins,
                "win_rate_pct": Decimal(wins) / Decimal(n) * HUNDRED,
                "fixed_shares": fixed_shares,
                "fixed_shares_spent_usdc": sh_cost,
                "fixed_shares_pnl_usdc": sh_pnl,
                "fixed_shares_roi_pct": sh_roi,
                "avg_bet_usdc": avg_bet,
                "fixed_usdc": fixed_usdc,
                "fixed_usdc_spent_usdc": usdc_cost,
                "fixed_usdc_pnl_usdc": usdc_pnl,
                "fixed_usdc_roi_pct": usdc_roi,
                "same_capital_fixed_usdc_pnl": same_cap_pnl,
                "price_buckets": bk_out,
            }
        )

    return {
        "trades_fetched": len(trades),
        "unique_first_buy_tokens": len(first_buy),
        "resolved_first_buy_tokens": len(resolved_items),
        "thresholds": summaries,
    }


def _json_default(obj: Any) -> Any:
    if isinstance(obj, Decimal):
        return str(obj)
    raise TypeError(f"not JSON serializable: {type(obj).__name__}")


def format_ledger_report(report: dict[str, Any], show_full_address: bool = False) -> str:
    lines: list[str] = []
    meta = report["meta"]
    lines.append("=== Polycopy Read-Only PnL & Health Audit ===")
    lines.append(
        f"DB: {meta['db_path']} (schema={meta['schema_version']}) | "
        f"Account: {mask_address(meta['funder_address'], show_full_address)} | "
        f"Strategy: {meta['execution_strategy']}"
    )
    if meta.get("observed_balance") is not None:
        lines.append(
            f"Cash Cache Balance: ${dec(meta['observed_balance']):.2f} | "
            f"Open Cases: {meta['open_cases_count']} | Fuses: {meta['fuses_count']}"
        )
    else:
        lines.append(
            f"Cash Cache Balance: (unavailable) | "
            f"Open Cases: {meta['open_cases_count']} | Fuses: {meta['fuses_count']}"
        )
    if meta["offline"]:
        lines.append("Mode: OFFLINE (market settlement and Polymarket API checks skipped)")
    else:
        lines.append(
            f"CLOB Markets Fetched: {meta['clob_conditions_ok']}/{meta['clob_conditions_total']} "
            f"(errors={meta['clob_conditions_errors']})"
        )

    lines.append("\n--- 1. Per-Leader PnL & Slippage ---")
    for lbl, st in report["leaders_pnl"].items():
        lines.append(
            f"\nLeader: {lbl} | BUY {st['buy_filled']}/{st['buy_intents']} filled | "
            f"SELL {st['sell_filled']}/{st['sell_intents']} filled"
        )
        lines.append(
            f"  Spent: ${st['buy_usdc']:.2f} (vs leader {st['buy_slippage_usdc']:+.2f}, "
            f"fees ${st['fees_usdc']:.2f}) | Sell: ${st['sell_usdc']:.2f} "
            f"(slip {st['sell_slippage_usdc']:+.2f})"
        )
        lines.append(
            f"  Resolved: W/L={st['wins']}/{st['losses']} (WR {st['win_rate_pct']:.1f}%) "
            f"payout=${st['resolved_payout_usdc']:.2f} | SoldOut={st['sold_out_tokens']} | "
            f"Open={st['open_tokens']} (${st['open_mark_usdc']:.2f}) | Unknown={st['unknown_tokens']}"
        )
        unknown_note = (
            f" [INCOMPLETE: {st['unknown_tokens']} unknown tokens excluded from payout/mark]"
            if st["unknown_tokens"] > 0
            else ""
        )
        lines.append(
            f"  NET PNL: ${st['net_pnl_usdc']:+.2f} (ROI {st['roi_pct']:+.2f}%){unknown_note}"
        )
        if st["counterfactual_resolved_count"] > 0:
            lines.append(
                f"  Counterfactual fixed ${st['counterfactual_fixed_usdc']:.0f}/token held "
                f"(n={st['counterfactual_resolved_count']}): "
                f"${st['counterfactual_pnl_usdc']:+.2f} (ROI {st['counterfactual_roi_pct']:+.2f}%)"
            )
        for bk_name in ("<0.35", "0.35-0.65", ">=0.65"):
            bk = st["price_buckets"][bk_name]
            if bk["n"] == 0:
                continue
            bk_roi = (bk["net_pnl"] / bk["spent"] * HUNDRED) if bk["spent"] > ZERO else ZERO
            unk_s = f" unk={bk['unknown']}" if bk["unknown"] else ""
            lines.append(
                f"    [{bk_name:9s}] n={bk['n']:3d} spent=${bk['spent']:8.2f} "
                f"pnl=${bk['net_pnl']:+8.2f} (ROI {bk_roi:+6.1f}%){unk_s}"
            )

    lines.append("\n--- 2. BUY Signal Adverse Selection (Unique Tokens, $100 Equal Notional) ---")
    for row in report["adverse_selection"]:
        lines.append(
            f"  [{row['leader']:20s}] {row['category']:24s} | toks={row['tokens']:3d} "
            f"(res={row['resolved']:3d}, W/L={row['wins']:2d}/{row['losses']:2d}, "
            f"WR={row['win_rate_pct']:5.1f}%) | avg_lp={row['avg_leader_price']:.3f} "
            f"EV_res={row['ev_resolved_pct']:+6.1f}%"
        )

    lines.append("\n--- 3. Redeemable Capital & SQLite position_lots Audit ---")
    red = report.get("redeemable")
    if red is None:
        lines.append("  Polymarket v2/positions: skipped (offline or unavailable)")
    else:
        lines.append(
            f"  Redeemable WINNERS: {red['redeemable_winners_count']} positions, "
            f"${red['redeemable_winners_value_usdc']:.2f} USDC ({red['redeemable_winners_shares']:.2f} shares)"
        )
        for w in red["redeemable_winners"][:15]:
            lines.append(
                f"    + ${w['current_value_usdc']:7.2f} ({w['shares']:.2f} sh) | "
                f"{w['title']} [{w['outcome']}]"
            )
        lines.append(
            f"  Redeemable LOSERS ($0): {red['redeemable_losers_count']} positions "
            f"(orig cost ${red['redeemable_losers_cost_usdc']:.2f})"
        )
        lines.append(
            f"  Live Open Positions: {red['live_open_count']} positions, "
            f"mark=${red['live_open_value_usdc']:.2f} (cost=${red['live_open_cost_usdc']:.2f})"
        )

    la = report["lots_audit"]
    lines.append(
        f"  SQLite position_lots (>=0.01): total={la['total_non_dust_lots']} | "
        f"resolved_winners(unredeemed={la['resolved_winners_unredeemed']}, "
        f"already_redeemed={la['resolved_winners_already_redeemed']}) | "
        f"resolved_losers={la['resolved_losers']} | live={la['live_unresolved']} | "
        f"unknown={la['unknown']}"
    )
    return "\n".join(lines)


def format_history_report(report: dict[str, Any], show_full_address: bool = False) -> str:
    lines: list[str] = []
    lines.append("=== Leader Public First-BUY History Backtest (Read-Only) ===")
    lines.append(
        f"Leader: {report['leader']} ({mask_address(report['address'], show_full_address)}) | "
        f"Trades: {report['trades_fetched']} | Unique First-BUYs: {report['unique_first_buy_tokens']} | "
        f"Settled Matched: {report['resolved_first_buy_tokens']}"
    )
    st = report.get("settlement")
    if st:
        lines.append(
            f"Settlement: CLOB markets | conditions sampled {st['conditions_sampled']}/{st['conditions_total']} "
            f"| first-BUYs in sample {st['first_buys_in_sample']} | unresolved {st['unresolved']} "
            f"| lookup errors {st['lookup_errors']}"
        )
        if st["trade_window"]:
            lo, hi = st["trade_window"]
            fmt = lambda ts: datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%d")
            lines.append(f"Trade window: {fmt(lo)} -> {fmt(hi)} UTC")
        if st["conditions_sampled"] < st["conditions_total"]:
            lines.append(
                f"SAMPLED: deterministic subset of markets (raise --max-markets for full coverage)"
            )
        if st["lookup_errors"]:
            lines.append(
                f"INCOMPLETE: {st['lookup_errors']} market lookups failed and are excluded, not counted as losses"
            )
        if st["trade_pages_exhausted"]:
            lines.append(
                "TRUNCATED: trade pages exhausted; older history (and true first BUYs) may be missing"
            )
    for row in report["thresholds"]:
        th = row["threshold_usdc"]
        n = row["markets"]
        if n == 0:
            lines.append(f"\nThreshold >= ${th}: 0 settled markets")
            continue
        lines.append(
            f"\nThreshold >= ${th} (n={n}, W/L={row['wins']}/{row['losses']}, "
            f"WR={row['win_rate_pct']:.1f}%):"
        )
        lines.append(
            f"  Fixed {row['fixed_shares']} sh : spent=${row['fixed_shares_spent_usdc']:9.2f} "
            f"pnl=${row['fixed_shares_pnl_usdc']:+8.2f} (ROI {row['fixed_shares_roi_pct']:+6.2f}%) "
            f"[avg=${row['avg_bet_usdc']:.2f}]"
        )
        lines.append(
            f"  Fixed ${row['fixed_usdc']}   : spent=${row['fixed_usdc_spent_usdc']:9.2f} "
            f"pnl=${row['fixed_usdc_pnl_usdc']:+8.2f} (ROI {row['fixed_usdc_roi_pct']:+6.2f}%) "
            f"[same-capital pnl=${row['same_capital_fixed_usdc_pnl']:+8.2f}]"
        )
        for bk_name in ("<0.35", "0.35-0.65", ">=0.65"):
            bk = row["price_buckets"].get(bk_name)
            if not bk:
                continue
            lines.append(
                f"    [{bk_name:9s}] n={bk['markets']:3d} WR={bk['win_rate_pct']:5.1f}% | "
                f"fixed_sh=${bk['fixed_shares_pnl']:+8.1f} ({bk['fixed_shares_roi_pct']:+5.1f}%) | "
                f"fixed_usdc=${bk['fixed_usdc_pnl']:+8.1f} ({bk['fixed_usdc_roi_pct']:+5.1f}%)"
            )
    return "\n".join(lines)


def run_ledger_audit(
    db_path: str,
    since: Optional[str] = None,
    until: Optional[str] = None,
    leader_filter: Optional[str] = None,
    offline: bool = False,
    workers: int = 6,
    counterfactual_usdc: Decimal = Decimal("50"),
    fetcher: Callable[[str], Any] = fetch_json_retry,
) -> dict[str, Any]:
    conn = open_readonly_db(db_path)
    try:
        data = load_ledger_data(conn, since=since, until=until, leader_filter=leader_filter)
    finally:
        conn.close()

    acct = data["account"]
    funder_addr = str(acct.get("funder_address") or "")

    token_info: dict[str, dict[str, Any]] = {}
    clob_errors: dict[str, str] = {}
    open_pos: list[dict[str, Any]] = []
    redeem_pos: list[dict[str, Any]] = []
    redeem_summary: Optional[dict[str, Any]] = None

    condition_ids = {
        str(it["condition_id"]) for it in data["intents"] if it.get("condition_id")
    } | {
        data["lot_token_cids"][str(l["token_id"])]
        for l in data["lots"]
        if str(l["token_id"]) in data["lot_token_cids"]
    }

    if not offline:
        token_info, clob_errors = fetch_clob_markets(
            condition_ids, workers=workers, fetcher=fetcher
        )
        if funder_addr:
            open_pos = fetch_v2_positions(funder_addr, "OPEN", fetcher=fetcher)
            redeem_pos = fetch_v2_positions(funder_addr, "REDEEMABLE", fetcher=fetcher)
            redeem_summary = summarize_redeemable(open_pos, redeem_pos)

    pos_by_token = {
        str(p.get("token_id")): p
        for p in (open_pos + redeem_pos)
        if p.get("token_id")
    }

    leaders_pnl, cashflow_sources = compute_leader_pnl(
        intents=data["intents"],
        attempts_by_intent=data["attempts_by_intent"],
        watermarks=data["watermarks"],
        confirmed_members=data["confirmed_members"],
        token_info=token_info,
        pos_by_token=pos_by_token,
        counterfactual_usdc=counterfactual_usdc,
    )
    adverse = compute_adverse_selection(
        intents=data["intents"],
        attempts_by_intent=data["attempts_by_intent"],
        token_info=token_info,
    )
    lots_audit = audit_position_lots(
        lots=data["lots"],
        token_info=token_info,
        pos_by_token=pos_by_token,
    )

    cash = data["cash_snapshot"] or {}
    return {
        "meta": {
            "db_path": db_path,
            "schema_version": data["schema_version"],
            "funder_address": funder_addr,
            "execution_strategy": acct.get("execution_strategy"),
            "observed_balance": cash.get("observed_balance"),
            "open_cases_count": len(data["open_cases"]),
            "fuses_count": len(data["fuses"]),
            "offline": offline,
            "clob_conditions_total": len(condition_ids),
            "clob_conditions_ok": len(condition_ids) - len(clob_errors),
            "clob_conditions_errors": len(clob_errors),
            "cashflow_sources": cashflow_sources,
        },
        "leaders_pnl": leaders_pnl,
        "adverse_selection": adverse,
        "redeemable": redeem_summary,
        "lots_audit": lots_audit,
    }


def resolve_leader_address_from_db(db_path: str, leader_label: str) -> str:
    conn = open_readonly_db(db_path)
    try:
        row = conn.execute(
            "SELECT a.address FROM leader_wallet_aliases a "
            "JOIN leader_config l ON l.id = a.leader_id "
            "WHERE l.label = ? AND a.enabled = 1 ORDER BY a.id LIMIT 1",
            (leader_label,),
        ).fetchone()
    finally:
        conn.close()
    if not row or not row[0]:
        raise ValueError(f"no enabled wallet alias found for leader {leader_label!r}")
    return str(row[0])


def run_leader_history_audit(
    address: str,
    leader_label: str,
    thresholds: list[Decimal],
    fixed_shares: Decimal = Decimal("100"),
    fixed_usdc: Decimal = Decimal("50"),
    trade_pages: int = 8,
    max_markets: Optional[int] = 3000,
    workers: int = 6,
    fetcher: Callable[[str], Any] = fetch_json_retry,
) -> dict[str, Any]:
    trades = fetch_v2_trades(address, max_pages=trade_pages, fetcher=fetcher)
    first_buy = first_buys_by_token(trades)
    all_cids = {str(tr.get("condition_id") or "") for tr in first_buy.values()}
    all_cids.discard("")
    sampled = sample_condition_ids(all_cids, max_markets)
    sampled_set = set(sampled)
    token_info, errors = fetch_clob_markets(sampled, workers=workers, fetcher=fetcher)

    in_sample = {
        tid: tr for tid, tr in first_buy.items()
        if str(tr.get("condition_id") or "") in sampled_set
    }
    unresolved = sum(
        1 for tid, tr in in_sample.items()
        if str(tr.get("condition_id") or "") not in errors
        and not (token_info.get(tid) or {}).get("resolved")
    )
    timestamps = [int(t["timestamp"]) for t in trades if str(t.get("timestamp") or "").isdigit()]

    bt = backtest_first_buys(
        trades=[tr for tr in trades if str(tr.get("condition_id") or "") in sampled_set],
        settlement_by_token=token_info,
        thresholds=thresholds,
        fixed_shares=fixed_shares,
        fixed_usdc=fixed_usdc,
    )
    bt["unique_first_buy_tokens"] = len(first_buy)
    bt["trades_fetched"] = len(trades)
    return {
        "leader": leader_label,
        "address": address,
        **bt,
        "settlement": {
            "source": "clob_markets",
            "conditions_total": len(all_cids),
            "conditions_sampled": len(sampled),
            "sampled_condition_ids": sampled,
            "first_buys_in_sample": len(in_sample),
            "unresolved": unresolved,
            "lookup_errors": len(errors),
            "trade_window": [min(timestamps), max(timestamps)] if timestamps else None,
            "trade_pages_exhausted": len(trades) >= trade_pages * 1000,
        },
    }


def parse_thresholds(raw: str) -> list[Decimal]:
    values: list[Decimal] = []
    for part in raw.split(","):
        cleaned = part.strip()
        if not cleaned:
            continue
        val = parse_optional_dec(cleaned)
        if val is None or val < ZERO:
            raise argparse.ArgumentTypeError(f"invalid non-negative threshold: {cleaned!r}")
        values.append(val)
    if not values:
        raise argparse.ArgumentTypeError("thresholds must not be empty")
    return values


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Read-only PnL, adverse-selection, redeemable-capital, and leader-history audit."
    )
    sub = parser.add_subparsers(dest="command")

    p_ledger = sub.add_parser("ledger", help="Audit a SQLite ledger (default)")
    p_ledger.add_argument("--db", help="Path to SQLite ledger (overrides env)")
    p_ledger.add_argument("--env-file", default=DEFAULT_ENV_FILE, help="Fallback public env file")
    p_ledger.add_argument("--since", help="Filter copy_intents.created_at >= ISO8601 UTC")
    p_ledger.add_argument("--until", help="Filter copy_intents.created_at <= ISO8601 UTC")
    p_ledger.add_argument("--leader", help="Filter to a single leader label")
    p_ledger.add_argument("--offline", action="store_true", help="Skip all Polymarket HTTP calls")
    p_ledger.add_argument("--workers", type=int, default=6, help="Concurrent CLOB market fetchers")
    p_ledger.add_argument(
        "--counterfactual-usdc",
        default="50",
        help="Fixed USDC notional per resolved token for counterfactual comparison (default: 50)",
    )
    p_ledger.add_argument("--json", action="store_true", help="Emit JSON instead of text")
    p_ledger.add_argument(
        "--show-full-address",
        action="store_true",
        help="Print full public wallet address instead of masked form",
    )

    p_hist = sub.add_parser(
        "leader-history",
        help="Backtest a leader's public Polymarket first-BUY history (fixed shares vs fixed USDC)",
    )
    p_hist.add_argument("--address", help="Leader public 0x proxy wallet address")
    p_hist.add_argument("--leader", help="Leader label to look up from read-only SQLite ledger")
    p_hist.add_argument("--db", help="Path to SQLite ledger (used only with --leader)")
    p_hist.add_argument("--env-file", default=DEFAULT_ENV_FILE, help="Fallback public env file")
    p_hist.add_argument(
        "--thresholds",
        default="0,500,1000,2000,3000",
        help="Comma-separated first-BUY notional USDC thresholds (default: 0,500,1000,2000,3000)",
    )
    p_hist.add_argument("--shares", default="100", help="Fixed share count to simulate (default: 100)")
    p_hist.add_argument("--fixed-usdc", default="50", help="Fixed USDC notional to compare (default: 50)")
    p_hist.add_argument("--trade-pages", type=int, default=8, help="Max v2/trades pages (1000/page)")
    p_hist.add_argument(
        "--max-markets",
        type=int,
        default=3000,
        help="Max markets to settle via CLOB (deterministic sample; 0 = all, default: 3000)",
    )
    p_hist.add_argument("--workers", type=int, default=6, help="Concurrent CLOB market fetchers")
    p_hist.add_argument("--json", action="store_true", help="Emit JSON instead of text")
    p_hist.add_argument("--show-full-address", action="store_true")

    return parser


def main(argv: Optional[list[str]] = None) -> int:
    raw_argv = list(sys.argv[1:] if argv is None else argv)
    if not raw_argv or raw_argv[0].startswith("-"):
        raw_argv = ["ledger"] + raw_argv

    parser = build_parser()
    args = parser.parse_args(raw_argv)

    if args.command == "ledger":
        cf_usdc = parse_optional_dec(args.counterfactual_usdc)
        if cf_usdc is None or cf_usdc <= ZERO:
            parser.error("--counterfactual-usdc must be a positive decimal")
        db_path = resolve_db_path(args.db, args.env_file)
        report = run_ledger_audit(
            db_path=db_path,
            since=args.since,
            until=args.until,
            leader_filter=args.leader,
            offline=args.offline,
            workers=args.workers,
            counterfactual_usdc=cf_usdc,
        )
        if args.json:
            print(json.dumps(report, indent=2, default=_json_default))
        else:
            print(format_ledger_report(report, show_full_address=args.show_full_address))
        return 0

    if args.command == "leader-history":
        if not args.address and not args.leader:
            parser.error("leader-history requires either --address or --leader")
        thresholds = parse_thresholds(args.thresholds)
        shares = parse_optional_dec(args.shares)
        fixed_usdc = parse_optional_dec(args.fixed_usdc)
        if shares is None or shares <= ZERO or fixed_usdc is None or fixed_usdc <= ZERO:
            parser.error("--shares and --fixed-usdc must be positive decimals")
        address = args.address
        label = args.leader or mask_address(address)
        if not address:
            db_path = resolve_db_path(args.db, args.env_file)
            address = resolve_leader_address_from_db(db_path, args.leader)
        report = run_leader_history_audit(
            address=address,
            leader_label=label,
            thresholds=thresholds,
            fixed_shares=shares,
            fixed_usdc=fixed_usdc,
            trade_pages=args.trade_pages,
            max_markets=args.max_markets,
            workers=args.workers,
        )
        if args.json:
            print(json.dumps(report, indent=2, default=_json_default))
        else:
            print(format_history_report(report, show_full_address=args.show_full_address))
        return 0

    parser.error(f"unknown command: {args.command}")
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
