#!/usr/bin/env python3
"""Push leader trades and copy outcomes to Feishu, as they happen.

Runs beside the engine, never inside it. The engine's job is to copy trades;
a call that hangs, a malformed card, or a Feishu outage must not be able to
stall the executor or take the process down. This reads the engine's
SQLite database read-only, keeps its own cursor in its own directory, and
writes nothing the engine will ever read. Killing it costs notifications and
nothing else.

That separation is not theoretical caution. This engine has twice been
stopped by something that had no business stopping it -- a per-leader budget
error that halted every leader for eight hours, and collateral reads that
serialized the executor -- so a cosmetic feature does not get to share the
trading process.

The loop polls rather than subscribes because a leader trade lands in the
database about a second after it happens; a two-second poll is already
inside the noise, and polling has no reconnect state to get wrong.
"""

from __future__ import annotations

import calendar
import json
import os
import re
import sqlite3
import sys
import time
import subprocess
import urllib.error
import urllib.request
from typing import Any
from decimal import Decimal, InvalidOperation

# --- configuration -------------------------------------------------------

DB_PATH = os.environ.get("POLYCOPY_DB_PATH", "/var/lib/polycopy-engine/polycopy.sqlite")
STATE_DIR = os.environ.get("NOTIFY_STATE_DIR", "/var/lib/polycopy-engine-notify")
POLL_SECONDS = float(os.environ.get("NOTIFY_POLL_SECONDS", "2"))
ENGINE_UNIT = os.environ.get("NOTIFY_ENGINE_UNIT", "polycopy-engine-persistent")

#: Feishu's per-app quota is well above anything this can generate, but a bug
#: that notifies in a loop would burn it and get the app throttled for
#: everything else it does. The bucket is the backstop for that, not for
#: normal traffic.
MAX_PER_MINUTE = int(os.environ.get("NOTIFY_MAX_PER_MINUTE", "20"))

STATE_PATH = os.path.join(STATE_DIR, "cursor.json")

POLYMARKET_EVENT_URL = "https://polymarket.com/event/"


def log(message: str) -> None:
    """One line per notable action, to the journal. Never a credential."""

    print(f"{time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())} {message}", flush=True)


# --- state ---------------------------------------------------------------


def load_state() -> dict[str, Any]:
    try:
        with open(STATE_PATH, encoding="utf-8") as handle:
            state = json.load(handle)
    except (OSError, ValueError):
        return {}
    if not isinstance(state, dict):
        return {}
    return state


def save_state(state: dict[str, Any]) -> None:
    """Atomic, so a kill mid-write cannot leave a cursor that replays or skips."""

    os.makedirs(STATE_DIR, exist_ok=True)
    temp = STATE_PATH + ".partial"
    with open(temp, "w", encoding="utf-8") as handle:
        json.dump(state, handle)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(temp, STATE_PATH)


# --- database ------------------------------------------------------------


def connect() -> sqlite3.Connection:
    """Read-only by URI, so a coding mistake cannot write to the ledger."""

    return sqlite3.connect(f"file:{DB_PATH}?mode=ro", uri=True, timeout=5)


def max_ids(db: sqlite3.Connection) -> tuple[int, int]:
    events = db.execute("SELECT COALESCE(MAX(id), 0) FROM leader_events").fetchone()[0]
    intents = db.execute("SELECT COALESCE(MAX(id), 0) FROM copy_intents").fetchone()[0]
    return events, intents


def leader_identity(db: sqlite3.Connection, leader_id: int) -> tuple[str, str]:
    """Label plus a shortened address. The full 42 characters are noise on a
    phone; the first and last few are what a person actually recognizes."""

    row = db.execute(
        "SELECT l.label, ("
        "  SELECT a.address FROM leader_wallet_aliases a"
        "  WHERE a.leader_id = l.id AND a.enabled = 1 ORDER BY a.id LIMIT 1"
        ") FROM leader_config l WHERE l.id = ?",
        (leader_id,),
    ).fetchone()
    if row is None:
        return (f"leader{leader_id}", "")
    label = row[0] or f"leader{leader_id}"
    address = row[1] or ""
    short = f"{address[:6]}…{address[-4:]}" if len(address) >= 12 else address
    return label, short


def _observation_payload(raw: str | None) -> dict:
    try:
        value = json.loads(raw or "{}")
        payload = value.get("payload", value) if isinstance(value, dict) else {}
        return payload if isinstance(payload, dict) else {}
    except ValueError:
        return _rust_activity_payload(raw or "")


def _rust_activity_payload(raw: str) -> dict:
    """Read display strings from the SDK's persisted Activity Debug form.

    Decode only string literals; never evaluate the surrounding Rust text.
    """
    if not raw.lstrip().startswith("Activity {"):
        return {}
    fields = {}
    for name in ("title", "event_slug", "outcome"):
        match = re.search(rf'(?:^|[,{{])\s*{name}:\s*(?:Some\()?("(?:[^"\\]|\\.)*")', raw)
        if match:
            try:
                quoted = re.sub(r"\\(?:u\{([0-9a-fA-F]{1,6})\}|0|.)", _rust_escape, match[1])
                fields[name] = json.loads(quoted)
            except ValueError:
                continue
    return fields


def _rust_escape(match: re.Match) -> str:
    if match[1] is not None:
        return json.dumps(chr(int(match[1], 16)))[1:-1]
    return r"\u0000" if match[0] == r"\0" else match[0]


def _source_label(realtime: bool, rest_observed: bool) -> str:
    return "WS + REST" if realtime and rest_observed else "WS 实时" if realtime else "REST"


def _event_metadata(raw: str | None) -> dict:
    """WS fields take precedence; missing fields can come from REST.

    SQL supplies observations in source preference order, as JSON strings.
    """
    observations = json.loads(raw or "[]")
    metadata = {}
    for observation in observations:
        payload = _observation_payload(observation)
        values = {"title": payload.get("title"), "outcome": payload.get("outcome"),
                  "event_slug": payload.get("eventSlug") or payload.get("event_slug")}
        for key, value in values.items():
            if isinstance(value, str) and value.strip() and not metadata.get(key):
                metadata[key] = value
    return metadata


GAMMA_MARKETS_URL = os.environ.get(
    "NOTIFY_GAMMA_MARKETS_URL", "https://gamma-api.polymarket.com/markets"
)
#: A miss is retried after this long; a hit never changes, so it is kept.
MARKET_MISS_RETRY_SECONDS = 60.0
MARKET_CACHE_LIMIT = 2000
_market_cache: dict[str, tuple[dict | None, float]] = {}


def _gamma_market(condition_id: str) -> dict | None:
    """One market's display strings from the public Gamma API.

    Signals from Exchange V3 `OrderFilled` logs (ADR 0005) reach the ledger
    before any Activity observation, and a log carries no title; the card
    would otherwise say "(标题未知)". Any failure returns None, never raises.
    """

    url = f"{GAMMA_MARKETS_URL}?condition_ids={urllib.request.quote(condition_id)}"
    request = urllib.request.Request(url, headers={"User-Agent": "polycopy-notify"})
    try:
        with urllib.request.urlopen(request, timeout=3) as response:
            markets = json.loads(response.read().decode("utf-8", "replace"))
    except (urllib.error.URLError, OSError, TimeoutError, ValueError):
        return None
    if not isinstance(markets, list):
        return None
    for market in markets:
        if isinstance(market, dict) and str(market.get("conditionId", "")).lower() == condition_id.lower():
            return market
    return None


#: Replaced in tests; production resolves through Gamma.
market_lookup = _gamma_market


def _market_metadata(condition_id: str | None, outcome_index: int | None) -> dict:
    if not condition_id:
        return {}
    now = time.monotonic()
    cached = _market_cache.get(condition_id)
    if cached is not None and (cached[0] is not None or now - cached[1] < MARKET_MISS_RETRY_SECONDS):
        market = cached[0]
    else:
        market = market_lookup(condition_id)
        if len(_market_cache) >= MARKET_CACHE_LIMIT:
            _market_cache.clear()
        _market_cache[condition_id] = (market, now)
    if not market:
        return {}
    metadata = {}
    if isinstance(market.get("question"), str) and market["question"].strip():
        metadata["title"] = market["question"]
    outcomes = market.get("outcomes")
    if isinstance(outcomes, str):
        try:
            outcomes = json.loads(outcomes)
        except ValueError:
            outcomes = None
    if isinstance(outcomes, list) and isinstance(outcome_index, int) and 0 <= outcome_index < len(outcomes):
        if isinstance(outcomes[outcome_index], str):
            metadata["outcome"] = outcomes[outcome_index]
    events = market.get("events")
    if isinstance(events, list) and events and isinstance(events[0], dict):
        slug = events[0].get("slug")
        if isinstance(slug, str) and slug:
            metadata["event_slug"] = slug
    return metadata


def _with_market_fallback(metadata: dict, condition_id: str | None, outcome_index: int | None) -> dict:
    """Fill only what the Activity payload left empty."""

    if all(metadata.get(key) for key in ("title", "outcome", "event_slug")):
        return metadata
    merged = dict(metadata)
    for key, value in _market_metadata(condition_id, outcome_index).items():
        if not merged.get(key):
            merged[key] = value
    return merged


def new_leader_events(db: sqlite3.Connection, after_id: int) -> list[dict[str, Any]]:
    """Every new fill by a watched leader, with the market name recovered from
    the raw observation. `leader_events` stores only a condition id; the human
    readable title exists solely in the payload the venue sent."""

    rows = db.execute(
        "SELECT e.id, e.leader_id, e.side, e.size, e.price, e.outcome_index,"
        "       e.occurred_at, e.realtime_observed,"
        "       (SELECT json_group_array(payload) FROM (SELECT o.payload FROM leader_event_observations o"
        "        WHERE o.leader_event_id = e.id AND o.source IN ('activity_ws','activity_backfill')"
        "        ORDER BY (o.source='activity_ws') DESC,o.id)),"
        "       EXISTS(SELECT 1 FROM leader_event_execution_queue q WHERE q.event_id=e.id),"
        "       EXISTS(SELECT 1 FROM copy_intents i WHERE i.event_id=e.id),"
        "       EXISTS(SELECT 1 FROM leader_event_observations o WHERE o.leader_event_id=e.id AND o.source='activity_backfill'),"
        "       e.condition_id"
        " FROM leader_events e WHERE e.id > ? ORDER BY e.id",
        (after_id,),
    ).fetchall()

    events = []
    for row in rows:
        payload = _with_market_fallback(_event_metadata(row[8]), row[12], row[5])
        events.append(
            {
                "id": row[0],
                "leader_id": row[1],
                "side": row[2],
                "size": row[3],
                "price": row[4],
                "outcome_index": row[5],
                "occurred_at": row[6],
                "realtime": bool(row[7]),
                "execution_queued": bool(row[9]),
                "has_intent": bool(row[10]),
                "signal_source": _source_label(bool(row[7]), bool(row[11])),
                "title": payload.get("title") or "",
                "outcome": payload.get("outcome") or "",
                "event_slug": payload.get("eventSlug") or payload.get("event_slug") or "",
            }
        )
    return events


def intent_rows(db: sqlite3.Connection, after_id: int, watching: list[int]) -> list[dict]:
    """New intents plus the ones already seen that had not settled yet.

    An intent's row appears before its outcome is known, so a cursor on id
    alone would report every copy as "pending" forever. Ids still in flight
    are re-read each pass until they reach a terminal status.
    """

    ids = ",".join(str(int(i)) for i in watching) if watching else None
    clause = "i.id > ?" + (f" OR i.id IN ({ids})" if ids else "")
    # The latest attempt decides the kind of order (FAK or resting GTD): a
    # post-only order refused for crossing is retried as a new attempt, and
    # the first attempt of an intent may be a FAK that fell back to a maker.
    rows = db.execute(
        "SELECT i.id, i.event_id, i.status, i.rejection_reason, i.planned_price,"
        "       e.price, e.leader_id, e.side,"
        "       (SELECT a.envelope_json FROM order_attempts a"
        "        WHERE a.intent_id = i.id ORDER BY a.id DESC LIMIT 1),"
        "       COALESCE((SELECT a.accounted_filled_qty FROM order_attempts a"
        "        WHERE a.intent_id = i.id AND CAST(a.accounted_filled_qty AS NUMERIC) > 0"
        "        ORDER BY a.id DESC LIMIT 1), (SELECT a.accounted_filled_qty FROM order_attempts a"
        "        WHERE a.intent_id = i.id ORDER BY a.id DESC LIMIT 1)),"
        "       (SELECT a.status FROM order_attempts a"
        "        WHERE a.intent_id = i.id ORDER BY a.id DESC LIMIT 1),"
        "       (SELECT json_group_array(payload) FROM (SELECT o.payload FROM leader_event_observations o WHERE o.leader_event_id=e.id"
        "        AND o.source IN ('activity_ws','activity_backfill') ORDER BY (o.source='activity_ws') DESC,o.id)),"
        "       e.realtime_observed,"
        "       EXISTS(SELECT 1 FROM leader_event_observations o WHERE o.leader_event_id=e.id AND o.source='activity_backfill'),"
        "       (SELECT a.failure_detail FROM order_attempts a WHERE a.intent_id=i.id ORDER BY a.id DESC LIMIT 1),"
        "       (SELECT s.execution_state FROM order_attempts a LEFT JOIN order_execution_state s"
        "        ON s.attempt_id = a.id WHERE a.intent_id = i.id ORDER BY a.id DESC LIMIT 1),"
        # Confirmed USDC paid (BUY) or received (SELL) by the filled attempt:
        # the latest feedback that states it. A settlement row may omit it.
        "       (SELECT json_extract(f.payload_json, '$.principal') FROM order_feedback_events f"
        "        WHERE f.attempt_id = (SELECT a.id FROM order_attempts a WHERE a.intent_id = i.id"
        "         AND CAST(a.accounted_filled_qty AS NUMERIC) > 0 ORDER BY a.id DESC LIMIT 1)"
        "        AND json_extract(f.payload_json, '$.principal') IS NOT NULL ORDER BY f.id DESC LIMIT 1),"
        # The latest FAK attempt, for an intent that continued as a GTD.
        "       (SELECT json_object('status', a.status, 'price', json_extract(a.envelope_json, '$.price'),"
        "        'detail', a.failure_detail) FROM order_attempts a WHERE a.intent_id = i.id"
        "        AND json_extract(a.envelope_json, '$.order_type') = 'FAK' ORDER BY a.attempt_number DESC LIMIT 1),"
        "       e.condition_id, e.outcome_index"
        f" FROM copy_intents i JOIN leader_events e ON e.id = i.event_id"
        f" WHERE {clause} ORDER BY i.id",
        (after_id,),
    ).fetchall()

    intents = []
    for row in rows:
        payload = _with_market_fallback(_event_metadata(row[11]), row[18], row[19])
        prior_fak = None
        if row[17]:
            try:
                prior_fak = json.loads(row[17])
            except ValueError:
                prior_fak = None
        envelope = {}
        if row[8]:
            try:
                envelope = json.loads(row[8])
            except ValueError:
                envelope = {}
        intents.append(
            {
                "id": row[0],
                "status": row[2],
                "reason": row[3] or row[14] or "",
                "title": payload.get("title") or "",
                "outcome": payload.get("outcome") or "",
                "event_slug": payload.get("eventSlug") or payload.get("event_slug") or "",
                "signal_source": _source_label(bool(row[12]), bool(row[13])),
                "planned_price": row[4],
                "leader_price": row[5],
                "leader_id": row[6],
                "side": row[7],
                "limit_price": envelope.get("price"),
                "budget": envelope.get("buy_budget_usdc"),
                "size": envelope.get("size"),
                "order_type": envelope.get("order_type") or "",
                "expires_at": envelope.get("expires_at"),
                "filled_qty": row[9],
                "attempt_status": row[10] or "",
                "execution_state": row[15] or "",
                "principal": row[16],
                # Set only when the order now working is a GTD that followed
                # a zero-fill FAK.
                "fak_fallback": prior_fak if (envelope.get("order_type") == "GTD" and prior_fak) else None,
            }
        )
    return intents


def account_budget(db: sqlite3.Connection, now: float | None = None) -> dict[str, Any] | None:
    """The account's rolling budget as the engine counts it.

    Mirrors `persistent::rolling_reserved_total`: every order reserves its
    notional when it is submitted and keeps it for the whole window, filled
    or not. Only a definitive venue rejection or an operator-confirmed no
    fill releases it. The cutoff is formatted exactly like the engine's
    (RFC 3339, milliseconds, `Z`) because the comparison is on the text.
    """

    row = db.execute(
        "SELECT account_id, rolling_budget_usdc, budget_window_seconds"
        " FROM persistent_execution_config WHERE id = 1"
    ).fetchone()
    if row is None:
        return None
    try:
        account_id, cap, window = int(row[0]), float(row[1]), int(row[2])
    except (TypeError, ValueError):
        return None
    now = time.time() if now is None else now
    start = now - window
    cutoff = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(start)) + f".{int(start % 1 * 1000):03d}Z"
    used, oldest = db.execute(
        "SELECT COALESCE(SUM(CAST(amount_usdc AS REAL)), 0), MIN(reserved_at)"
        " FROM persistent_budget_reservations"
        " WHERE account_id = ? AND state = 'reserved' AND reserved_at >= ?",
        (account_id, cutoff),
    ).fetchone()
    return {"used": float(used), "cap": cap, "window": window, "oldest": oldest}


# --- Feishu --------------------------------------------------------------


def _credentials() -> dict[str, str]:
    """Read app credentials, preferring systemd's credential store.

    A value in the environment is readable from /proc for the life of the
    process; LoadCredential keeps it in a file only this unit can open. The
    app secret is a signing credential for the whole app, so it gets the same
    handling as the engine's own key, not less.
    """

    values: dict[str, str] = {}
    wanted = ("FEISHU_APP_ID", "FEISHU_APP_SECRET", "FEISHU_CHAT_ID")

    directory = os.environ.get("CREDENTIALS_DIRECTORY", "")
    if directory:
        try:
            with open(os.path.join(directory, "feishu"), encoding="utf-8") as handle:
                for line in handle:
                    line = line.strip()
                    if not line or line.startswith("#") or "=" not in line:
                        continue
                    key, value = line.split("=", 1)
                    key = key.strip()
                    if key in wanted:
                        values[key] = value.strip().strip("\"'")
        except OSError:
            pass

    for key in wanted:
        from_env = os.environ.get(key, "").strip()
        if from_env and key not in values:
            values[key] = from_env
    return values


TOKEN_URL = "https://open.feishu.cn/open-apis/auth/v3/tenant_access_token/internal"
MESSAGE_URL = "https://open.feishu.cn/open-apis/im/v1/messages?receive_id_type=chat_id"
CHATS_URL = "https://open.feishu.cn/open-apis/im/v1/chats?page_size=100"


def _post_json(url: str, body: dict, token: str = "") -> dict:
    """One JSON round trip, with every failure turned into a dict rather than
    an exception. Nothing in this file is allowed to die because Feishu had a
    bad minute."""

    headers = {"Content-Type": "application/json; charset=utf-8"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    request = urllib.request.Request(
        url, data=json.dumps(body).encode("utf-8"), headers=headers, method="POST"
    )
    return _read(request)


def _read(request: urllib.request.Request) -> dict:
    """Always return the body, including on a 4xx.

    Feishu answers a rejection with a JSON body naming the code and the
    reason; urllib raises on the status, and discarding the exception's body
    would turn every API-level rejection into an opaque "400 Bad Request".
    """

    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            return json.loads(response.read().decode("utf-8", "replace"))
    except urllib.error.HTTPError as error:
        try:
            return json.loads(error.read().decode("utf-8", "replace"))
        except (ValueError, OSError):
            return {"code": -1, "msg": f"HTTP {error.code} with no readable body"}
    except (urllib.error.URLError, OSError, TimeoutError, ValueError) as error:
        return {"code": -1, "msg": f"{type(error).__name__}: {error}"}


def _get_json(url: str, token: str) -> dict:
    request = urllib.request.Request(
        url, headers={"Authorization": f"Bearer {token}"}, method="GET"
    )
    return _read(request)


class Sender:
    """Posts cards as a self-built Feishu app, and refuses to let the API
    become a liability.

    Every failure mode is contained: timeouts are bounded, an error is logged
    and dropped rather than retried forever, and the rate bucket stops a
    notification loop from burning the app's quota.

    Two details of this API are easy to get wrong and are pinned here. The
    card goes in `content` as a JSON-encoded *string*, not an object, and
    without the `{"msg_type", "card"}` envelope a webhook would need. And the
    tenant token expires -- two hours at most -- so it is cached with a margin
    rather than fetched per message or fetched once and trusted forever.
    """

    #: Refresh this long before the stated expiry. Feishu issues a fresh token
    #: when under thirty minutes remain; asking earlier than that costs one
    #: round trip and removes any chance of sending with a token that expires
    #: between the check and the request.
    TOKEN_MARGIN_SECONDS = 600

    def __init__(self, app_id: str, app_secret: str, chat_id: str) -> None:
        self.app_id = app_id
        self.app_secret = app_secret
        self.chat_id = chat_id
        self._token = ""
        self._token_expires_at = 0.0
        self._minute = 0
        self._sent_this_minute = 0
        self._suppressed = 0

    @property
    def configured(self) -> bool:
        return bool(self.app_id and self.app_secret and self.chat_id)

    def token(self) -> str:
        """Cached tenant token. Never logged: it is a bearer credential for
        everything the app can do, not just this notifier."""

        if self._token and time.time() < self._token_expires_at:
            return self._token
        answer = _post_json(
            TOKEN_URL, {"app_id": self.app_id, "app_secret": self.app_secret}
        )
        if answer.get("code") != 0 or not answer.get("tenant_access_token"):
            log(f"token request failed: code={answer.get('code')} {answer.get('msg')}")
            self._token = ""
            return ""
        self._token = answer["tenant_access_token"]
        expire = float(answer.get("expire") or 7200)
        self._token_expires_at = time.time() + max(expire - self.TOKEN_MARGIN_SECONDS, 60)
        return self._token

    def _allowed(self) -> bool:
        minute = int(time.time() // 60)
        if minute != self._minute:
            if self._suppressed:
                log(f"rate limit: {self._suppressed} message(s) suppressed last minute")
                self._suppressed = 0
            self._minute = minute
            self._sent_this_minute = 0
        if self._sent_this_minute >= MAX_PER_MINUTE:
            self._suppressed += 1
            return False
        self._sent_this_minute += 1
        return True

    def send(self, card: dict[str, Any], description: str, dedup: str = "") -> bool:
        if not self.configured:
            log(f"not configured; would have sent: {description}")
            return False
        if not self._allowed():
            return False
        started = time.monotonic()
        token = self.token()
        if not token:
            return False

        body: dict[str, Any] = {
            "receive_id": self.chat_id,
            "msg_type": "interactive",
            # A JSON string, per the API: an object here is rejected.
            "content": json.dumps(card, ensure_ascii=False),
        }
        if dedup:
            # Feishu drops a repeat of the same uuid, so a cursor that replays
            # after a crash cannot post the same fill twice.
            body["uuid"] = dedup[:50]

        answer = _post_json(MESSAGE_URL, body, token)
        if answer.get("code") != 0:
            log(f"send failed ({description}): code={answer.get('code')} {answer.get('msg')}")
            # An expired or revoked token is worth one immediate retry; any
            # other failure is dropped rather than hammered.
            if answer.get("code") in (99991663, 99991664, 99991661):
                self._token = ""
                token = self.token()
                if token:
                    answer = _post_json(MESSAGE_URL, body, token)
                    ok = answer.get("code") == 0
                    log(f"notification_delivery success={int(ok)} elapsed_ms={(time.monotonic() - started) * 1000:.1f} retry=1")
                    return ok
            return False
        log(f"notification_delivery success=1 elapsed_ms={(time.monotonic() - started) * 1000:.1f} retry=0")
        return True

    def list_chats(self) -> list[tuple[str, str]]:
        """Groups this app can see, for finding the chat_id by its name."""

        token = self.token()
        if not token:
            return []
        answer = _get_json(CHATS_URL, token)
        if answer.get("code") != 0:
            log(f"chat list failed: code={answer.get('code')} {answer.get('msg')}")
            return []
        items = (answer.get("data") or {}).get("items") or []
        return [(item.get("chat_id", ""), item.get("name", "")) for item in items]


# --- cards ---------------------------------------------------------------


#: The engine writes rejection reasons in English, for the log and the
#: ledger. On a phone they are read at a glance, so the ones that actually
#: recur are translated. An unrecognized reason passes through verbatim --
#: swallowing it would hide exactly the failure nobody has seen before.
REASON_TEXT = {
    "venue found no matching liquidity for FAK order":
        "盘口无对手盘(FAK 立即成交失败)",
    "computed buy notional is below the CLOB minimum of 1 USDC":
        "金额低于交易所 1 USDC 下单门槛",
    "signal age exceeds policy":
        "信号过期(超过 max_signal_age_seconds)",
    "maker-only price floor: best ask fell below the leader price":
        "卖一价已跌到 leader 成交价下方,挂单价低于下限,未挂单",
    "unexpected repeated no-FAK rejection after maker fallback selection":
        "吃单未成交、转挂单后又出现一次吃单未成交(异常路径,已修复),未跟上",
    "no positive tick-aligned maker price below the best ask":
        "卖一价太低,算不出有效的挂单价,未挂单",
    "post-only GTD fallback needs a fresh best ask":
        "FAK 未成交,转挂单时读不到最新卖一价,不按旧价挂单,未跟上",
    "taker fee parameters unavailable":
        "取不到该市场的吃单手续费参数,未下单",
    "leader sell arrived before this account's own fill was visible on the venue":
        "本账户的买入尚未在场馆可见,leader 卖出先到",
    "market direction already has a copy order for this account":
        "该市场同方向已有跟单，跳过重复信号；不限制反方向",
    "market direction already has a confirmed fill for this account":
        "该市场同方向已有确认成交，按一次入场规则跳过",
    "market entry wait expired":
        "等待前单结果期间信号已过期，未下单",
    "fixed-share buy budget exceeds available collateral":
        "可用资金不足，无法按固定股数下单（需计入手续费及现有预留）",
    "size_ratio buy budget exceeds available collateral":
        "可用资金不足，无法按跟单比例下单（需计入手续费及现有预留）",
    "same-market balancing buy budget exceeds available collateral":
        "可用资金不足，无法执行同市场仓位平衡买入",
    "fresh-book sweep fixed-share buy exceeds available collateral":
        "可用资金不足，无法按固定股数扫单",
    "concurrent reservations consumed the available collateral":
        "其他在途订单已占用可用资金，本单未提交",
    "decision deadline expired": "已超过本单允许提交的期限",
    "persistent decision deadline expired before submit": "提交前下单期限已过，本单未提交",
    "leader is disabled": "该 leader 当前未启用跟单",
    "no tracked virtual lot for leader sell": "该 leader 没有可归属的已入账仓位，未跟随卖出",
    "no-FAK best-ask retry is BUY-only": "这条补单路径仅支持买入，卖出未提交",
}


#: Reasons whose text starts with a variable part (the leader id), matched by
#: pattern. The engine's own wording is `PersistentError`'s Display, stored
#: verbatim as the rejection reason: "leader 2 rolling budget exhausted: ...".
REASON_PATTERNS = [
    (re.compile(r"^leader \d+ rolling budget exhausted:?"),
     "该 leader 的滚动额度不足，跳过本次信号", "Leader 额度不足"),
    (re.compile(r"^account rolling budget exhausted:?"),
     "账户滚动额度不足，跳过本次信号", "账户额度不足"),
    (re.compile(r"^account per-order notional exceeded:?"),
     "本单本金超过账户单笔上限，跳过本次信号", "单笔本金超限"),
    (re.compile(r"^account cumulative-turnover circuit breaker exceeded:?"),
     "账户累计成交额度触发风控熔断，交易服务已停止", "账户风控熔断"),
]

#: Written by the engine when a resting maker order ends without a fill.
GTD_EXPIRED_REASON = "post-only GTD expired or cancelled without a fill"

SHARE_MINIMUM = re.compile(
    r"^(?:maker-only envelope preparation failed: )?(?:maker-only|post-only) GTD size "
    r"(?P<size>[\d.]+) is below market minimum (?P<minimum>[\d.]+) shares"
)
VALUE_MINIMUM = re.compile(
    r"^size_ratio target (?P<target>[\d.]+) sh rounds to (?P<size>[\d.]+) sh "
    r"at price (?P<price>[\d.]+): (?P<amount>[\d.]+) USDC; requires positive shares and at least 1 USDC"
)


def _money(value: Decimal) -> str:
    text = format(value, "f")
    return text.rstrip("0").rstrip(".") if "." in text else text


def _limit_details(raw: str) -> str:
    values = dict(re.findall(r"\b(used|requested|cap)=([^\s,;]+)", raw))
    required = {"requested", "cap"}
    per_order = raw.startswith("account per-order notional exceeded")
    if not per_order:
        required.add("used")
    if not required.issubset(values):
        return ""
    try:
        amounts = {key: Decimal(values[key]) for key in required}
    except InvalidOperation:
        return ""
    if any(not value.is_finite() or value < 0 for value in amounts.values()):
        return ""
    requested, cap = amounts["requested"], amounts["cap"]
    if per_order:
        return (f"本单本金：{_money(requested)} USDC\n单笔上限：{_money(cap)} USDC\n"
                f"超出：{_money(max(requested - cap, Decimal(0)))} USDC")
    used = amounts["used"]
    remaining = max(cap - used, Decimal(0))
    return (f"本次需要：{_money(requested)} USDC\n剩余额度：{_money(remaining)} USDC\n"
            f"缺口：{_money(max(requested - remaining, Decimal(0)))} USDC\n"
            f"已占用：{_money(used)} / {_money(cap)} USDC")


def _reason(raw: str) -> str:
    if not raw:
        return "(未记录)"
    if match := SHARE_MINIMUM.match(raw):
        return (f"跟单股数低于市场最小下单股数，未提交\n本单股数：{match['size']} shares\n"
                f"市场最低：{match['minimum']} shares")
    if match := VALUE_MINIMUM.match(raw):
        return (f"按当前比例计算的下单金额不足，未提交\n本单金额：{match['amount']} USDC\n"
                f"交易所最低：1 USDC\n目标股数：{match['target']} → 可下单：{match['size']} shares")
    for english, chinese in REASON_TEXT.items():
        if raw.startswith(english):
            extra = raw[len(english):].strip().lstrip(":").strip()
            return f"{chinese}{(' ' + extra) if extra else ''}"
    for pattern, chinese, _ in REASON_PATTERNS:
        match = pattern.match(raw)
        if match:
            extra = _limit_details(raw) or raw[match.end():].strip()
            return f"{chinese}{chr(10) + extra if extra else ''}"
    return raw


def is_account_budget_refusal(raw: str) -> bool:
    return raw.startswith("account rolling budget exhausted")


def _decimal(value: Any, places: int = 4) -> str:
    try:
        return f"{float(value):.{places}f}".rstrip("0").rstrip(".")
    except (TypeError, ValueError):
        return str(value if value is not None else "-")


def _field(label: str, value: str, short: bool = True) -> dict[str, Any]:
    return {"is_short": short, "text": {"tag": "lark_md", "content": f"**{label}**\n{value}"}}


def _card(title: str, colour: str, fields: list[dict], slug: str = "") -> dict[str, Any]:
    elements: list[dict[str, Any]] = [{"tag": "div", "fields": fields}]
    if slug:
        elements.append(
            {
                "tag": "action",
                "actions": [
                    {
                        "tag": "button",
                        "text": {"tag": "plain_text", "content": "打开市场"},
                        "url": POLYMARKET_EVENT_URL + slug,
                        "type": "default",
                    }
                ],
            }
        )
    return {
        "config": {"wide_screen_mode": True},
        "header": {"title": {"tag": "plain_text", "content": title}, "template": colour},
        "elements": elements,
    }


def _notional(size: Any, price: Any) -> str:
    try:
        return f"{float(size) * float(price):.2f} USDC"
    except (TypeError, ValueError):
        return "-"


def _local_time(stamp: Any, fmt: str = "%H:%M:%S") -> str:
    """An RFC 3339 UTC stamp from the ledger or an envelope, in the server's
    zone (the one the journal and the ops panel show)."""

    try:
        seconds = calendar.timegm(time.strptime(str(stamp)[:19], "%Y-%m-%dT%H:%M:%S"))
    except (TypeError, ValueError):
        return str(stamp or "-")
    return time.strftime(fmt, time.localtime(seconds))


def _versus_leader(price: Any, leader_price: Any) -> str:
    try:
        ours, lead = float(price), float(leader_price)
        return f"{ours - lead:+.4f} ({(ours - lead) / lead * 100:+.1f}%)"
    except (TypeError, ValueError, ZeroDivisionError):
        return "-"


def participates_in_copy(event: dict) -> bool:
    return bool(event.get("realtime") or event.get("execution_queued") or event.get("has_intent"))


def leader_card(event: dict, label: str, short_address: str) -> dict[str, Any]:
    direction = "买入" if event["side"] == "BUY" else "卖出"
    who = f"{label} · id={event['leader_id']}"
    if short_address:
        who += f" · {short_address}"

    fields = [
        _field("Leader", who, short=False),
        _field("市场", event["title"] or "(标题未知)", short=False),
        _field("方向", f"{direction} {event['outcome'] or ''}".strip()),
        _field("价格", _decimal(event["price"])),
        _field("股数", _decimal(event["size"], 4)),
        _field("金额", _notional(event["size"], event["price"])),
    ]
    if event["realtime"]:
        colour = "green" if event["side"] == "BUY" else "orange"
        return _card(f"{direction} · Leader 出手(实时)", colour, fields, event["event_slug"])
    if participates_in_copy(event):
        fields.append(_field("来源", "REST 信号：参与跟单流程，实际结果以跟单回执为准", short=False))
        return _card(f"{direction} · Leader 出手(REST 信号,参与跟单)", "blue", fields, event["event_slug"])
    fields.append(_field("成交时间", _local_time(event["occurred_at"], "%m-%d %H:%M:%S")))
    fields.append(_field("来源", "REST 仅记录：账本尚未进入跟单流程；若后续生成任务，结果会另行通知", short=False))
    return _card(f"{direction} · Leader 出手(REST 仅记录)", "grey", fields, event["event_slug"])


def backfill_summary_card(events: list[dict], label: str) -> dict[str, Any]:
    """Summarize only REST observations with no durable execution work.

    Absence of work now does not prove expiry or forbid a later promotion.
    """

    total = 0.0
    for event in events:
        try:
            total += float(event["size"]) * float(event["price"])
        except (TypeError, ValueError):
            pass
    first = _local_time(events[0]["occurred_at"], "%m-%d %H:%M")
    last = _local_time(events[-1]["occurred_at"], "%m-%d %H:%M")
    fields = [
        _field("Leader", label, short=False),
        _field("笔数", str(len(events))),
        _field("金额合计", f"{total:.2f} USDC"),
        _field("成交时间", f"{first} ~ {last}", short=False),
        _field("来源", "REST 仅记录：账本尚未进入跟单流程，后续跟单结果另行通知", short=False),
    ]
    return _card(f"Leader 成交 · REST 仅记录 {len(events)} 笔", "grey", fields)


def outcome_kind(intent: dict) -> str:
    """Which card an intent gets.

    - "fak_filled": a FAK order took liquidity and filled at once;
    - "resting": a post-only GTD is on the book (the venue accepted it);
    - "maker_filled": a resting GTD filled, fully or in part;
    - "maker_expired": a resting GTD ended without a fill;
    - "not_copied": refused or failed before or at the venue;
    - "fak_matched": the venue matched a FAK at submit and its trade is
      still confirming (seconds); the fill card follows, so nothing now;
    - "pending": nothing to say yet.
    """

    status = intent["status"]
    gtd = intent["order_type"] == "GTD"
    if status == "pending" and intent.get("reason") == "waiting for prior market direction order":
        return "entry_waiting"
    if status in ("completed", "partially_filled"):
        try:
            quantity = Decimal(str(intent.get("filled_qty")))
            if not quantity.is_finite() or quantity < 0:
                return "result_unknown"
        except InvalidOperation:
            return "result_unknown"
        if quantity == 0:
            return "maker_expired" if gtd else "fak_unfilled"
        return "maker_filled" if gtd else "fak_filled"
    if status in TERMINAL:
        if intent["reason"].startswith(GTD_EXPIRED_REASON):
            return "maker_expired"
        return "not_copied"
    if not gtd and intent["attempt_status"] == "accepted":
        return "fak_matched" if intent.get("execution_state") == "matched" else "fak_pending"
    if gtd and intent["attempt_status"] == "accepted":
        return "resting"
    return "pending"


def is_settled(intent: dict) -> bool:
    """No further card will ever be due. A partial fill is final once its
    attempt is finalized; until then the rest of the order may still fill."""

    if intent["status"] == "partially_filled":
        return intent["attempt_status"] in ("finalized", "rejected", "error")
    return intent["status"] in TERMINAL


def _who(intent: dict, label: str, short_address: str) -> str:
    who = f"{label} · id={intent['leader_id']}"
    return f"{who} · {short_address}" if short_address else who


def _intent_context_fields(intent: dict) -> list[dict]:
    direction = "买入" if intent["side"] == "BUY" else "卖出"
    return [
        _field("市场", intent.get("title") or "(标题未知)", short=False),
        _field("方向", f"{direction} {intent.get('outcome') or ''}".strip()),
        _field("信号来源", intent.get("signal_source") or "(未记录)"),
    ]


def _confirmed_principal(intent: dict) -> Decimal | None:
    try:
        value = Decimal(str(intent.get("principal")))
    except (InvalidOperation, TypeError):
        return None
    return value if value.is_finite() and value >= 0 and intent.get("principal") is not None else None


def fak_card(intent: dict, label: str, short_address: str) -> dict[str, Any]:
    # The confirmed principal is what was actually paid (BUY) or received
    # (SELL). Without it a BUY falls back to its USDC budget: a FAK BUY spends
    # at most that at or under the limit. A SELL has no budget to show.
    sell = intent.get("side") == "SELL"
    amount = _confirmed_principal(intent)
    if amount is None and not sell and intent.get("budget"):
        try:
            amount = Decimal(str(intent["budget"]))
        except InvalidOperation:
            amount = None
    effective = None
    try:
        if amount is not None:
            effective = float(amount) / float(intent["filled_qty"])
    except (TypeError, ValueError, ZeroDivisionError):
        effective = None
    shown = f"{float(amount):.2f} USDC" if amount is not None else "-"
    fields = [
        _field("Leader", _who(intent, label, short_address), short=False),
        *_intent_context_fields(intent),
        _field("成交股数", _decimal(intent["filled_qty"], 4)),
        _field("收入" if sell else "花费", shown),
        _field("实收均价" if sell else "实付均价", _decimal(effective) if effective is not None else "-"),
        _field("Leader 价", _decimal(intent["leader_price"])),
        _field("限价", _decimal(intent["limit_price"], 2)),
        _field("比 Leader 价", _versus_leader(effective, intent["leader_price"]) if effective else "-"),
    ]
    return _card("FAK 吃单跟单成交", "green", fields, intent.get("event_slug", ""))


def _fak_fallback_fields(intent: dict) -> list[dict]:
    fak = intent.get("fak_fallback")
    if not fak:
        return []
    if "no orders found to match" in (fak.get("detail") or ""):
        result = "盘口无对手盘，FAK 被交易所拒绝（零成交）"
    elif fak.get("status") == "finalized":
        result = "FAK 延迟撮合后确认零成交"
    else:
        result = "FAK 零成交"
    return [
        _field("FAK 结果", result, short=False),
        _field("FAK 限价", _decimal(fak.get("price"), 3)),
    ]


def fak_pending_card(intent: dict, label: str, short_address: str) -> dict[str, Any]:
    if intent.get("execution_state") == "delayed":
        detail = "交易所返回 DELAYED（吃单延迟撮合），成交结果尚未确认；资金仍预留。确认后另发结果通知。"
    else:
        detail = "交易所已受理，成交结果尚未确认；资金仍预留。确认后另发结果通知。"
    return _card("FAK 已受理 · 等待结果确认", "orange", [
        _field("Leader", _who(intent, label, short_address), short=False),
        *_intent_context_fields(intent),
        _field("状态", detail, short=False),
    ], intent.get("event_slug", ""))


def entry_waiting_card(intent: dict, label: str, short_address: str) -> dict[str, Any]:
    return _card("等待前单结果 · 尚未下单", "orange", [
        _field("Leader", _who(intent, label, short_address), short=False),
        *_intent_context_fields(intent),
        _field("状态", "同方向前单尚未结束。本信号未预留资金；前单确认零成交且本信号仍有效时再尝试入场。", short=False),
    ], intent.get("event_slug", ""))


def fak_unfilled_card(intent: dict, label: str, short_address: str) -> dict[str, Any]:
    return _card("FAK 已结束 · 未成交", "grey", [
        _field("Leader", _who(intent, label, short_address), short=False),
        *_intent_context_fields(intent),
        _field("已确认成交股数", "0"),
    ], intent.get("event_slug", ""))


def result_unknown_card(intent: dict, label: str, short_address: str) -> dict[str, Any]:
    return _card("订单已结束 · 成交数量待核对", "orange", [
        _field("Leader", _who(intent, label, short_address), short=False),
        *_intent_context_fields(intent),
        _field("状态", "账本未提供有效的已确认成交数量。", short=False),
    ], intent.get("event_slug", ""))


def resting_card(intent: dict, label: str, short_address: str) -> dict[str, Any]:
    fields = [
        _field("Leader", _who(intent, label, short_address), short=False),
        *_intent_context_fields(intent),
        _field("挂单价", _decimal(intent["limit_price"], 3)),
        _field("股数", _decimal(intent["size"], 4)),
        _field("金额", _notional(intent["size"], intent["limit_price"])),
        _field("Leader 价", _decimal(intent["leader_price"])),
        _field("比 Leader 价", _versus_leader(intent["limit_price"], intent["leader_price"])),
        _field("到期", _local_time(intent["expires_at"]) if intent["expires_at"] else "-"),
        *_fak_fallback_fields(intent),
    ]
    if intent.get("fak_fallback"):
        return _card("FAK 未成交 · 已转挂单", "blue", fields, intent.get("event_slug", ""))
    return _card("开始挂单(maker,等对手成交)", "blue", fields, intent.get("event_slug", ""))


def maker_filled_card(intent: dict, label: str, short_address: str) -> dict[str, Any]:
    # A maker fill happens at the order's own price; the spend is the filled
    # shares at that price, not the whole order's budget (a partial fill
    # spends less). A fee can come off the shares received (9.9912 of 10),
    # so only a real shortfall counts as partial.
    partial = False
    try:
        partial = float(intent["filled_qty"]) < float(intent["size"]) * 0.99
    except (TypeError, ValueError):
        partial = intent["status"] == "partially_filled"
    fields = [
        _field("Leader", _who(intent, label, short_address), short=False),
        *_intent_context_fields(intent),
        _field("成交股数", f"{_decimal(intent['filled_qty'], 4)} / {_decimal(intent['size'], 4)}"),
        _field("成交价", _decimal(intent["limit_price"], 3)),
        _field("花费", _notional(intent["filled_qty"], intent["limit_price"])),
        _field("Leader 价", _decimal(intent["leader_price"])),
        _field("比 Leader 价", _versus_leader(intent["limit_price"], intent["leader_price"])),
        *_fak_fallback_fields(intent),
    ]
    title = "挂单部分成交" if partial else "挂单成交"
    if intent.get("fak_fallback"):
        title = f"FAK 未成交 · 后备{title}"
    return _card(title, "green", fields, intent.get("event_slug", ""))


def maker_expired_card(intent: dict, label: str, short_address: str) -> dict[str, Any]:
    fields = [
        _field("Leader", _who(intent, label, short_address), short=False),
        *_intent_context_fields(intent),
        _field("挂单价", _decimal(intent["limit_price"], 3)),
        _field("股数", _decimal(intent["size"], 4)),
        _field("Leader 价", _decimal(intent["leader_price"])),
        _field("结果", "到期无人成交,挂单已取消,没有" + ("卖出" if intent.get("side") == "SELL" else "买入"), short=False),
        *_fak_fallback_fields(intent),
    ]
    if intent.get("fak_fallback"):
        return _card("FAK 未成交 · 后备挂单到期取消", "grey", fields, intent.get("event_slug", ""))
    return _card("挂单到期取消(未成交)", "grey", fields, intent.get("event_slug", ""))


def not_copied_card(intent: dict, label: str, short_address: str) -> dict[str, Any]:
    fields = [
        _field("Leader", _who(intent, label, short_address), short=False),
        *_intent_context_fields(intent),
        _field("Leader 价", _decimal(intent["leader_price"])),
        _field("限价", _decimal(intent["limit_price"], 2)),
        _field("结果", {"rejected": "已拒绝", "cancelled": "已取消", "dead_letter": "异常终止"}.get(intent["status"], intent["status"])),
        _field("原因", _reason(intent["reason"]), short=False),
    ]
    return _card(f"未跟上 · {refusal_category(intent['reason'])}", "red", fields, intent.get("event_slug", ""))


def refusal_category(raw: str) -> str:
    if SHARE_MINIMUM.match(raw):
        return "低于市场最小股数"
    if VALUE_MINIMUM.match(raw):
        return "低于最小下单金额"
    for pattern, _, category in REASON_PATTERNS:
        if pattern.match(raw):
            return category
    if "exceeds available collateral" in raw or raw.startswith("concurrent reservations consumed"):
        return "可用资金不足"
    for prefix, category in (
        ("market direction already", "同方向已有跟单"),
        ("signal age exceeds", "信号过期"),
        ("decision deadline expired", "下单超时"),
        ("persistent decision deadline expired", "下单超时"),
        ("venue found no matching liquidity", "FAK 未成交"),
        ("leader is disabled", "Leader 未启用"),
        ("no tracked virtual lot", "无可卖仓位"),
        ("maker-only price floor", "挂单价格保护"),
        ("taker fee parameters unavailable", "手续费参数不可用"),
        ("computed buy notional is below", "低于最小下单金额"),
        ("no-FAK best-ask retry is BUY-only", "下单路径不支持"),
        ("post-only GTD fallback needs a fresh best ask", "盘口不可用"),
    ):
        if raw.startswith(prefix):
            return category
    return "其他原因"


CARD_FOR_KIND = {
    "fak_filled": fak_card,
    "fak_unfilled": fak_unfilled_card,
    "result_unknown": result_unknown_card,
    "resting": resting_card,
    "maker_filled": maker_filled_card,
    "maker_expired": maker_expired_card,
    "not_copied": not_copied_card,
}


def _window_zh(seconds: int) -> str:
    if seconds % 3600 == 0:
        return f"{seconds // 3600} 小时"
    if seconds % 60 == 0:
        return f"{seconds // 60} 分钟"
    return f"{seconds} 秒"


def budget_card(budget: dict, high: bool, skipped: int = 0) -> dict[str, Any]:
    # Half up, like the ops panel (Python's format rounds half to even).
    percent = int(budget["used"] / budget["cap"] * 100 + 0.5) if budget["cap"] else 0
    usage = f"{budget['used']:.2f} / {budget['cap']:g} USDC({percent}%)"
    window = _window_zh(budget["window"])
    if high:
        release = "-"
        if budget.get("oldest"):
            try:
                oldest = calendar.timegm(time.strptime(budget["oldest"][:19], "%Y-%m-%dT%H:%M:%S"))
                release = time.strftime("%m-%d %H:%M", time.localtime(oldest + budget["window"])) + " 起逐步释放"
            except ValueError:
                release = "-"
        fields = [
            _field(f"已用(滚动 {window})", usage, short=False),
            _field("最早的占用", release, short=False),
            _field(
                "影响",
                "剩余额度不足以覆盖下一单时会跳过该信号。"
                "已成交和未结清挂单会占用额度；确认无成交并释放后，或占用滚出窗口后，额度恢复。",
                short=False,
            ),
        ]
        return _card("账户额度即将用满", "orange", fields)
    fields = [_field(f"已用(滚动 {window})", usage, short=False)]
    if skipped:
        fields.append(_field("期间因额度跳过的信号", f"{skipped} 个", short=False))
    return _card("账户额度已恢复", "green", fields)


def _duration(seconds: float) -> str:
    minutes = max(0, int(seconds // 60))
    hours, minutes = divmod(minutes, 60)
    if hours and minutes:
        return f"{hours} 小时 {minutes} 分钟"
    if hours:
        return f"{hours} 小时"
    return f"{minutes} 分钟"


def engine_card(active: bool, down_seconds: float | None = None,
                reminder: bool = False) -> dict[str, Any]:
    if active:
        fields = [_field("单元", ENGINE_UNIT, short=False)]
        if down_seconds is not None:
            fields.append(_field("停机时长", _duration(down_seconds), short=False))
        return _card("引擎已恢复运行", "green", fields)
    fields = [
        _field("单元", ENGINE_UNIT, short=False),
        _field("影响", "不再跟任何单,直到重新启动", short=False),
    ]
    if down_seconds is not None:
        fields.append(_field("已停机", _duration(down_seconds), short=False))
    return _card("引擎仍未运行" if reminder else "引擎已停止", "red", fields)


# --- main ----------------------------------------------------------------

TERMINAL = {"completed", "rejected", "cancelled", "failed", "expired", "dead_letter"}

#: More backfilled trades than this in one pass become a single summary card.
BACKFILL_SUMMARY_AT = 3

#: The account budget and the display names change slowly; once a minute is
#: plenty, and keeps this sidecar's reads of the ledger rare.
SLOW_CHECK_SECONDS = 60.0

#: Warn when the rolling window is this full; clear the warning only once it
#: drops below the lower mark, so usage hovering at the line cannot flap.
BUDGET_HIGH = 0.90
BUDGET_CLEAR = 0.80

TRADING_CONFIG = os.environ.get("NOTIFY_TRADING_CONFIG", "/etc/polycopy-engine/trading-config.json")


def display_names(path: str = TRADING_CONFIG) -> dict[str, str]:
    """label -> display_name from the owner's trading config. Missing or
    unreadable means every leader shows under its database label."""

    try:
        with open(path, encoding="utf-8") as handle:
            config = json.load(handle)
    except (OSError, ValueError):
        return {}
    names = {}
    for leader in config.get("leaders") or []:
        if isinstance(leader, dict) and leader.get("label") and leader.get("display_name"):
            names[str(leader["label"])] = str(leader["display_name"])
    return names


def process_events(db, state: dict, sender, names: dict[str, str]) -> bool:
    events = new_leader_events(db, state["event_cursor"])
    backfilled: dict[int, list[dict]] = {}
    for event in events:
        if not participates_in_copy(event):
            backfilled.setdefault(event["leader_id"], []).append(event)
    summarize = sum(len(group) for group in backfilled.values()) > BACKFILL_SUMMARY_AT
    for event in events:
        label, short = leader_identity(db, event["leader_id"])
        label = names.get(label, label)
        if summarize and not participates_in_copy(event):
            continue
        sender.send(
            leader_card(event, label, short),
            f"leader event {event['id']}",
            dedup=f"polycopy-ev-{event['id']}",
        )
    if summarize:
        for leader_id, group in backfilled.items():
            label, _ = leader_identity(db, leader_id)
            sender.send(
                backfill_summary_card(group, names.get(label, label)),
                f"backfill {len(group)} events",
                dedup=f"polycopy-bf-{group[0]['id']}-{group[-1]['id']}",
            )
    if events:
        state["event_cursor"] = events[-1]["id"]
    return bool(events)


def process_intents(db, state: dict, sender, names: dict[str, str]) -> bool:
    watching = [int(i) for i in state.get("watching", [])]
    rested = {int(i) for i in state.get("rested", [])}
    fak_pending = {int(i) for i in state.get("fak_pending", [])}
    entry_waiting = {int(i) for i in state.get("entry_waiting", [])}
    budget_counted = {int(i) for i in state.get("budget_counted", [])}
    intents = intent_rows(db, state["intent_cursor"], watching)
    still_watching = []
    for intent in intents:
        if intent["id"] > state["intent_cursor"]:
            state["intent_cursor"] = intent["id"]
        kind = outcome_kind(intent)
        label, short = leader_identity(db, intent["leader_id"])
        label = names.get(label, label)
        if not is_settled(intent):
            still_watching.append(intent["id"])
            if kind == "entry_waiting" and intent["id"] not in entry_waiting:
                if sender.send(entry_waiting_card(intent, label, short),
                               f"intent {intent['id']} entry_waiting",
                               dedup=f"polycopy-in-{intent['id']}-entry-waiting"):
                    entry_waiting.add(intent["id"])
            if kind == "fak_pending" and intent["id"] not in fak_pending:
                if sender.send(fak_pending_card(intent, label, short),
                               f"intent {intent['id']} fak_pending",
                               dedup=f"polycopy-in-{intent['id']}-fak-pending"):
                    fak_pending.add(intent["id"])
            if kind == "resting" and intent["id"] not in rested:
                sender.send(
                    resting_card(intent, label, short),
                    f"intent {intent['id']} resting",
                    dedup=f"polycopy-in-{intent['id']}-resting",
                )
                rested.add(intent["id"])
            continue
        # Reached exactly once: an id is either newly past the cursor or
        # still on the watch list, never both, and a settled one leaves it.
        rested.discard(intent["id"])
        if is_account_budget_refusal(intent["reason"]) and intent["id"] not in budget_counted:
            if not state.get("budget_high"):
                check_budget(db, state, sender)
            state["budget_skipped"] = int(state.get("budget_skipped", 0)) + 1
            budget_counted.add(intent["id"])
        delivered = sender.send(
            CARD_FOR_KIND.get(kind, not_copied_card)(intent, label, short),
            f"intent {intent['id']} {kind}",
            dedup=f"polycopy-in-{intent['id']}-{intent['status']}",
        )
        if not delivered:
            still_watching.append(intent["id"])
    state["budget_counted"] = sorted(budget_counted & set(still_watching))
    state["fak_pending"] = sorted(fak_pending & set(still_watching))
    state["entry_waiting"] = sorted(entry_waiting & set(still_watching))
    state["watching"] = still_watching
    state["rested"] = sorted(rested & set(still_watching))
    return bool(intents)


def check_budget(db, state: dict, sender) -> bool:
    """One card when the rolling window gets nearly full, one when it has
    room again. Refused signals keep their own reason cards and are counted
    for the recovery summary."""

    budget = account_budget(db)
    if budget is None or budget["cap"] <= 0:
        return False
    ratio = budget["used"] / budget["cap"]
    high = bool(state.get("budget_high"))
    if not high and ratio >= BUDGET_HIGH:
        sender.send(budget_card(budget, True), f"account budget high {ratio:.2f}")
        state["budget_high"] = True
        state.setdefault("budget_skipped", 0)
        return True
    if high and ratio < BUDGET_CLEAR:
        sender.send(
            budget_card(budget, False, int(state.get("budget_skipped", 0))),
            f"account budget clear {ratio:.2f}",
        )
        state["budget_high"] = False
        state["budget_skipped"] = 0
        return True
    return False


# Completion advances even when the leader has no trades. A stale completion
# therefore measures backfill lag, not trading activity or WS health.
REST_LAG_ALERT_SECONDS = 120


def check_feed_health(db, state: dict, sender, *, now: float, active: bool) -> bool:
    if not active:
        return False
    rows = db.execute("""
        SELECT lc.id, COALESCE(c.complete_through, lc.activation_at)
        FROM leader_config lc JOIN leader_wallet_aliases a ON a.leader_id=lc.id
        LEFT JOIN activity_rest_cursors c
          ON c.leader_id=lc.id AND lower(c.address)=lower(a.address)
        WHERE lc.enabled=1 AND a.enabled=1 AND lc.activation_at IS NOT NULL
    """).fetchall()
    from datetime import datetime
    lagging = []
    for leader_id, completed in rows:
        try:
            stamp = datetime.fromisoformat(completed.replace("Z", "+00:00")).timestamp()
            lag = now - stamp
        except (ValueError, TypeError, AttributeError):
            lag = float("inf")
        if lag > REST_LAG_ALERT_SECONDS:
            lagging.append(leader_id)
    lagging = sorted(set(lagging))
    previous = state.get("rest_feed_lagging", [])
    if lagging == previous:
        return False
    title = "REST 回填落后" if lagging else "当前无落后跟随对象"
    detail = ("跟随对象 " + ", ".join(map(str, lagging)) +
              " 的回填进度超过 120 秒未追上；请检查数据接口。WS 存活不代表回填正常。"
              if lagging else "当前启用的跟随对象均无回填落后；这不代表发生了新交易。")
    if not sender.send(_card(title, "orange" if lagging else "green",
                             [_field("状态", detail, short=False)]), title):
        return False
    state["rest_feed_lagging"] = lagging
    return True


#: The database poll is cheap; spawning a process is not, and the engine
#: stopping is not an event that needs two-second resolution.
ENGINE_CHECK_SECONDS = 15.0

#: Set once when systemctl cannot be run at all, so the operator is told the
#: alert is off rather than being reassured by its silence.
_engine_check_broken = False


def engine_active() -> bool | None:
    """Silence from the database is ambiguous -- a quiet leader and a dead
    engine look identical -- so this is the signal that tells them apart.

    A failure to run systemctl reports an unknown state (None). Keep the last
    acknowledged state rather than inventing a startup or an outage.
    """

    global _engine_check_broken
    try:
        done = subprocess.run(
            ["systemctl", "is-active", "--quiet", ENGINE_UNIT],
            timeout=5,
            check=False,
        )
    except (OSError, subprocess.SubprocessError) as error:
        # A failed liveness check is not evidence that the engine started or
        # stopped. Say why state notifications are temporarily unavailable.
        if not _engine_check_broken:
            _engine_check_broken = True
            log(f"engine check itself failed, engine-state alerts are OFF: {error}")
        return None
    if _engine_check_broken:
        _engine_check_broken = False
        log("engine check recovered")
    return done.returncode == 0


#: While the engine stays down, repeat the alert this often (OPS-04: a single
#: 06:22 card went unnoticed for 12 hours).
ENGINE_DOWN_REPEAT_SECONDS = 3600


def check_engine(state: dict, sender, *, active: bool | None, now: float) -> bool:
    """One card on each state change, an hourly reminder while down. State
    only advances when the card was sent, so a failed send is retried on the
    next check. ``now`` is wall-clock time so reminders survive a restart.
    An unknown state (None) changes nothing and sends nothing."""

    if active is None:
        return False
    was_active = state.get("engine_active", True)
    since = state.get("engine_down_since")
    if active != was_active:
        down = now - since if active and since is not None else None
        if not sender.send(engine_card(active, down), f"engine active={active}"):
            return False
        log(f"engine state notification sent: active={active}")
        state["engine_active"] = active
        if active:
            state.pop("engine_down_since", None)
            state.pop("engine_down_reminded", None)
        else:
            state["engine_down_since"] = now
            state["engine_down_reminded"] = now
        return True
    if active:
        return False
    if since is None:
        state["engine_down_since"] = state["engine_down_reminded"] = now
        return True
    if now - state.get("engine_down_reminded", since) < ENGINE_DOWN_REPEAT_SECONDS:
        return False
    if not sender.send(engine_card(False, now - since, reminder=True), "engine still down"):
        return False
    log(f"engine still-down reminder sent: down_seconds={int(now - since)}")
    state["engine_down_reminded"] = now
    return True


def main() -> int:
    credentials = _credentials()
    sender = Sender(
        credentials.get("FEISHU_APP_ID", ""),
        credentials.get("FEISHU_APP_SECRET", ""),
        credentials.get("FEISHU_CHAT_ID", ""),
    )

    # A helper rather than a separate script: finding a chat_id otherwise
    # means digging through the developer console, and this already holds the
    # credentials needed to just ask.
    if "--list-chats" in sys.argv:
        if not (sender.app_id and sender.app_secret):
            log("FEISHU_APP_ID / FEISHU_APP_SECRET are not set")
            return 2
        chats = sender.list_chats()
        if not chats:
            log("no groups visible -- is the app added to the group, and does it")
            log("hold one of im:chat / im:chat:readonly?")
            return 1
        for chat_id, name in chats:
            print(f"{chat_id}  {name}")
        return 0

    if not sender.configured:
        missing = [
            key
            for key in ("FEISHU_APP_ID", "FEISHU_APP_SECRET", "FEISHU_CHAT_ID")
            if not credentials.get(key)
        ]
        log(f"dry run, nothing will be sent -- missing {', '.join(missing)}")
    state = load_state()

    try:
        db = connect()
    except sqlite3.Error as error:
        log(f"cannot open database read-only: {error}")
        return 1

    # A first run must not replay the entire ledger into someone's phone.
    if "event_cursor" not in state or "intent_cursor" not in state:
        events, intents = max_ids(db)
        state = {"event_cursor": events, "intent_cursor": intents, "watching": []}
        save_state(state)
        log(f"first run: starting at leader_event {events}, intent {intents}")

    last_engine_check = 0.0
    last_slow_check = 0.0
    names: dict[str, str] = {}

    while True:
        try:
            now = time.monotonic()
            slow_due = now - last_slow_check >= SLOW_CHECK_SECONDS
            if slow_due:
                names = display_names()

            dirty = process_events(db, state, sender, names)
            dirty = process_intents(db, state, sender, names) or dirty

            if now - last_engine_check >= ENGINE_CHECK_SECONDS:
                last_engine_check = now
                dirty = check_engine(state, sender, active=engine_active(),
                                     now=time.time()) or dirty

            if slow_due:
                last_slow_check = now
                dirty = check_budget(db, state, sender) or dirty
                dirty = check_feed_health(db, state, sender, now=time.time(),
                                          active=state.get("engine_active", True)) or dirty

            if dirty:
                save_state(state)

        except sqlite3.Error as error:
            # A locked or briefly unavailable database is normal while the
            # engine checkpoints WAL. Losing a poll costs nothing.
            log(f"database read failed, retrying: {error}")
        except Exception as error:  # noqa: BLE001 - the loop must outlive any one pass
            log(f"unexpected error in poll, continuing: {type(error).__name__}: {error}")

        time.sleep(POLL_SECONDS)


if __name__ == "__main__":
    sys.exit(main())
