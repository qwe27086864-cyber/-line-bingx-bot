# DRAFT: VST-only. Not exchange-tested. Do not deploy or unlock yet.
from __future__ import annotations

import hashlib
import hmac
import json
import math
import os
import threading
import time
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_DOWN
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import psycopg
from psycopg.rows import dict_row

# ============================================================
# EXECUTION LIVE EXECUTOR V3 — FAIL-CLOSED ORDER RECOVERY + PROTECTION VERIFY
#
# Default state is LOCKED and cannot place an order.
# Order placement requires ALL of:
#   1) VST_EXEC_MODE in {VST,LIVE}
#   2) VST_EXEC_ENABLED=1
#   3) VST_EXEC_ALLOW_ORDER_PLACEMENT=YES_I_UNDERSTAND
#   4) vst_isolated_risk_state.enabled=true AND kill_switch=false
#   5) candidate.status=EXEC_LIVE_CANDIDATE AND exec_role=PRIMARY
#   6) protected TP+SL policy
#   7) fresh signal + depth/slippage + contract + account preflight
#
# It never changes research outcomes/candidates.
# ============================================================

DATABASE_URL = os.getenv("DATABASE_URL", "").strip()
PORT = int(os.getenv("PORT", "10000"))

MODE = os.getenv("VST_EXEC_MODE", "LOCKED").strip().upper()
ENABLED = os.getenv("VST_EXEC_ENABLED", "0").strip() == "1"
ALLOW = os.getenv("VST_EXEC_ALLOW_ORDER_PLACEMENT", "").strip() == "YES_I_UNDERSTAND"

API_KEY = os.getenv("BINGX_VST_API_KEY", "").strip()
SECRET_KEY = os.getenv("BINGX_VST_SECRET_KEY", "").strip()

POLL_SECONDS = float(os.getenv("VST_EXEC_POLL_SECONDS", "2"))
SIGNAL_MAX_AGE_SECONDS = int(os.getenv("VST_EXEC_SIGNAL_MAX_AGE_SECONDS", "20"))
PROTECTION_GRACE_SECONDS = int(os.getenv("VST_EXEC_PROTECTION_GRACE_SECONDS", "15"))
MARGIN_USDT = Decimal(os.getenv("VST_EXEC_MARGIN_USDT", "5"))
LEVERAGE = int(os.getenv("VST_EXEC_LEVERAGE", "2"))
MAX_OPEN_POSITIONS = int(os.getenv("VST_EXEC_MAX_OPEN_POSITIONS", "2"))
MAX_DAILY_ORDERS = int(os.getenv("VST_EXEC_MAX_DAILY_ORDERS", "5"))
MAX_DAILY_LOSS_USDT = Decimal(os.getenv("VST_EXEC_MAX_DAILY_LOSS_USDT", "10"))
MAX_SLIPPAGE_PCT = Decimal(os.getenv("VST_EXEC_MAX_SLIPPAGE_PCT", "0.05"))
DEPTH_LIMIT = int(os.getenv("VST_EXEC_DEPTH_LIMIT", "20"))
REQUIRE_MARGIN_TYPE = os.getenv("VST_EXEC_MARGIN_TYPE", "ISOLATED").strip().upper()
RECV_WINDOW = int(os.getenv("VST_EXEC_RECV_WINDOW", "5000"))

BASE = "https://open-api.bingx.com"
BASE_VST = "https://open-api-vst.bingx.com"

DIMENSIONS = {
    "trend": 2,
    "volume": 3,
    "spread": 4,
    "regime": 5,
    "atr": 6,
    "session": 7,
}

POLICIES = {
    "TP3_SL2_120": {"tp": 3.0, "sl": 2.0, "horizon": 120},
    "TP4_SL2P5_120": {"tp": 4.0, "sl": 2.5, "horizon": 120},
    "TP5_SL3_240": {"tp": 5.0, "sl": 3.0, "horizon": 240},
    "TP6_SL3_240": {"tp": 6.0, "sl": 3.0, "horizon": 240},
}

STATUS = {
    "service": "execution-live-executor-v3",
    "mode": MODE,
    "enabled_env": ENABLED,
    "allow_order_placement_env": ALLOW,
    "started_at": datetime.now(timezone.utc).isoformat(),
    "orders_locked": True,
    "last_scan_at": None,
    "last_preflight": None,
    "last_error": None,
}
STATUS_LOCK = threading.RLock()


def now_ms():
    return int(time.time() * 1000)


def now_iso():
    return datetime.now(timezone.utc).isoformat()


def conn():
    if not DATABASE_URL:
        raise RuntimeError("DATABASE_URL missing")
    return psycopg.connect(DATABASE_URL, autocommit=True, connect_timeout=10, row_factory=dict_row)


def init_db(c):
    c.execute("""
        CREATE TABLE IF NOT EXISTS vst_isolated_order_intents(
            id BIGSERIAL PRIMARY KEY,
            source TEXT NOT NULL,
            signal_id TEXT NOT NULL,
            symbol TEXT NOT NULL,
            position_side TEXT NOT NULL,
            intended_margin_usdt NUMERIC,
            leverage INTEGER,
            entry_price NUMERIC,
            stop_price NUMERIC,
            state TEXT NOT NULL,
            exchange_order_id TEXT,
            exchange_position_id TEXT,
            client_order_id TEXT,
            last_error TEXT,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
        )
    """)
    additions = {
        "candidate_id": "TEXT",
        "family_key": "TEXT",
        "policy_id": "TEXT",
        "event_id": "TEXT",
        "rule": "JSONB",
        "tp_pct": "NUMERIC",
        "sl_pct": "NUMERIC",
        "quantity": "NUMERIC",
        "expected_entry_price": "NUMERIC",
        "expected_slippage_pct": "NUMERIC",
        "actual_avg_price": "NUMERIC",
        "actual_qty": "NUMERIC",
        "executor_mode": "TEXT",
        "opened_at": "TIMESTAMPTZ",
        "closed_at": "TIMESTAMPTZ",
        "realized_pnl_usdt": "NUMERIC",
        "signal_at": "TIMESTAMPTZ",
        "horizon_min": "INTEGER",
        "exit_due_at": "TIMESTAMPTZ",
        "feedback_status": "TEXT",
    }
    for col, typ in additions.items():
        c.execute(f"ALTER TABLE vst_isolated_order_intents ADD COLUMN IF NOT EXISTS {col} {typ}")

    c.execute("""
        CREATE UNIQUE INDEX IF NOT EXISTS vst_isolated_order_intents_source_signal_uq
        ON vst_isolated_order_intents(source,signal_id)
    """)
    c.execute("""
        CREATE UNIQUE INDEX IF NOT EXISTS vst_isolated_order_intents_client_uq
        ON vst_isolated_order_intents(client_order_id)
        WHERE client_order_id IS NOT NULL
    """)

    c.execute("""
        CREATE TABLE IF NOT EXISTS vst_isolated_order_events(
            id BIGSERIAL PRIMARY KEY,
            intent_id BIGINT,
            event_type TEXT NOT NULL,
            event_data JSONB NOT NULL DEFAULT '{}'::jsonb,
            observed_at TIMESTAMPTZ NOT NULL DEFAULT now()
        )
    """)

    c.execute("""
        CREATE TABLE IF NOT EXISTS vst_isolated_risk_state(
            singleton BOOLEAN PRIMARY KEY DEFAULT true,
            enabled BOOLEAN NOT NULL DEFAULT false,
            kill_switch BOOLEAN NOT NULL DEFAULT true,
            reason TEXT,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
        )
    """)
    c.execute("""
        INSERT INTO vst_isolated_risk_state(singleton,enabled,kill_switch,reason)
        VALUES(true,false,true,'Awaiting live safety verification')
        ON CONFLICT(singleton) DO NOTHING
    """)

    c.execute("""
        CREATE TABLE IF NOT EXISTS vst_isolated_feedback_v1(
            candidate_id TEXT NOT NULL,
            event_id TEXT NOT NULL,
            source_mode TEXT NOT NULL,
            symbol TEXT NOT NULL,
            side TEXT NOT NULL,
            policy_id TEXT NOT NULL,
            position_id TEXT,
            opened_at TIMESTAMPTZ,
            closed_at TIMESTAMPTZ,
            expected_entry_price DOUBLE PRECISION,
            actual_entry_price DOUBLE PRECISION,
            actual_exit_price DOUBLE PRECISION,
            entry_slippage_pct DOUBLE PRECISION,
            realized_pnl_usdt DOUBLE PRECISION,
            fee_usdt DOUBLE PRECISION,
            net_pnl_usdt DOUBLE PRECISION,
            net_pct_notional DOUBLE PRECISION,
            status TEXT NOT NULL,
            raw_payload JSONB NOT NULL DEFAULT '{}'::jsonb,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            PRIMARY KEY(candidate_id,event_id,source_mode)
        )
    """)


def audit(c, intent_id, event_type, data=None):
    c.execute(
        """
        INSERT INTO vst_isolated_order_events(intent_id,event_type,event_data)
        VALUES(%s,%s,%s::jsonb)
        """,
        (intent_id, event_type, json.dumps(data or {}, separators=(",", ":"))),
    )


def risk_state(c):
    r = c.execute(
        "SELECT enabled,kill_switch,reason,updated_at FROM vst_isolated_risk_state WHERE singleton=true"
    ).fetchone()
    return dict(r or {})


def base_url():
    return BASE_VST


def management_allowed():
    """Allow risk-reducing management of existing positions after the executor was enabled."""
    return bool(
        MODE == "VST"
        and ENABLED
        and ALLOW
        and API_KEY
        and SECRET_KEY
    )


def private_allowed(c):
    """New-entry gate. DB kill switch blocks opens but not risk-reducing management."""
    r = risk_state(c)
    ok = (
        management_allowed()
        and bool(r.get("enabled"))
        and not bool(r.get("kill_switch"))
    )
    with STATUS_LOCK:
        STATUS["orders_locked"] = not ok
    return ok, r


def encode_value(v):
    if isinstance(v, (dict, list)):
        return json.dumps(v, separators=(",", ":"))
    if isinstance(v, bool):
        return "true" if v else "false"
    return str(v)


def signed_request(method, path, params=None):
    if not management_allowed():
        raise RuntimeError("VST private request blocked")
    p = dict(params or {})
    p["timestamp"] = now_ms()
    p["recvWindow"] = RECV_WINDOW
    items = sorted((k, encode_value(v)) for k, v in p.items())
    # Sign the unescaped canonical key=value string.
    signing = "&".join(f"{k}={v}" for k, v in items)
    sig = hmac.new(SECRET_KEY.encode(), signing.encode(), hashlib.sha256).hexdigest()

    encoded = urllib.parse.urlencode(items, quote_via=urllib.parse.quote)
    encoded = f"{encoded}&signature={sig}"
    headers = {
        "X-BX-APIKEY": API_KEY,
        "X-SOURCE-KEY": "BX-AI-SKILL",
        "User-Agent": "ExecutionLiveExecutor/3.0",
    }

    if method.upper() == "GET":
        req = urllib.request.Request(
            f"{base_url()}{path}?{encoded}",
            method="GET",
            headers=headers,
        )
    else:
        body = encoded.encode("utf-8")
        headers["Content-Type"] = "application/x-www-form-urlencoded"
        req = urllib.request.Request(
            f"{base_url()}{path}",
            data=body,
            method=method.upper(),
            headers=headers,
        )

    class NoRedirect(urllib.request.HTTPRedirectHandler):
        def redirect_request(self, req, fp, code, msg, headers, newurl):
            return None
    if urllib.parse.urlsplit(req.full_url).netloc != "open-api-vst.bingx.com":
        raise RuntimeError("Unexpected private endpoint")
    with urllib.request.build_opener(NoRedirect()).open(req, timeout=10) as resp:
        obj = json.loads(resp.read().decode("utf-8"))
    if int(obj.get("code", 0)) != 0:
        raise RuntimeError(f"BingX {obj.get('code')}: {obj.get('msg')}")
    return obj.get("data")


def public_get(path, params=None):
    q = urllib.parse.urlencode(params or {})
    url = f"{BASE}{path}" + (f"?{q}" if q else "")
    req = urllib.request.Request(url, headers={"User-Agent": "ExecutionLiveExecutor/3.0"})
    with urllib.request.urlopen(req, timeout=10) as resp:
        obj = json.loads(resp.read().decode("utf-8"))
    if int(obj.get("code", 0)) != 0:
        raise RuntimeError(f"BingX public {obj.get('code')}: {obj.get('msg')}")
    return obj.get("data")


def contract_info(symbol):
    data = public_get("/openApi/swap/v2/quote/contracts", {"symbol": symbol})
    if isinstance(data, list):
        for x in data:
            if x.get("symbol") == symbol:
                return x
        return data[0] if data else None
    return data


def depth(symbol):
    return public_get("/openApi/swap/v2/quote/depth", {"symbol": symbol, "limit": DEPTH_LIMIT})


def round_down_qty(qty, precision):
    step = Decimal("1").scaleb(-int(precision))
    return qty.quantize(step, rounding=ROUND_DOWN)


def simulate_fill(book, side, qty):
    levels = (book or {}).get("asks" if side == "LONG" else "bids") or []
    remaining = Decimal(qty)
    notional = Decimal("0")
    filled = Decimal("0")
    best = None
    for level in levels:
        px = Decimal(str(level[0]))
        q = Decimal(str(level[1]))
        if best is None:
            best = px
        take = min(remaining, q)
        if take <= 0:
            continue
        notional += take * px
        filled += take
        remaining -= take
        if remaining <= 0:
            break
    if filled <= 0 or remaining > 0:
        return None
    avg = notional / filled
    if side == "LONG":
        slip = (avg / best - Decimal("1")) * Decimal("100")
    else:
        slip = (Decimal("1") - avg / best) * Decimal("100")
    return {"avg": avg, "best": best, "slippage_pct": slip}


def rule_matches(pattern_key, rule):
    parts = str(pattern_key or "").split("|")
    if len(parts) < 7:
        return False
    for dim, pos in DIMENSIONS.items():
        if dim in rule:
            idx = int(pos) - 1
            if idx >= len(parts) or parts[idx] != str(rule[dim]):
                return False
    return True


def daily_net_trading_pnl():
    start = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
    rows = signed_request(
        "GET",
        "/openApi/swap/v2/user/income",
        {"startTime": int(start.timestamp() * 1000), "limit": 1000},
    ) or []
    total = Decimal("0")
    included = {"REALIZED_PNL", "TRADING_FEE", "FUNDING_FEE"}
    for r in rows:
        if str(r.get("incomeType") or "").upper() not in included:
            continue
        try:
            total += Decimal(str(r.get("income") or "0"))
        except Exception:
            pass
    return total

def daily_order_count(c):
    row = c.execute(
        """
        SELECT count(*)::int n
        FROM vst_isolated_order_intents
        WHERE created_at>=date_trunc('day',now())
          AND state IN ('SUBMITTED','VST_SUBMITTED','VST_RECOVERED','SUBMITTED_RECOVERED','PARTIAL','OPEN','CLOSED','TIMEOUT_CLOSE_SENT','UNKNOWN')
        """
    ).fetchone()
    return int((row or {}).get("n") or 0)


def account_preflight(c, symbol, side):
    dual = signed_request("GET", "/openApi/swap/v1/positionSide/dual") or {}
    if not bool(dual.get("dualSidePosition")):
        raise RuntimeError("Account must be in hedge/dual-side mode")

    mt = signed_request("GET", "/openApi/swap/v2/trade/marginType", {"symbol": symbol}) or {}
    if str(mt.get("marginType") or "").upper() != REQUIRE_MARGIN_TYPE:
        raise RuntimeError(f"{symbol} marginType must be {REQUIRE_MARGIN_TYPE}")

    lev = signed_request("GET", "/openApi/swap/v2/trade/leverage", {"symbol": symbol}) or {}
    current = int(lev.get("longLeverage") if side == "LONG" else lev.get("shortLeverage") or 0)
    if current != LEVERAGE:
        raise RuntimeError(f"{symbol} {side} leverage must already be {LEVERAGE}; current={current}")

    pnl = daily_net_trading_pnl()
    if pnl <= -MAX_DAILY_LOSS_USDT:
        raise RuntimeError(f"Daily realized PnL kill: {pnl} USDT")
    if daily_order_count(c) >= MAX_DAILY_ORDERS:
        raise RuntimeError("Daily order count limit reached")

    return {
        "dual": True,
        "margin_type": REQUIRE_MARGIN_TYPE,
        "leverage": current,
        "daily_net_trading_pnl": str(pnl),
        "daily_orders": daily_order_count(c),
    }


def candidate_rows(c):
    if not c.execute(
        "SELECT to_regclass('public.execution_regime_memory_v1') t"
    ).fetchone()["t"]:
        return []
    return c.execute(
        """
        SELECT c.candidate_id,c.family_key,c.event_type,c.side,c.policy_id,
               c.rule,c.metrics,c.status,c.exec_role,m.runtime_state
        FROM execution_discovery_v1_candidates c
        JOIN execution_regime_memory_v1 m USING(candidate_id)
        WHERE c.status='EXEC_LIVE_CANDIDATE'
          AND c.exec_role='PRIMARY'
          AND m.runtime_state='ACTIVE_PRIMARY'
        ORDER BY c.family_key
        """
    ).fetchall()


def open_position_count():
    rows = signed_request("GET", "/openApi/swap/v2/user/positions") or []
    active = []
    for p in rows:
        try:
            if abs(Decimal(str(p.get("positionAmt") or "0"))) > 0:
                active.append(p)
        except Exception:
            pass
    return active


def recent_events(c, event_type):
    return c.execute(
        """
        SELECT event_id,symbol,event_type,created_at,payload
        FROM market_research_v8_events
        WHERE finalized=false
          AND event_type=%s
          AND created_at>=now()-(%s * interval '1 second')
        ORDER BY created_at
        LIMIT 500
        """,
        (event_type, SIGNAL_MAX_AGE_SECONDS),
    ).fetchall()


def signal_time(ev):
    payload = ev["payload"] or {}
    raw = payload.get("decision_time") or payload.get("time")
    if raw:
        try:
            dt = datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return dt.astimezone(timezone.utc)
        except Exception:
            pass
    return ev["created_at"]


def build_client_id(candidate_id, event_id, side):
    raw = f"{candidate_id}|{event_id}|{side}"
    return ("gx" + hashlib.sha1(raw.encode()).hexdigest()[:36]).lower()


def prepare_intent(c, cand, ev):
    sig_at = signal_time(ev)
    age_seconds = (datetime.now(timezone.utc) - sig_at).total_seconds()
    if age_seconds < 0 or age_seconds > SIGNAL_MAX_AGE_SECONDS:
        return None

    rule = cand["rule"] or {}
    if not rule_matches((ev["payload"] or {}).get("pattern_key"), rule):
        return None

    policy = POLICIES.get(cand["policy_id"])
    if not policy:
        return None

    signal_id = f"{cand['candidate_id']}:{ev['event_id']}"
    existing = c.execute(
        "SELECT id FROM vst_isolated_order_intents WHERE source='EXEC_V5' AND signal_id=%s",
        (signal_id,),
    ).fetchone()
    if existing:
        return None

    symbol = str(ev["symbol"]).upper()
    side = str(cand["side"]).upper()
    ci = contract_info(symbol)
    if not ci or str(ci.get("apiStateOpen")).lower() != "true":
        raise RuntimeError(f"{symbol} API opening unavailable")

    book = depth(symbol)
    top = (book.get("asks") if side == "LONG" else book.get("bids")) or []
    if not top:
        raise RuntimeError(f"{symbol} empty depth")
    best = Decimal(str(top[0][0]))

    notional = MARGIN_USDT * Decimal(LEVERAGE)
    qty = round_down_qty(notional / best, int(ci.get("quantityPrecision") or 0))
    min_qty = Decimal(str(ci.get("tradeMinQuantity") or "0"))
    min_usdt = Decimal(str(ci.get("tradeMinUSDT") or "0"))
    if qty <= 0 or qty < min_qty or qty * best < min_usdt:
        raise RuntimeError(f"{symbol} calculated order below exchange minimum")

    fill = simulate_fill(book, side, qty)
    if not fill:
        raise RuntimeError(f"{symbol} insufficient displayed depth")
    if fill["slippage_pct"] > MAX_SLIPPAGE_PCT:
        raise RuntimeError(f"{symbol} expected slippage {fill['slippage_pct']}% exceeds limit")

    tp_pct = Decimal(str(policy["tp"]))
    sl_pct = Decimal(str(policy["sl"]))
    entry = fill["avg"]
    if side == "LONG":
        tp_price = entry * (Decimal("1") + tp_pct / Decimal("100"))
        sl_price = entry * (Decimal("1") - sl_pct / Decimal("100"))
        order_side = "BUY"
    else:
        tp_price = entry * (Decimal("1") - tp_pct / Decimal("100"))
        sl_price = entry * (Decimal("1") + sl_pct / Decimal("100"))
        order_side = "SELL"

    pp = int(ci.get("pricePrecision") or 0)
    pstep = Decimal("1").scaleb(-pp)
    tp_price = tp_price.quantize(pstep)
    sl_price = sl_price.quantize(pstep)

    client_id = build_client_id(cand["candidate_id"], ev["event_id"], side)

    row = c.execute(
        """
        INSERT INTO vst_isolated_order_intents(
            source,signal_id,symbol,position_side,intended_margin_usdt,leverage,
            entry_price,stop_price,state,client_order_id,
            candidate_id,family_key,policy_id,event_id,rule,tp_pct,sl_pct,
            quantity,expected_entry_price,expected_slippage_pct,executor_mode,
            signal_at,horizon_min,exit_due_at
        )
        VALUES(
            'EXEC_V5',%s,%s,%s,%s,%s,%s,%s,'PREPARED',%s,
            %s,%s,%s,%s,%s::jsonb,%s,%s,%s,%s,%s,%s,
            %s,%s,%s
        )
        ON CONFLICT(source,signal_id) DO NOTHING
        RETURNING id
        """,
        (
            signal_id, symbol, side, MARGIN_USDT, LEVERAGE, entry, sl_price, client_id,
            cand["candidate_id"], cand["family_key"], cand["policy_id"], ev["event_id"],
            json.dumps(rule, separators=(",", ":")), tp_pct, sl_pct, qty, entry,
            fill["slippage_pct"], MODE,
            sig_at, int(policy["horizon"]),
            sig_at + timedelta(minutes=int(policy["horizon"])),
        ),
    ).fetchone()
    if not row:
        return None

    intent_id = row["id"]
    audit(c, intent_id, "INTENT_PREPARED", {
        "candidate_id": cand["candidate_id"],
        "event_id": ev["event_id"],
        "symbol": symbol,
        "side": side,
        "qty": str(qty),
        "expected_entry": str(entry),
        "expected_slippage_pct": str(fill["slippage_pct"]),
        "tp_price": str(tp_price),
        "sl_price": str(sl_price),
        "orders_locked": not private_allowed(c)[0],
    })

    return {
        "intent_id": intent_id,
        "symbol": symbol,
        "side": side,
        "order_side": order_side,
        "qty": qty,
        "tp_price": tp_price,
        "sl_price": sl_price,
        "client_id": client_id,
        "candidate_id": cand["candidate_id"],
        "policy_id": cand["policy_id"],
    }


def trip_kill(c, reason):
    c.execute(
        """
        UPDATE vst_isolated_risk_state
        SET enabled=false,kill_switch=true,reason=%s,updated_at=now()
        WHERE singleton=true
        """,
        (str(reason)[:500],),
    )
    print(
        "VST_EXEC_KILL "
        + json.dumps({"reason": str(reason)[:500]}, separators=(",", ":")),
        flush=True,
    )


def query_order_by_client_id(symbol, client_order_id):
    return signed_request(
        "GET",
        "/openApi/swap/v2/trade/order",
        {"symbol": symbol, "clientOrderId": client_order_id},
    ) or {}


def order_id_from_payload(data):
    if isinstance(data, dict) and isinstance(data.get("order"), dict):
        data = data["order"]
    if isinstance(data, dict):
        return str(data.get("orderID") or data.get("orderId") or "")
    return ""


def protective_orders_present(symbol, position_side):
    data = signed_request(
        "GET",
        "/openApi/swap/v2/trade/openOrders",
        {"symbol": symbol},
    ) or []

    if isinstance(data, dict):
        rows = data.get("orders") or data.get("data") or []
    else:
        rows = data

    types = set()
    for r in rows or []:
        if str(r.get("positionSide") or "").upper() != str(position_side).upper():
            continue
        typ = str(r.get("type") or "").upper()
        if typ:
            types.add(typ)

    has_sl = any(t in types for t in ("STOP_MARKET", "STOP"))
    has_tp = any(t in types for t in ("TAKE_PROFIT_MARKET", "TAKE_PROFIT"))
    return has_sl and has_tp, sorted(types)


def submit_intent(c, x):
    allowed, rs = private_allowed(c)
    if not allowed:
        audit(c, x["intent_id"], "ORDER_BLOCKED", {"risk_state": rs, "mode": MODE})
        c.execute(
            "UPDATE vst_isolated_order_intents SET state='LOCKED',updated_at=now() WHERE id=%s",
            (x["intent_id"],),
        )
        return

    positions = open_position_count()
    if len(positions) >= MAX_OPEN_POSITIONS:
        raise RuntimeError("Max open positions reached")
    for p in positions:
        if str(p.get("symbol")) == x["symbol"] and str(p.get("positionSide")).upper() == x["side"]:
            raise RuntimeError("Same symbol/side position already open; pyramiding disabled")

    pf = account_preflight(c, x["symbol"], x["side"])
    with STATUS_LOCK:
        STATUS["last_preflight"] = pf

    params = {
        "symbol": x["symbol"],
        "side": x["order_side"],
        "positionSide": x["side"],
        "type": "MARKET",
        "quantity": str(x["qty"]),
        "clientOrderId": x["client_id"],
        "stopLoss": json.dumps({
            "type": "STOP_MARKET",
            "stopPrice": float(x["sl_price"]),
            "workingType": "MARK_PRICE",
        }, separators=(",", ":")),
        "takeProfit": json.dumps({
            "type": "TAKE_PROFIT_MARKET",
            "stopPrice": float(x["tp_price"]),
            "workingType": "MARK_PRICE",
        }, separators=(",", ":")),
    }

    # VST uses the same real order endpoint against BingX's virtual-trading host.
    # /order/test is intentionally not used because it creates no order and cannot
    # validate the full fill/position/TP-SL lifecycle.
    state = "VST_SUBMITTED" if MODE == "VST" else "SUBMITTED"

    try:
        data = signed_request("POST", "/openApi/swap/v2/trade/order", params) or {}
        order_id = order_id_from_payload(data)
        if not order_id:
            recovered = query_order_by_client_id(x["symbol"], x["client_id"])
            order_id = order_id_from_payload(recovered)
            if not order_id:
                raise RuntimeError("POST returned no orderId and recovery found no order")
            data = recovered
            state = "VST_RECOVERED" if MODE == "VST" else "SUBMITTED_RECOVERED"
    except Exception as exc:
        try:
            recovered = query_order_by_client_id(x["symbol"], x["client_id"])
            order_id = order_id_from_payload(recovered)
            if not order_id:
                raise RuntimeError("order not found by clientOrderId")
            data = recovered
            state = "VST_RECOVERED" if MODE == "VST" else "SUBMITTED_RECOVERED"
            audit(
                c,
                x["intent_id"],
                "AMBIGUOUS_POST_RECOVERED",
                {
                    "client_order_id": x["client_id"],
                    "original_error": f"{type(exc).__name__}: {str(exc)[:300]}",
                    "order_id": order_id,
                },
            )
        except Exception as recovery_exc:
            c.execute(
                """
                UPDATE vst_isolated_order_intents
                SET state='UNKNOWN',last_error=%s,updated_at=now()
                WHERE id=%s
                """,
                (
                    f"POST={type(exc).__name__}: {str(exc)[:220]} | "
                    f"RECOVERY={type(recovery_exc).__name__}: {str(recovery_exc)[:220]}",
                    x["intent_id"],
                ),
            )
            trip_kill(c, f"Ambiguous order result for {x['client_id']}")
            raise RuntimeError("Ambiguous order result; kill switch engaged")

    c.execute(
        """
        UPDATE vst_isolated_order_intents
        SET state=%s,exchange_order_id=%s,updated_at=now()
        WHERE id=%s
        """,
        (state, order_id or None, x["intent_id"]),
    )
    audit(c, x["intent_id"], state, {"order_id": order_id, "preflight": pf})


def close_position_by_id(c, intent_id, position_id):
    if not management_allowed():
        return False
    data = signed_request(
        "POST",
        "/openApi/swap/v1/trade/closePosition",
        {"positionId": position_id},
    ) or {}
    audit(c, intent_id, "TIMEOUT_CLOSE_SENT", {"position_id": position_id, "response": data})
    c.execute(
        """
        UPDATE vst_isolated_order_intents
        SET state='TIMEOUT_CLOSE_SENT',updated_at=now()
        WHERE id=%s
        """,
        (intent_id,),
    )
    return True


def first_number(obj, names):
    for name in names:
        if name in (obj or {}) and obj.get(name) not in (None, ""):
            try:
                return float(obj.get(name))
            except Exception:
                pass
    return None


def capture_feedback(c, intent):
    mode = "VST" if MODE == "VST" else "LIVE"
    position_id = str(intent.get("exchange_position_id") or "")
    raw = {}
    record = None

    if management_allowed() and intent.get("opened_at"):
        start_ms = int((intent["opened_at"] - timedelta(minutes=10)).timestamp() * 1000)
        end_ms = int((datetime.now(timezone.utc) + timedelta(minutes=5)).timestamp() * 1000)
        params = {
            "symbol": intent["symbol"],
            "startTs": start_ms,
            "endTs": end_ms,
            "pageIndex": 0,
            "pageSize": 100,
        }
        if position_id:
            params["positionId"] = position_id
        try:
            raw = signed_request(
                "GET",
                "/openApi/swap/v1/trade/positionHistory",
                params,
            ) or {}
            rows = raw.get("positionHistory", []) if isinstance(raw, dict) else []
            if position_id:
                for x in rows:
                    if str(x.get("positionId") or "") == position_id:
                        record = x
                        break
            elif len(rows) == 1:
                record = rows[0]
        except Exception as exc:
            raw = {"feedback_error": f"{type(exc).__name__}: {str(exc)[:500]}"}

    realized = first_number(
        record or {},
        ("realizedPnl","realisedPnl","realizedProfit","realisedProfit","pnl","profit"),
    )
    fee = first_number(record or {}, ("fee","fees","commission","tradingFee"))
    exit_price = first_number(
        record or {},
        ("avgClosePrice","closeAvgPrice","avgExitPrice","closePrice"),
    )

    expected = float(intent["expected_entry_price"]) if intent.get("expected_entry_price") is not None else None
    actual = float(intent["actual_avg_price"]) if intent.get("actual_avg_price") is not None else None
    side = str(intent.get("position_side") or "").upper()
    slippage = None
    if expected and actual and expected > 0:
        slippage = ((actual / expected - 1.0) * 100.0) if side == "LONG" else ((expected / actual - 1.0) * 100.0)

    net_pnl = None
    if realized is not None:
        if fee is None:
            net_pnl = None
        elif fee <= 0:
            net_pnl = realized + fee
        else:
            net_pnl = realized - fee

    notional = None
    if actual and intent.get("actual_qty") is not None:
        notional = abs(actual * float(intent["actual_qty"]))
    net_pct = (net_pnl / notional * 100.0) if net_pnl is not None and notional and notional > 0 else None

    feedback_status = "CLOSED" if net_pct is not None else "CLOSED_RAW_ONLY"
    c.execute(
        """
        INSERT INTO vst_isolated_feedback_v1(
            candidate_id,event_id,source_mode,symbol,side,policy_id,position_id,
            opened_at,closed_at,expected_entry_price,actual_entry_price,actual_exit_price,
            entry_slippage_pct,realized_pnl_usdt,fee_usdt,net_pnl_usdt,net_pct_notional,
            status,raw_payload,updated_at
        )
        VALUES(
            %s,%s,%s,%s,%s,%s,%s,%s,now(),%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb,now()
        )
        ON CONFLICT(candidate_id,event_id,source_mode) DO UPDATE SET
            position_id=excluded.position_id,
            opened_at=excluded.opened_at,
            closed_at=excluded.closed_at,
            expected_entry_price=excluded.expected_entry_price,
            actual_entry_price=excluded.actual_entry_price,
            actual_exit_price=excluded.actual_exit_price,
            entry_slippage_pct=excluded.entry_slippage_pct,
            realized_pnl_usdt=excluded.realized_pnl_usdt,
            fee_usdt=excluded.fee_usdt,
            net_pnl_usdt=excluded.net_pnl_usdt,
            net_pct_notional=excluded.net_pct_notional,
            status=excluded.status,
            raw_payload=excluded.raw_payload,
            updated_at=now()
        """,
        (
            intent["candidate_id"],intent["event_id"],mode,intent["symbol"],
            intent["position_side"],intent["policy_id"],position_id or None,
            intent.get("opened_at"),expected,actual,exit_price,slippage,realized,fee,
            net_pnl,net_pct,feedback_status,json.dumps(raw,default=str,separators=(",", ":")),
        ),
    )
    c.execute(
        """
        UPDATE vst_isolated_order_intents
        SET feedback_status=%s,realized_pnl_usdt=%s,updated_at=now()
        WHERE id=%s
        """,
        (feedback_status, net_pnl, intent["id"]),
    )
    audit(c, intent["id"], "FEEDBACK_CAPTURED", {
        "mode": mode,
        "status": feedback_status,
        "net_pct_notional": net_pct,
        "entry_slippage_pct": slippage,
    })


def normalize_order(data):
    if isinstance(data, dict) and isinstance(data.get("order"), dict):
        return data["order"]
    return data if isinstance(data, dict) else {}


def reconcile_intents(c):
    # Existing positions remain managed even when the DB kill switch blocks new entries.
    if not management_allowed():
        return

    rows = c.execute(
        """
        SELECT *
        FROM vst_isolated_order_intents
        WHERE state IN ('SUBMITTED','SUBMITTED_RECOVERED','VST_SUBMITTED','VST_RECOVERED','PARTIAL','OPEN','TIMEOUT_CLOSE_SENT')
        ORDER BY created_at
        LIMIT 200
        """
    ).fetchall()

    positions_cache = {}
    for r in rows:
        try:
            if r["state"] in ("SUBMITTED", "SUBMITTED_RECOVERED", "VST_SUBMITTED", "VST_RECOVERED", "PARTIAL"):
                data = signed_request(
                    "GET",
                    "/openApi/swap/v2/trade/order",
                    {"symbol": r["symbol"], "clientOrderId": r["client_order_id"]},
                )
                o = normalize_order(data)
                st = str(o.get("status") or "").upper()
                avg = o.get("avgPrice")
                qty = o.get("executedQty") or o.get("origQty")
                oid = str(o.get("orderID") or o.get("orderId") or "")

                if st == "FILLED":
                    c.execute(
                        """
                        UPDATE vst_isolated_order_intents
                        SET state='OPEN',exchange_order_id=COALESCE(%s,exchange_order_id),
                            actual_avg_price=NULLIF(%s,'')::numeric,
                            actual_qty=NULLIF(%s,'')::numeric,
                            opened_at=COALESCE(opened_at,now()),updated_at=now()
                        WHERE id=%s
                        """,
                        (oid or None, str(avg or ""), str(qty or ""), r["id"]),
                    )
                    audit(c, r["id"], "ORDER_FILLED", {"order": o})
                elif st in ("PARTIALLYFILLED", "PARTIALLY_FILLED"):
                    c.execute(
                        """
                        UPDATE vst_isolated_order_intents
                        SET state='PARTIAL',exchange_order_id=COALESCE(%s,exchange_order_id),
                            actual_avg_price=NULLIF(%s,'')::numeric,
                            actual_qty=NULLIF(%s,'')::numeric,updated_at=now()
                        WHERE id=%s
                        """,
                        (oid or None, str(avg or ""), str(qty or ""), r["id"]),
                    )
                elif st in ("CANCELLED", "CANCELED", "FAILED", "EXPIRED"):
                    c.execute(
                        """
                        UPDATE vst_isolated_order_intents
                        SET state=%s,exchange_order_id=COALESCE(%s,exchange_order_id),
                            closed_at=now(),updated_at=now()
                        WHERE id=%s
                        """,
                        (st, oid or None, r["id"]),
                    )
                    audit(c, r["id"], "ORDER_TERMINAL", {"status": st, "order": o})

            current = c.execute(
                "SELECT * FROM vst_isolated_order_intents WHERE id=%s",
                (r["id"],),
            ).fetchone()
            if not current or current["state"] not in ("OPEN", "TIMEOUT_CLOSE_SENT"):
                continue

            symbol = current["symbol"]
            if symbol not in positions_cache:
                positions_cache[symbol] = signed_request(
                    "GET", "/openApi/swap/v2/user/positions", {"symbol": symbol}
                ) or []

            matching = []
            for pos in positions_cache[symbol]:
                try:
                    amt = Decimal(str(pos.get("positionAmt") or "0"))
                except Exception:
                    amt = Decimal("0")
                if (
                    str(pos.get("positionSide") or "").upper()
                    == str(current["position_side"]).upper()
                    and abs(amt) > 0
                ):
                    matching.append(pos)

            if matching:
                pos = matching[0]
                position_id = str(pos.get("positionId") or "") or None
                c.execute(
                    """
                    UPDATE vst_isolated_order_intents
                    SET exchange_position_id=%s,updated_at=now()
                    WHERE id=%s
                    """,
                    (position_id, current["id"]),
                )

                if current["state"] == "OPEN":
                    opened_at = current.get("opened_at")
                    open_age = (
                        (datetime.now(timezone.utc) - opened_at).total_seconds()
                        if opened_at
                        else PROTECTION_GRACE_SECONDS + 1
                    )

                    if open_age >= PROTECTION_GRACE_SECONDS:
                        try:
                            protected, order_types = protective_orders_present(
                                current["symbol"],
                                current["position_side"],
                            )
                        except Exception as exc:
                            trip_kill(
                                c,
                                f"TP/SL verification error for intent {current['id']}: {exc}",
                            )
                            protected = False
                            order_types = []

                        if not protected:
                            audit(
                                c,
                                current["id"],
                                "PROTECTION_MISSING",
                                {
                                    "open_order_types": order_types,
                                    "grace_seconds": PROTECTION_GRACE_SECONDS,
                                },
                            )
                            trip_kill(
                                c,
                                f"Missing exchange TP/SL for intent {current['id']}",
                            )
                            if position_id:
                                close_position_by_id(c, current["id"], position_id)
                            continue

                if (
                    current.get("exit_due_at")
                    and datetime.now(timezone.utc) >= current["exit_due_at"]
                    and current["state"] == "OPEN"
                    and position_id
                ):
                    close_position_by_id(c, current["id"], position_id)
            else:
                c.execute(
                    """
                    UPDATE vst_isolated_order_intents
                    SET state='CLOSED',closed_at=COALESCE(closed_at,now()),updated_at=now()
                    WHERE id=%s AND state IN ('OPEN','TIMEOUT_CLOSE_SENT')
                    """,
                    (current["id"],),
                )
                audit(c, current["id"], "POSITION_CLOSED", {
                    "note": "No remaining position; TP/SL/timeout/external close may have completed."
                })
                fresh = c.execute(
                    "SELECT * FROM vst_isolated_order_intents WHERE id=%s",
                    (current["id"],),
                ).fetchone()
                if fresh:
                    capture_feedback(c, fresh)
        except Exception as exc:
            c.execute(
                """
                UPDATE vst_isolated_order_intents
                SET last_error=%s,updated_at=now()
                WHERE id=%s
                """,
                (f"{type(exc).__name__}: {str(exc)[:500]}", r["id"]),
            )


def scan_once(c):
    if not private_allowed(c)[0]:
        return
    candidates = candidate_rows(c)
    for cand in candidates:
        for ev in recent_events(c, cand["event_type"]):
            try:
                x = prepare_intent(c, cand, ev)
                if x:
                    submit_intent(c, x)
            except Exception as exc:
                with STATUS_LOCK:
                    STATUS["last_error"] = f"{type(exc).__name__}: {str(exc)[:500]}"
    with STATUS_LOCK:
        STATUS["last_scan_at"] = now_iso()


class Handler(BaseHTTPRequestHandler):
    def _json(self, code, obj):
        b = json.dumps(obj, default=str, ensure_ascii=False, indent=2).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(b)))
        self.end_headers()
        self.wfile.write(b)

    def do_GET(self):
        if self.path.split("?")[0] not in ("/", "/health", "/status"):
            self._json(404, {"error": "not_found"})
            return
        try:
            with conn() as c:
                rs = risk_state(c)
                live = c.execute(
                    """
                    SELECT count(*)::int n
                    FROM execution_discovery_v1_candidates
                    WHERE status='EXEC_LIVE_CANDIDATE' AND exec_role='PRIMARY'
                    """
                ).fetchone()["n"]
                intents = c.execute(
                    """
                    SELECT state,count(*)::int n
                    FROM vst_isolated_order_intents
                    GROUP BY state ORDER BY state
                    """
                ).fetchall()
                allowed, _ = private_allowed(c)
            with STATUS_LOCK:
                payload = dict(STATUS)
            payload.update({
                "ok": True,
                "orders_locked": not allowed,
                "risk_state": rs,
                "live_primary_candidates": int(live or 0),
                "intent_counts": intents,
                "safety": {
                    "requires_live_candidate": True,
                    "requires_v5_active_primary": True,
                    "regime_dormant_blocks_new_entries": True,
                    "live_feedback_written_separately": True,
                    "timeout_exit_matches_research_policy": True,
                    "requires_primary_role": True,
                    "requires_hard_tp_sl": True,
                    "hedge_mode_required": True,
                    "margin_type_required": REQUIRE_MARGIN_TYPE,
                    "pyramiding_disabled": True,
                    "max_open_positions": MAX_OPEN_POSITIONS,
                    "max_daily_orders": MAX_DAILY_ORDERS,
                    "max_daily_loss_usdt": str(MAX_DAILY_LOSS_USDT),
                    "daily_loss_includes": ["REALIZED_PNL","TRADING_FEE","FUNDING_FEE"],
                    "signal_max_age_seconds": SIGNAL_MAX_AGE_SECONDS,
                    "ambiguous_order_recovery": True,
                    "exchange_tp_sl_verified_after_fill": True,
                    "protection_grace_seconds": PROTECTION_GRACE_SECONDS,
                    "max_slippage_pct": str(MAX_SLIPPAGE_PCT),
                },
            })
            self._json(200, payload)
        except Exception as exc:
            self._json(500, {"ok": False, "error": str(exc), "orders_locked": True})

    def log_message(self, fmt, *args):
        return


def serve_http():
    ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()


def main():
    if MODE not in ("LOCKED", "VST"):
        raise RuntimeError("VST_EXEC_MODE must be LOCKED or VST")
    if MARGIN_USDT <= 0 or LEVERAGE <= 0:
        raise RuntimeError("margin/leverage must be positive")

    with conn() as c:
        init_db(c)

    print(json.dumps({
        "service": "execution-live-executor-v3",
        "mode": MODE,
        "orders_locked_by_default": True,
        "enabled_env": ENABLED,
        "allow_order_placement_env": ALLOW,
        "margin_usdt": str(MARGIN_USDT),
        "leverage": LEVERAGE,
        "requires_db_kill_switch_off": True,
        "requires_exec_live_candidate_primary": True,
        "requires_hard_tp_sl": True,
    }, separators=(",", ":")), flush=True)

    threading.Thread(target=serve_http, daemon=True).start()

    last_reconcile = 0.0
    while True:
        try:
            with conn() as c:
                scan_once(c)
                now_mon = time.monotonic()
                if now_mon - last_reconcile >= 5:
                    reconcile_intents(c)
                    last_reconcile = now_mon
        except Exception as exc:
            with STATUS_LOCK:
                STATUS["last_error"] = f"{type(exc).__name__}: {str(exc)[:500]}"
        time.sleep(POLL_SECONDS)


if __name__ == "__main__":
    main()
