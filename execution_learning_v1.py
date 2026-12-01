from __future__ import annotations

import hashlib
import json
import math
import os
import threading
import time
import urllib.request
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import psycopg
from psycopg.rows import dict_row

# ============================================================
# EXECUTION LEARNING V1 — REAL-TIME SHADOW / NO ORDERS
# ============================================================
# Purpose
# 1) Read fresh market_research_v8_events only (never modify them).
# 2) Capture executable LONG/SHORT entry prices from public BingX bid/ask.
# 3) Forward-track TP/SL/time exits using public BingX bid/ask.
# 4) Store execution-aware net outcomes (fees + real spread embedded in prices).
# 5) Discover/rank new executable cores every 6h from those outcomes.
#
# Safety
# - Public market-data endpoints only.
# - No private API key, signing code, account endpoint, or order endpoint.
# - Writes ONLY execution_learning_v1_* tables.
# - Existing market_research_*, core_discovery_*, C9, Holdout and orders untouched.
# ============================================================

DATABASE_URL = os.getenv("DATABASE_URL", "").strip()
PORT = int(os.getenv("PORT", "10000"))
POLL_SECONDS = float(os.getenv("EXEC_POLL_SECONDS", "5"))
PRICE_POLL_SECONDS = float(os.getenv("EXEC_PRICE_POLL_SECONDS", "15"))
SIGNAL_MAX_AGE_SECONDS = int(os.getenv("EXEC_SIGNAL_MAX_AGE_SECONDS", "45"))
FEE_PER_SIDE_PCT = float(os.getenv("EXEC_FEE_PER_SIDE_PCT", "0.05"))
DISCOVERY_EVERY_SECONDS = int(os.getenv("EXEC_DISCOVERY_EVERY_SECONDS", str(6 * 3600)))
MAX_OPEN_SIGNALS = int(os.getenv("EXEC_MAX_OPEN_SIGNALS", "3000"))

TRAIN_FRAC = float(os.getenv("EXEC_TRAIN_FRAC", "0.70"))
MIN_TRAIN = int(os.getenv("EXEC_MIN_TRAIN", "40"))
MIN_OOS = int(os.getenv("EXEC_MIN_OOS", "15"))
MIN_TRAIN_AVG = float(os.getenv("EXEC_MIN_TRAIN_AVG", "0.10"))
MIN_OOS_AVG = float(os.getenv("EXEC_MIN_OOS_AVG", "0.05"))
MIN_TRAIN_PF = float(os.getenv("EXEC_MIN_TRAIN_PF", "1.15"))
MIN_OOS_PF = float(os.getenv("EXEC_MIN_OOS_PF", "1.10"))
LIVE_N = int(os.getenv("EXEC_LIVE_N", "100"))
LIVE_MIN_SPAN_H = float(os.getenv("EXEC_LIVE_MIN_SPAN_H", "168"))
LIVE_MIN_PF = float(os.getenv("EXEC_LIVE_MIN_PF", "1.25"))
LIVE_MIN_ROBUST = float(os.getenv("EXEC_LIVE_MIN_ROBUST", "0.08"))
CLIP = float(os.getenv("EXEC_CLIP_NET_PCT", "5.0"))
FAMILY_STANDBY = int(os.getenv("EXEC_FAMILY_STANDBY", "4"))

BINGX_BASE = "https://open-api.bingx.com"
SERVICE_STARTED_AT = datetime.now(timezone.utc)

# Small, explicit policy grid. Discovery selects the policy as part of the core.
POLICIES = {
    "TP3_SL2_120": {"tp": 3.0, "sl": 2.0, "horizon": 120},
    "TP4_SL2P5_120": {"tp": 4.0, "sl": 2.5, "horizon": 120},
    "TP5_SL3_240": {"tp": 5.0, "sl": 3.0, "horizon": 240},
    "TP6_SL3_240": {"tp": 6.0, "sl": 3.0, "horizon": 240},
    "H60": {"tp": None, "sl": None, "horizon": 60},
    "H120": {"tp": None, "sl": None, "horizon": 120},
    "H240": {"tp": None, "sl": None, "horizon": 240},
}

DIMENSIONS = {
    "trend": 2,
    "volume": 3,
    "spread": 4,
    "regime": 5,
    "atr": 6,
    "session": 7,
}
GROUPS = [
    ("COARSE", ()),
    ("MOD_TREND", ("trend",)),
    ("MOD_VOLUME", ("volume",)),
    ("MOD_SPREAD", ("spread",)),
    ("MOD_REGIME", ("regime",)),
    ("MOD_ATR", ("atr",)),
    ("MOD_SESSION", ("session",)),
    ("PAIR_TREND_REGIME", ("trend", "regime")),
    ("PAIR_TREND_ATR", ("trend", "atr")),
    ("PAIR_ATR_SESSION", ("atr", "session")),
    ("PAIR_REGIME_SESSION", ("regime", "session")),
    ("PAIR_VOLUME_SPREAD", ("volume", "spread")),
    ("FINE", ("trend", "volume", "spread", "regime", "atr", "session")),
]

STATUS = {
    "service": "execution-learning-v1",
    "mode": "REALTIME_EXECUTION_SHADOW_NO_ORDERS",
    "started_at": SERVICE_STARTED_AT.isoformat(),
    "captured_signals": 0,
    "open_signals": 0,
    "closed_outcomes": 0,
    "last_signal_scan_at": None,
    "last_price_poll_at": None,
    "last_discovery_at": None,
    "last_discovery": None,
    "seeded_c9_rows": 0,
    "errors": [],
}
STATUS_LOCK = threading.RLock()


def now_utc():
    return datetime.now(timezone.utc)


def iso(dt=None):
    dt = dt or now_utc()
    return dt.astimezone(timezone.utc).isoformat()


def safe_float(v, default=None):
    try:
        x = float(v)
        return x if math.isfinite(x) else default
    except Exception:
        return default


def record_error(where, exc):
    row = {"at": iso(), "where": where, "error": f"{type(exc).__name__}: {str(exc)[:500]}"}
    with STATUS_LOCK:
        STATUS["errors"] = (STATUS.get("errors", []) + [row])[-30:]
    print("EXEC_LEARNING_ERROR " + json.dumps(row, separators=(",", ":")), flush=True)


def conn():
    if not DATABASE_URL:
        raise RuntimeError("DATABASE_URL missing")
    return psycopg.connect(DATABASE_URL, autocommit=True, connect_timeout=10, row_factory=dict_row)


def init_db(c):
    # Own namespace only.
    c.execute("""
        CREATE TABLE IF NOT EXISTS execution_learning_v1_signals(
            event_id TEXT NOT NULL,
            side TEXT NOT NULL,
            symbol TEXT NOT NULL,
            event_type TEXT NOT NULL,
            pattern_key TEXT NOT NULL,
            signal_at TIMESTAMPTZ NOT NULL,
            captured_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            capture_delay_ms INTEGER,
            signal_price DOUBLE PRECISION,
            observed_entry_price DOUBLE PRECISION NOT NULL,
            entry_bid DOUBLE PRECISION,
            entry_ask DOUBLE PRECISION,
            entry_spread_pct DOUBLE PRECISION,
            status TEXT NOT NULL DEFAULT 'OPEN',
            last_price DOUBLE PRECISION,
            mfe_pct DOUBLE PRECISION NOT NULL DEFAULT 0,
            mae_pct DOUBLE PRECISION NOT NULL DEFAULT 0,
            policy_state JSONB NOT NULL,
            raw_context JSONB NOT NULL DEFAULT '{}'::jsonb,
            closed_at TIMESTAMPTZ,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            PRIMARY KEY(event_id, side)
        )
    """)
    c.execute("""
        CREATE INDEX IF NOT EXISTS execution_learning_v1_signals_open_idx
        ON execution_learning_v1_signals(status, signal_at)
    """)
    c.execute("""
        CREATE TABLE IF NOT EXISTS execution_learning_v1_outcomes(
            event_id TEXT NOT NULL,
            side TEXT NOT NULL,
            policy_id TEXT NOT NULL,
            source TEXT NOT NULL DEFAULT 'GENERIC_LIVE_SHADOW',
            symbol TEXT NOT NULL,
            event_type TEXT NOT NULL,
            pattern_key TEXT NOT NULL,
            signal_at TIMESTAMPTZ NOT NULL,
            captured_at TIMESTAMPTZ,
            closed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            capture_delay_ms INTEGER,
            entry_price DOUBLE PRECISION,
            exit_price DOUBLE PRECISION,
            entry_spread_pct DOUBLE PRECISION,
            exit_spread_pct DOUBLE PRECISION,
            exit_reason TEXT,
            gross_return_pct DOUBLE PRECISION,
            estimated_round_trip_fee_pct DOUBLE PRECISION,
            net_pct DOUBLE PRECISION NOT NULL,
            mfe_pct DOUBLE PRECISION,
            mae_pct DOUBLE PRECISION,
            observed_minutes DOUBLE PRECISION,
            payload JSONB NOT NULL DEFAULT '{}'::jsonb,
            PRIMARY KEY(event_id, side, policy_id)
        )
    """)
    c.execute("""
        CREATE INDEX IF NOT EXISTS execution_learning_v1_outcomes_time_idx
        ON execution_learning_v1_outcomes(signal_at, closed_at)
    """)
    c.execute("""
        CREATE INDEX IF NOT EXISTS execution_learning_v1_outcomes_rule_idx
        ON execution_learning_v1_outcomes(event_type, side, policy_id, signal_at)
    """)
    c.execute("""
        CREATE TABLE IF NOT EXISTS execution_discovery_v1_runs(
            run_id TEXT PRIMARY KEY,
            started_at TIMESTAMPTZ NOT NULL,
            finished_at TIMESTAMPTZ,
            source_n INTEGER NOT NULL DEFAULT 0,
            source_min_at TIMESTAMPTZ,
            source_max_at TIMESTAMPTZ,
            split_at TIMESTAMPTZ,
            evaluated INTEGER NOT NULL DEFAULT 0,
            passed INTEGER NOT NULL DEFAULT 0,
            config JSONB NOT NULL DEFAULT '{}'::jsonb,
            errors JSONB NOT NULL DEFAULT '[]'::jsonb
        )
    """)
    c.execute("""
        CREATE TABLE IF NOT EXISTS execution_discovery_v1_candidates(
            candidate_id TEXT PRIMARY KEY,
            family_key TEXT NOT NULL,
            family_rank INTEGER,
            exec_role TEXT,
            specificity TEXT NOT NULL,
            event_type TEXT NOT NULL,
            side TEXT NOT NULL,
            policy_id TEXT NOT NULL,
            rule JSONB NOT NULL,
            metrics JSONB NOT NULL,
            status TEXT NOT NULL,
            first_seen_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            last_seen_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            last_run_id TEXT NOT NULL,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
        )
    """)
    c.execute("""
        CREATE INDEX IF NOT EXISTS execution_discovery_v1_candidates_family_idx
        ON execution_discovery_v1_candidates(family_key, family_rank, status)
    """)
    c.execute("""
        CREATE TABLE IF NOT EXISTS execution_discovery_v1_history(
            run_id TEXT NOT NULL,
            candidate_id TEXT NOT NULL,
            snapshot_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            status TEXT NOT NULL,
            rule JSONB NOT NULL,
            metrics JSONB NOT NULL,
            PRIMARY KEY(run_id, candidate_id)
        )
    """)


def get_all_tickers():
    req = urllib.request.Request(
        BINGX_BASE + "/openApi/swap/v2/quote/ticker",
        headers={"User-Agent": "ExecutionLearningV1/1.0"},
    )
    with urllib.request.urlopen(req, timeout=15) as resp:
        obj = json.loads(resp.read().decode("utf-8"))
    data = obj.get("data", []) if isinstance(obj, dict) else []
    if not isinstance(data, list):
        data = [data]
    out = {}
    for x in data:
        if not isinstance(x, dict):
            continue
        symbol = str(x.get("symbol") or "").upper()
        last = safe_float(x.get("lastPrice", x.get("price", x.get("last"))))
        bid = safe_float(x.get("bidPrice", x.get("bid1", x.get("bestBid"))))
        ask = safe_float(x.get("askPrice", x.get("ask1", x.get("bestAsk"))))
        if not last or last <= 0:
            continue
        if not bid or bid <= 0:
            bid = last
        if not ask or ask <= 0:
            ask = last
        spread = ((ask - bid) / ((ask + bid) / 2.0) * 100.0) if ask > 0 and bid > 0 else 0.0
        out[symbol] = {"last": last, "bid": bid, "ask": ask, "spread_pct": spread}
    return out


def parse_signal_time(payload, fallback):
    raw = (payload or {}).get("decision_time") or (payload or {}).get("time")
    if raw:
        try:
            dt = datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return dt.astimezone(timezone.utc)
        except Exception:
            pass
    return fallback


def initial_policy_state():
    return {
        pid: {
            "tp": cfg["tp"],
            "sl": cfg["sl"],
            "horizon": cfg["horizon"],
            "closed": False,
        }
        for pid, cfg in POLICIES.items()
    }


def scan_fresh_signals(c, tickers):
    # No backfill here: new generic evidence starts prospectively from service deployment.
    rows = c.execute(
        """
        SELECT event_id,created_at,symbol,event_type,payload
        FROM market_research_v8_events
        WHERE finalized=false
          AND event_type<>'NORMAL_CONTROL'
          AND created_at >= now()-(%s * interval '1 second')
          AND created_at >= %s
        ORDER BY created_at
        LIMIT 1000
        """,
        (SIGNAL_MAX_AGE_SECONDS, SERVICE_STARTED_AT),
    ).fetchall()

    open_n = c.execute(
        "SELECT count(*)::int n FROM execution_learning_v1_signals WHERE status='OPEN'"
    ).fetchone()["n"]
    room = max(0, MAX_OPEN_SIGNALS - int(open_n or 0))
    if room <= 0:
        return 0

    captured = 0
    for row in rows:
        if room <= 0:
            break
        payload = row["payload"] or {}
        pattern_key = str(payload.get("pattern_key") or "")
        if len(pattern_key.split("|")) < 7:
            continue
        symbol = str(row["symbol"] or "").upper()
        ticker = tickers.get(symbol)
        if not ticker:
            continue
        signal_at = parse_signal_time(payload, row["created_at"])
        age = (now_utc() - signal_at).total_seconds()
        if age < 0 or age > SIGNAL_MAX_AGE_SECONDS:
            continue

        features = payload.get("features") or {}
        original_entries = payload.get("entries") or {}
        signal_price = safe_float((original_entries.get("market") or {}).get("px"), ticker["last"])
        delay_ms = max(0, int(age * 1000))

        raw_context = {
            "source": "market_research_v8_events",
            "mode": "REALTIME_EXECUTION_SHADOW_NO_ORDERS",
            "event_side": payload.get("side"),
            "data_quality_score": safe_float(features.get("data_quality_score")),
            "liquidity_tier": features.get("liquidity_tier"),
            "low_liquidity_flag": features.get("low_liquidity_flag"),
            "research_hint": payload.get("research_hint"),
        }

        for side in ("LONG", "SHORT"):
            entry = ticker["ask"] if side == "LONG" else ticker["bid"]
            inserted = c.execute(
                """
                INSERT INTO execution_learning_v1_signals(
                    event_id,side,symbol,event_type,pattern_key,signal_at,
                    capture_delay_ms,signal_price,observed_entry_price,
                    entry_bid,entry_ask,entry_spread_pct,policy_state,raw_context
                )
                VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb,%s::jsonb)
                ON CONFLICT(event_id,side) DO NOTHING
                RETURNING event_id
                """,
                (
                    row["event_id"], side, symbol, row["event_type"], pattern_key,
                    signal_at, delay_ms, signal_price, entry,
                    ticker["bid"], ticker["ask"], ticker["spread_pct"],
                    json.dumps(initial_policy_state(), separators=(",", ":")),
                    json.dumps(raw_context, separators=(",", ":")),
                ),
            ).fetchone()
            if inserted:
                captured += 1
                room -= 1

    with STATUS_LOCK:
        STATUS["captured_signals"] += captured
        STATUS["last_signal_scan_at"] = iso()
    return captured


def gross_return_pct(side, entry, exit_price):
    if not entry or not exit_price:
        return None
    entry = float(entry)
    exit_price = float(exit_price)
    if side == "LONG":
        return (exit_price / entry - 1.0) * 100.0
    return (entry - exit_price) / entry * 100.0


def insert_outcome(c, sig, policy_id, state, exit_price, exit_spread, reason, gross, net, elapsed_min):
    c.execute(
        """
        INSERT INTO execution_learning_v1_outcomes(
            event_id,side,policy_id,source,symbol,event_type,pattern_key,
            signal_at,captured_at,capture_delay_ms,entry_price,exit_price,
            entry_spread_pct,exit_spread_pct,exit_reason,gross_return_pct,
            estimated_round_trip_fee_pct,net_pct,mfe_pct,mae_pct,observed_minutes,payload
        )
        VALUES(%s,%s,%s,'GENERIC_LIVE_SHADOW',%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb)
        ON CONFLICT(event_id,side,policy_id) DO NOTHING
        """,
        (
            sig["event_id"], sig["side"], policy_id, sig["symbol"], sig["event_type"],
            sig["pattern_key"], sig["signal_at"], sig["captured_at"], sig["capture_delay_ms"],
            sig["observed_entry_price"], exit_price, sig["entry_spread_pct"], exit_spread,
            reason, gross, FEE_PER_SIDE_PCT * 2.0, net,
            state.get("mfe_pct", sig["mfe_pct"]), state.get("mae_pct", sig["mae_pct"]), elapsed_min,
            json.dumps({"no_orders": True, "policy": POLICIES.get(policy_id)}, separators=(",", ":")),
        ),
    )


def update_open_signals(c, tickers):
    rows = c.execute(
        """
        SELECT * FROM execution_learning_v1_signals
        WHERE status='OPEN'
        ORDER BY signal_at
        LIMIT %s
        """,
        (MAX_OPEN_SIGNALS,),
    ).fetchall()

    closed_signals = 0
    now = now_utc()
    for sig in rows:
        ticker = tickers.get(str(sig["symbol"]).upper())
        if not ticker:
            continue
        side = sig["side"]
        exit_px = ticker["bid"] if side == "LONG" else ticker["ask"]
        gross = gross_return_pct(side, sig["observed_entry_price"], exit_px)
        if gross is None:
            continue
        net = gross - FEE_PER_SIDE_PCT * 2.0
        mfe = max(float(sig["mfe_pct"] or 0), net)
        mae = min(float(sig["mae_pct"] or 0), net)
        elapsed = max(0.0, (now - sig["signal_at"]).total_seconds() / 60.0)
        policy_state = sig["policy_state"] or {}
        changed = False

        for pid, st in policy_state.items():
            if st.get("closed"):
                continue
            tp = safe_float(st.get("tp"))
            sl = safe_float(st.get("sl"))
            horizon = float(st.get("horizon") or 240)
            reason = None
            if tp is not None and gross >= tp:
                reason = "TP"
            elif sl is not None and gross <= -sl:
                reason = "SL"
            elif elapsed >= horizon:
                reason = f"TIMEOUT_{int(horizon)}"
            if reason:
                st.update({
                    "closed": True,
                    "reason": reason,
                    "exit_price": exit_px,
                    "gross_return_pct": gross,
                    "net_pct": net,
                    "observed_minutes": elapsed,
                    "mfe_pct": mfe,
                    "mae_pct": mae,
                })
                insert_outcome(c, sig, pid, st, exit_px, ticker["spread_pct"], reason, gross, net, elapsed)
                changed = True

        all_closed = bool(policy_state) and all(bool(st.get("closed")) for st in policy_state.values())
        c.execute(
            """
            UPDATE execution_learning_v1_signals
            SET last_price=%s,mfe_pct=%s,mae_pct=%s,policy_state=%s::jsonb,
                status=%s,closed_at=CASE WHEN %s THEN now() ELSE closed_at END,updated_at=now()
            WHERE event_id=%s AND side=%s
            """,
            (
                exit_px, mfe, mae, json.dumps(policy_state, separators=(",", ":")),
                "CLOSED" if all_closed else "OPEN", all_closed,
                sig["event_id"], side,
            ),
        )
        if all_closed:
            closed_signals += 1

    with STATUS_LOCK:
        STATUS["last_price_poll_at"] = iso()
    return closed_signals


def seed_existing_c9(c):
    # Seed current evidence without changing C9 tables. Separate policy IDs preserve provenance.
    total = 0
    if c.execute("SELECT to_regclass('public.c9_live_validation_trades') t").fetchone()["t"]:
        rows = c.execute(
            """
            SELECT t.event_id,t.symbol,t.pattern_key,t.signal_at,t.captured_at,t.capture_delay_ms,
                   t.observed_entry_price,t.observed_exit_price,t.entry_spread_pct,
                   t.gross_return_pct,t.estimated_round_trip_fee_pct,t.shadow_net_pct,
                   t.mfe_pct,t.mae_pct,t.closed_at
            FROM c9_live_validation_trades t
            WHERE t.shadow_net_pct IS NOT NULL
            """
        ).fetchall()
        for r in rows:
            c.execute(
                """
                INSERT INTO execution_learning_v1_outcomes(
                    event_id,side,policy_id,source,symbol,event_type,pattern_key,signal_at,captured_at,
                    capture_delay_ms,entry_price,exit_price,entry_spread_pct,exit_reason,
                    gross_return_pct,estimated_round_trip_fee_pct,net_pct,mfe_pct,mae_pct,
                    observed_minutes,closed_at,payload)
                VALUES(%s,'SHORT','C9_BASELINE_H240','C9_BASELINE_SEED',%s,split_part(%s,'|',1),%s,%s,%s,%s,
                       %s,%s,%s,'TIMEOUT_240',%s,%s,%s,%s,%s,240,%s,'{"no_orders":true,"seed":true}'::jsonb)
                ON CONFLICT(event_id,side,policy_id) DO NOTHING
                """,
                (
                    r["event_id"], r["symbol"], r["pattern_key"], r["pattern_key"], r["signal_at"],
                    r["captured_at"], r["capture_delay_ms"], r["observed_entry_price"],
                    r["observed_exit_price"], r["entry_spread_pct"], r["gross_return_pct"],
                    r["estimated_round_trip_fee_pct"], r["shadow_net_pct"], r["mfe_pct"], r["mae_pct"], r["closed_at"],
                ),
            )
            total += 1

    if c.execute("SELECT to_regclass('public.c9_risk_v2_trades') t").fetchone()["t"]:
        rows = c.execute(
            """
            SELECT r.event_id,r.symbol,v.pattern_key,r.signal_at,r.risk_captured_at,
                   r.clone_delay_ms,r.observed_entry_price,r.observed_exit_price,
                   (r.raw_context->>'entry_spread_pct')::double precision entry_spread_pct,
                   r.exit_reason,r.gross_return_pct,r.estimated_round_trip_fee_pct,r.risk_net_pct,
                   r.mfe_pct,r.mae_pct,r.closed_at
            FROM c9_risk_v2_trades r
            JOIN c9_live_validation_trades v ON v.id=r.source_trade_id
            WHERE r.risk_net_pct IS NOT NULL
            """
        ).fetchall()
        for r in rows:
            c.execute(
                """
                INSERT INTO execution_learning_v1_outcomes(
                    event_id,side,policy_id,source,symbol,event_type,pattern_key,signal_at,captured_at,
                    capture_delay_ms,entry_price,exit_price,entry_spread_pct,exit_reason,
                    gross_return_pct,estimated_round_trip_fee_pct,net_pct,mfe_pct,mae_pct,
                    observed_minutes,closed_at,payload)
                VALUES(%s,'SHORT','C9_RISK_V2_TP5_SL3_240','C9_RISK_V2_SEED',%s,split_part(%s,'|',1),%s,%s,%s,%s,
                       %s,%s,%s,%s,%s,%s,%s,%s,%s,
                       extract(epoch from (%s-%s))/60.0,%s,'{"no_orders":true,"seed":true}'::jsonb)
                ON CONFLICT(event_id,side,policy_id) DO NOTHING
                """,
                (
                    r["event_id"], r["symbol"], r["pattern_key"], r["pattern_key"], r["signal_at"],
                    r["risk_captured_at"], r["clone_delay_ms"], r["observed_entry_price"],
                    r["observed_exit_price"], r["entry_spread_pct"], r["exit_reason"], r["gross_return_pct"],
                    r["estimated_round_trip_fee_pct"], r["risk_net_pct"], r["mfe_pct"], r["mae_pct"],
                    r["closed_at"], r["signal_at"], r["closed_at"],
                ),
            )
            total += 1
    with STATUS_LOCK:
        STATUS["seeded_c9_rows"] = total
    return total


def pf(gp, gl):
    gp = float(gp or 0)
    gl = float(gl or 0)
    if gl <= 0:
        return 99.0 if gp > 0 else 0.0
    return gp / gl


def candidate_from_row(row, specificity, dims):
    rule = {"event_type": row["event_type"], "side": row["side"]}
    for d in dims:
        rule[d] = row[d]
    policy_id = row["policy_id"]
    sig = json.dumps({"specificity": specificity, "rule": rule, "policy_id": policy_id}, sort_keys=True, separators=(",", ":"))
    cid = "EXEC-" + hashlib.sha1(sig.encode()).hexdigest()[:12].upper()

    tn = int(row["train_n"] or 0)
    on = int(row["oos_n"] or 0)
    tw = int(row["train_wins"] or 0)
    ow = int(row["oos_wins"] or 0)
    tavg = float(row["train_avg"] or 0)
    oavg = float(row["oos_avg"] or 0)
    trob = float(row["train_robust"] or 0)
    orob = float(row["oos_robust"] or 0)
    tpf = pf(row["train_gp"], row["train_gl"])
    opf = pf(row["oos_gp"], row["oos_gl"])
    all_n = tn + on
    all_w = tw + ow
    all_gp = float(row["train_gp"] or 0) + float(row["oos_gp"] or 0)
    all_gl = float(row["train_gl"] or 0) + float(row["oos_gl"] or 0)
    all_pf = pf(all_gp, all_gl)
    first_at = row["first_at"]
    last_at = row["last_at"]
    span_h = ((last_at - first_at).total_seconds() / 3600.0) if first_at and last_at else 0.0
    robust_all = ((trob * tn + orob * on) / all_n) if all_n else 0.0

    reasons = []
    if tn < MIN_TRAIN:
        reasons.append("TRAIN_N")
    if on < MIN_OOS:
        reasons.append("OOS_N")
    if tavg < MIN_TRAIN_AVG:
        reasons.append("TRAIN_AVG")
    if oavg < MIN_OOS_AVG:
        reasons.append("OOS_AVG")
    if tpf < MIN_TRAIN_PF:
        reasons.append("TRAIN_PF")
    if opf < MIN_OOS_PF:
        reasons.append("OOS_PF")
    passed = not reasons

    if passed and all_n >= LIVE_N and span_h >= LIVE_MIN_SPAN_H and all_pf >= LIVE_MIN_PF and robust_all >= LIVE_MIN_ROBUST:
        status = "EXEC_LIVE_CANDIDATE"
    elif passed:
        status = "EXEC_PASS"
    elif all_n >= 30:
        status = "EXEC_COLLECTING"
    else:
        status = "EXEC_WATCH"

    score = orob * math.log1p(max(on, 0)) * 0.60 + min(opf, 3.0) * 0.25 + trob * 0.15
    metrics = {
        "train": {"n": tn, "wins": tw, "win_pct": 100.0 * tw / tn if tn else 0.0, "avg_net_pct": tavg, "robust_avg_net_pct": trob, "pf": tpf},
        "oos": {"n": on, "wins": ow, "win_pct": 100.0 * ow / on if on else 0.0, "avg_net_pct": oavg, "robust_avg_net_pct": orob, "pf": opf},
        "combined": {"n": all_n, "wins": all_w, "win_pct": 100.0 * all_w / all_n if all_n else 0.0, "pf": all_pf, "robust_avg_net_pct": robust_all},
        "observed_hours": span_h,
        "gate_pass": passed,
        "gate_reasons": reasons,
        "score": score,
    }
    return {
        "candidate_id": cid,
        "family_key": f"{row['side']}|{row['event_type']}",
        "specificity": specificity,
        "event_type": row["event_type"],
        "side": row["side"],
        "policy_id": policy_id,
        "rule": rule,
        "metrics": metrics,
        "status": status,
        "score": score,
    }


def run_discovery(c):
    run_id = "EXECDISC-" + hashlib.sha1(f"{time.time_ns()}".encode()).hexdigest()[:12].upper()
    started = now_utc()
    errors = []
    src = c.execute(
        """
        SELECT count(*)::int n,min(signal_at) lo,max(signal_at) hi
        FROM execution_learning_v1_outcomes
        WHERE net_pct IS NOT NULL
        """
    ).fetchone()
    n = int(src["n"] or 0)
    lo = src["lo"]
    hi = src["hi"]
    cfg = {
        "mode": "EXECUTION_AWARE_NO_ORDERS",
        "train_frac": TRAIN_FRAC,
        "min_train": MIN_TRAIN,
        "min_oos": MIN_OOS,
        "min_train_avg": MIN_TRAIN_AVG,
        "min_oos_avg": MIN_OOS_AVG,
        "min_train_pf": MIN_TRAIN_PF,
        "min_oos_pf": MIN_OOS_PF,
        "live_n": LIVE_N,
        "live_min_span_h": LIVE_MIN_SPAN_H,
        "policies": list(POLICIES),
        "groups": [g for g, _ in GROUPS],
    }
    if not lo or not hi or n < 20:
        c.execute(
            """
            INSERT INTO execution_discovery_v1_runs(run_id,started_at,finished_at,source_n,source_min_at,source_max_at,config)
            VALUES(%s,%s,now(),%s,%s,%s,%s::jsonb)
            """,
            (run_id, started, n, lo, hi, json.dumps(cfg, separators=(",", ":"))),
        )
        result = {"run_id": run_id, "source_n": n, "state": "INSUFFICIENT_DATA"}
        with STATUS_LOCK:
            STATUS["last_discovery_at"] = iso()
            STATUS["last_discovery"] = result
        return result

    split = lo + (hi - lo) * TRAIN_FRAC
    c.execute(
        """
        INSERT INTO execution_discovery_v1_runs(run_id,started_at,source_n,source_min_at,source_max_at,split_at,config)
        VALUES(%s,%s,%s,%s,%s,%s,%s::jsonb)
        """,
        (run_id, started, n, lo, hi, split, json.dumps(cfg, separators=(",", ":"))),
    )

    candidates = []
    evaluated = 0
    for specificity, dims in GROUPS:
        try:
            dim_select = ",".join([f"split_part(pattern_key,'|',{DIMENSIONS[d]}) AS {d}" for d in dims])
            dim_names = ",".join(dims)
            prefix = (dim_select + ",") if dim_select else ""
            group_dims = ("," + dim_names) if dim_names else ""
            sql = f"""
                WITH x AS(
                    SELECT event_type,side,policy_id,signal_at,net_pct,{prefix}
                           CASE WHEN signal_at<=%s THEN 'train' ELSE 'oos' END bucket
                    FROM execution_learning_v1_outcomes
                    WHERE net_pct IS NOT NULL
                )
                SELECT event_type,side,policy_id{group_dims},
                       count(*) FILTER(WHERE bucket='train')::int train_n,
                       count(*) FILTER(WHERE bucket='train' AND net_pct>0)::int train_wins,
                       avg(net_pct) FILTER(WHERE bucket='train') train_avg,
                       avg(greatest(-%s,least(%s,net_pct))) FILTER(WHERE bucket='train') train_robust,
                       sum(net_pct) FILTER(WHERE bucket='train' AND net_pct>0) train_gp,
                       abs(sum(net_pct) FILTER(WHERE bucket='train' AND net_pct<0)) train_gl,
                       count(*) FILTER(WHERE bucket='oos')::int oos_n,
                       count(*) FILTER(WHERE bucket='oos' AND net_pct>0)::int oos_wins,
                       avg(net_pct) FILTER(WHERE bucket='oos') oos_avg,
                       avg(greatest(-%s,least(%s,net_pct))) FILTER(WHERE bucket='oos') oos_robust,
                       sum(net_pct) FILTER(WHERE bucket='oos' AND net_pct>0) oos_gp,
                       abs(sum(net_pct) FILTER(WHERE bucket='oos' AND net_pct<0)) oos_gl,
                       min(signal_at) first_at,max(signal_at) last_at
                FROM x
                GROUP BY event_type,side,policy_id{group_dims}
            """
            rows = c.execute(sql, (split, CLIP, CLIP, CLIP, CLIP)).fetchall()
            evaluated += len(rows)
            for row in rows:
                cand = candidate_from_row(row, specificity, dims)
                # Avoid exploding storage with ultra-thin rows.
                if cand["metrics"]["combined"]["n"] >= 8:
                    candidates.append(cand)
        except Exception as exc:
            errors.append({"group": specificity, "error": f"{type(exc).__name__}:{str(exc)[:300]}"})

    # Upsert all retained candidates.
    for x in candidates:
        c.execute(
            """
            INSERT INTO execution_discovery_v1_candidates(
                candidate_id,family_key,specificity,event_type,side,policy_id,rule,metrics,status,last_run_id
            )
            VALUES(%s,%s,%s,%s,%s,%s,%s::jsonb,%s::jsonb,%s,%s)
            ON CONFLICT(candidate_id) DO UPDATE SET
                family_key=excluded.family_key,specificity=excluded.specificity,event_type=excluded.event_type,
                side=excluded.side,policy_id=excluded.policy_id,rule=excluded.rule,metrics=excluded.metrics,
                status=excluded.status,last_seen_at=now(),last_run_id=excluded.last_run_id,updated_at=now()
            """,
            (
                x["candidate_id"], x["family_key"], x["specificity"], x["event_type"], x["side"],
                x["policy_id"], json.dumps(x["rule"], separators=(",", ":")),
                json.dumps(x["metrics"], separators=(",", ":")), x["status"], run_id,
            ),
        )
        c.execute(
            """
            INSERT INTO execution_discovery_v1_history(run_id,candidate_id,status,rule,metrics)
            VALUES(%s,%s,%s,%s::jsonb,%s::jsonb)
            ON CONFLICT(run_id,candidate_id) DO NOTHING
            """,
            (run_id, x["candidate_id"], x["status"], json.dumps(x["rule"], separators=(",", ":")), json.dumps(x["metrics"], separators=(",", ":"))),
        )

    # Rank families only inside the execution namespace. Never switch core_discovery ACTIVE.
    families = sorted({x["family_key"] for x in candidates})
    for family in families:
        fam = sorted([x for x in candidates if x["family_key"] == family], key=lambda z: z["score"], reverse=True)
        c.execute("UPDATE execution_discovery_v1_candidates SET family_rank=NULL,exec_role=NULL WHERE family_key=%s", (family,))
        for idx, x in enumerate(fam[: 1 + FAMILY_STANDBY], 1):
            role = "PRIMARY" if idx == 1 and x["status"] in ("EXEC_PASS", "EXEC_LIVE_CANDIDATE") else (
                "STANDBY" if x["status"] in ("EXEC_PASS", "EXEC_LIVE_CANDIDATE") else "RECHECK"
            )
            c.execute(
                "UPDATE execution_discovery_v1_candidates SET family_rank=%s,exec_role=%s WHERE candidate_id=%s",
                (idx, role, x["candidate_id"]),
            )

    passed = sum(1 for x in candidates if x["status"] in ("EXEC_PASS", "EXEC_LIVE_CANDIDATE"))
    c.execute(
        """
        UPDATE execution_discovery_v1_runs
        SET finished_at=now(),evaluated=%s,passed=%s,errors=%s::jsonb
        WHERE run_id=%s
        """,
        (evaluated, passed, json.dumps(errors, separators=(",", ":")), run_id),
    )
    result = {
        "run_id": run_id,
        "source_n": n,
        "split_at": split.isoformat(),
        "evaluated": evaluated,
        "retained": len(candidates),
        "passed": passed,
        "live_candidates": sum(1 for x in candidates if x["status"] == "EXEC_LIVE_CANDIDATE"),
        "errors": errors[:10],
    }
    with STATUS_LOCK:
        STATUS["last_discovery_at"] = iso()
        STATUS["last_discovery"] = result
    print("EXEC_DISCOVERY_DONE " + json.dumps(result, separators=(",", ":")), flush=True)
    return result


def refresh_counts(c):
    row = c.execute(
        """
        SELECT count(*) FILTER(WHERE status='OPEN')::int open_n,
               count(*) FILTER(WHERE status='CLOSED')::int closed_n
        FROM execution_learning_v1_signals
        """
    ).fetchone()
    outcomes = c.execute("SELECT count(*)::int n FROM execution_learning_v1_outcomes").fetchone()["n"]
    with STATUS_LOCK:
        STATUS["open_signals"] = int(row["open_n"] or 0)
        STATUS["closed_outcomes"] = int(outcomes or 0)


def status_payload(c):
    refresh_counts(c)
    top = c.execute(
        """
        SELECT candidate_id,family_key,family_rank,exec_role,status,policy_id,rule,
               metrics->'combined' combined,metrics->'oos' oos,metrics->>'observed_hours' observed_hours
        FROM execution_discovery_v1_candidates
        ORDER BY CASE status WHEN 'EXEC_LIVE_CANDIDATE' THEN 0 WHEN 'EXEC_PASS' THEN 1 ELSE 2 END,
                 family_rank NULLS LAST,
                 (metrics->>'score')::double precision DESC NULLS LAST
        LIMIT 20
        """
    ).fetchall()
    with STATUS_LOCK:
        payload = dict(STATUS)
    payload["top_candidates"] = top
    payload["no_orders"] = True
    payload["private_api_present"] = False
    payload["writes_only"] = [
        "execution_learning_v1_signals",
        "execution_learning_v1_outcomes",
        "execution_discovery_v1_runs",
        "execution_discovery_v1_candidates",
        "execution_discovery_v1_history",
    ]
    return payload


class Handler(BaseHTTPRequestHandler):
    def _json(self, code, obj):
        body = json.dumps(obj, ensure_ascii=False, default=str, indent=2).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path.split("?")[0] not in ("/", "/health", "/status"):
            self._json(404, {"error": "not_found"})
            return
        try:
            with conn() as c:
                self._json(200, status_payload(c))
        except Exception as exc:
            self._json(500, {"ok": False, "error": str(exc), "no_orders": True})

    def log_message(self, fmt, *args):
        return


def serve_http():
    ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()


def main():
    print(json.dumps({
        "service": "execution-learning-v1",
        "mode": "REALTIME_EXECUTION_SHADOW_NO_ORDERS",
        "policies": POLICIES,
        "no_orders": True,
        "private_api_present": False,
    }, separators=(",", ":")), flush=True)

    with conn() as c:
        init_db(c)
        seed_existing_c9(c)
        refresh_counts(c)
        # Seeded C9 evidence can be ranked immediately; generic evidence accumulates prospectively.
        run_discovery(c)

    threading.Thread(target=serve_http, daemon=True).start()

    last_price_poll = 0.0
    last_discovery = time.monotonic()
    while True:
        try:
            tickers = get_all_tickers()
            with conn() as c:
                scan_fresh_signals(c, tickers)
                now_mon = time.monotonic()
                if now_mon - last_price_poll >= PRICE_POLL_SECONDS:
                    update_open_signals(c, tickers)
                    refresh_counts(c)
                    last_price_poll = now_mon
                if now_mon - last_discovery >= DISCOVERY_EVERY_SECONDS:
                    run_discovery(c)
                    last_discovery = now_mon
        except Exception as exc:
            record_error("main_loop", exc)
        time.sleep(POLL_SECONDS)


if __name__ == "__main__":
    main()
