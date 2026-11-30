from __future__ import annotations

import json
import math
import os
import threading
import time
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import psycopg
from psycopg.rows import dict_row

# ============================================================
# C9 LIVE VALIDATION — SHADOW ONLY / NO ORDER ENDPOINTS
# ============================================================
# Purpose:
# - Watch fresh market_research_v8_events for CORE-9C9FB2578612 signals
# - Keep all live-validation data in separate c9_live_validation_* tables
# - Observe real-time public BingX prices
# - Close/score each validation trade at the same 240m horizon as C9
# - Link the eventual formal Paper/outcome result for Paper-vs-Live comparison
#
# Safety:
# - This file contains NO BingX private API signing code.
# - This file contains NO trade/order endpoint.
# - It cannot place a real order.
# ============================================================

DATABASE_URL = os.getenv("DATABASE_URL", "").strip()
PORT = int(os.getenv("PORT", "10000"))
POLL_SECONDS = float(os.getenv("C9_POLL_SECONDS", "5"))
PRICE_POLL_SECONDS = float(os.getenv("C9_PRICE_POLL_SECONDS", "15"))
SIGNAL_MAX_AGE_SECONDS = int(os.getenv("C9_SIGNAL_MAX_AGE_SECONDS", "45"))
ESTIMATED_FEE_PER_SIDE_PCT = float(os.getenv("C9_FEE_PER_SIDE_PCT", "0.05"))

CANDIDATE_ID = "CORE-9C9FB2578612"
EXPECTED_EVENT_TYPE = "UP_IMPULSE"
EXPECTED_SIDE = "SHORT"
EXPECTED_ENTRY = "opposite"
EXPECTED_TREND = "UP"
EXPECTED_ATR = "ATRH"
EXPECTED_HORIZON_MIN = 240

BINGX_BASE = "https://open-api.bingx.com"
SERVICE_STARTED_AT = datetime.now(timezone.utc)

STATUS = {
    "service": "c9-live-validator",
    "mode": "SHADOW_LIVE_NO_ORDERS",
    "candidate_id": CANDIDATE_ID,
    "started_at": SERVICE_STARTED_AT.isoformat(),
    "candidate_gate": None,
    "last_signal_scan_at": None,
    "last_price_poll_at": None,
    "last_outcome_link_at": None,
    "captured_signals": 0,
    "open_trades": 0,
    "closed_trades": 0,
    "linked_paper_outcomes": 0,
    "errors": [],
}

status_lock = threading.RLock()


def now_utc():
    return datetime.now(timezone.utc)


def iso(dt):
    if dt is None:
        return None
    return dt.astimezone(timezone.utc).isoformat()


def safe_float(v, default=None):
    try:
        x = float(v)
        return x if math.isfinite(x) else default
    except Exception:
        return default


def record_error(where, exc):
    row = {
        "at": iso(now_utc()),
        "where": where,
        "error": f"{type(exc).__name__}: {str(exc)[:500]}",
    }
    with status_lock:
        STATUS["errors"] = (STATUS.get("errors", []) + [row])[-20:]
    print("C9_VALIDATION_ERROR " + json.dumps(row, separators=(",", ":")), flush=True)


def conn():
    if not DATABASE_URL:
        raise RuntimeError("DATABASE_URL missing")
    return psycopg.connect(
        DATABASE_URL,
        autocommit=True,
        connect_timeout=10,
        row_factory=dict_row,
    )


def init_db(c):
    # Separate namespace only. Does not alter any market_research_* or core_discovery_* rows.
    c.execute("""
        CREATE TABLE IF NOT EXISTS c9_live_validation_trades(
            id BIGSERIAL PRIMARY KEY,
            event_id TEXT NOT NULL UNIQUE,
            candidate_id TEXT NOT NULL,
            symbol TEXT NOT NULL,
            side TEXT NOT NULL,
            pattern_key TEXT NOT NULL,
            signal_at TIMESTAMPTZ NOT NULL,
            captured_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            capture_delay_ms INTEGER,
            signal_price DOUBLE PRECISION,
            observed_entry_price DOUBLE PRECISION,
            entry_bid DOUBLE PRECISION,
            entry_ask DOUBLE PRECISION,
            entry_spread_pct DOUBLE PRECISION,
            horizon_min INTEGER NOT NULL,
            exit_due_at TIMESTAMPTZ NOT NULL,
            status TEXT NOT NULL DEFAULT 'OPEN',
            last_price DOUBLE PRECISION,
            mfe_pct DOUBLE PRECISION NOT NULL DEFAULT 0,
            mae_pct DOUBLE PRECISION NOT NULL DEFAULT 0,
            observed_exit_price DOUBLE PRECISION,
            gross_return_pct DOUBLE PRECISION,
            estimated_round_trip_fee_pct DOUBLE PRECISION,
            shadow_net_pct DOUBLE PRECISION,
            paper_net_pct DOUBLE PRECISION,
            paper_finalized_at TIMESTAMPTZ,
            comparison_delta_pct DOUBLE PRECISION,
            closed_at TIMESTAMPTZ,
            raw_signal JSONB NOT NULL DEFAULT '{}'::jsonb,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
        )
    """)
    c.execute("""
        CREATE INDEX IF NOT EXISTS c9_live_validation_trades_status_due_idx
        ON c9_live_validation_trades(status, exit_due_at)
    """)
    c.execute("""
        CREATE INDEX IF NOT EXISTS c9_live_validation_trades_signal_at_idx
        ON c9_live_validation_trades(signal_at DESC)
    """)
    c.execute("""
        CREATE TABLE IF NOT EXISTS c9_live_validation_events(
            id BIGSERIAL PRIMARY KEY,
            trade_id BIGINT REFERENCES c9_live_validation_trades(id) ON DELETE CASCADE,
            event_id TEXT NOT NULL,
            event_type TEXT NOT NULL,
            details JSONB NOT NULL DEFAULT '{}'::jsonb,
            observed_at TIMESTAMPTZ NOT NULL DEFAULT now()
        )
    """)
    c.execute("""
        CREATE INDEX IF NOT EXISTS c9_live_validation_events_event_idx
        ON c9_live_validation_events(event_id, observed_at)
    """)


def add_audit(c, trade_id, event_id, event_type, details=None):
    c.execute(
        """
        INSERT INTO c9_live_validation_events(trade_id,event_id,event_type,details)
        VALUES(%s,%s,%s,%s::jsonb)
        """,
        (trade_id, event_id, event_type, json.dumps(details or {}, separators=(",", ":"))),
    )


def candidate_gate(c):
    row = c.execute(
        """
        SELECT candidate_id,status,family_role,retired_at,holdout_status,
               entry,horizon_min,rule,paper_metrics
        FROM core_discovery_candidates
        WHERE candidate_id=%s
        """,
        (CANDIDATE_ID,),
    ).fetchone()
    ok = bool(
        row
        and row["status"] == "LIVE_CANDIDATE"
        and row["family_role"] == "ACTIVE"
        and row["retired_at"] is None
        and row["entry"] == EXPECTED_ENTRY
        and int(row["horizon_min"]) == EXPECTED_HORIZON_MIN
        and (row["rule"] or {}).get("event_type") == EXPECTED_EVENT_TYPE
        and (row["rule"] or {}).get("side") == EXPECTED_SIDE
        and (row["rule"] or {}).get("trend") == EXPECTED_TREND
        and (row["rule"] or {}).get("atr") == EXPECTED_ATR
    )
    payload = {
        "ok": ok,
        "checked_at": iso(now_utc()),
        "status": row["status"] if row else None,
        "family_role": row["family_role"] if row else None,
        "holdout_status": row["holdout_status"] if row else None,
        "rule": row["rule"] if row else None,
        "entry": row["entry"] if row else None,
        "horizon_min": row["horizon_min"] if row else None,
        "paper_metrics": row["paper_metrics"] if row else None,
    }
    with status_lock:
        STATUS["candidate_gate"] = payload
    return ok


def get_all_tickers():
    url = BINGX_BASE + "/openApi/swap/v2/quote/ticker"
    req = urllib.request.Request(url, headers={"User-Agent": "C9LiveValidator/1.0"})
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
        px = safe_float(x.get("lastPrice", x.get("price", x.get("last"))))
        if symbol and px and px > 0:
            out[symbol] = px
    return out


def short_return_pct(entry, exit_price):
    if not entry or not exit_price:
        return None
    return (float(entry) - float(exit_price)) / float(entry) * 100.0


def short_mark_return_pct(entry, mark):
    return short_return_pct(entry, mark)


def scan_fresh_signals(c):
    if not candidate_gate(c):
        return 0

    # Do not backfill before this service started.
    # Only accept very fresh events so observed entry approximates deploy-time execution latency.
    cutoff = max(
        SERVICE_STARTED_AT,
        now_utc().replace(microsecond=0)
    )
    # Use max age independently so a brief restart does not capture stale events.
    rows = c.execute(
        """
        SELECT event_id,created_at,symbol,event_type,payload
        FROM market_research_v8_events
        WHERE event_type=%s
          AND created_at >= now()-(%s * interval '1 second')
          AND created_at >= %s
          AND split_part(payload->>'pattern_key','|',2)=%s
          AND split_part(payload->>'pattern_key','|',6)=%s
        ORDER BY created_at
        """,
        (
            EXPECTED_EVENT_TYPE,
            SIGNAL_MAX_AGE_SECONDS,
            SERVICE_STARTED_AT,
            EXPECTED_TREND,
            EXPECTED_ATR,
        ),
    ).fetchall()

    captured = 0
    for row in rows:
        payload = row["payload"] or {}
        pattern_key = str(payload.get("pattern_key") or "")
        entries = payload.get("entries") or {}
        opposite = entries.get(EXPECTED_ENTRY) or {}
        if str(opposite.get("side") or "").upper() != EXPECTED_SIDE:
            continue

        signal_at_raw = payload.get("decision_time") or payload.get("time")
        try:
            signal_at = datetime.fromisoformat(str(signal_at_raw).replace("Z", "+00:00"))
            if signal_at.tzinfo is None:
                signal_at = signal_at.replace(tzinfo=timezone.utc)
            signal_at = signal_at.astimezone(timezone.utc)
        except Exception:
            signal_at = row["created_at"]

        age = (now_utc() - signal_at).total_seconds()
        if age < 0 or age > SIGNAL_MAX_AGE_SECONDS:
            continue

        signal_price = safe_float(opposite.get("px"))
        features = payload.get("features") or {}
        book = features.get("book") or {}
        bid = safe_float(book.get("best_bid"))
        ask = safe_float(book.get("best_ask"))
        spread_pct = safe_float(book.get("spread_pct"))

        # For a SHORT market-style observation, bid is the closest public snapshot entry.
        observed_entry = bid or signal_price
        if not observed_entry or observed_entry <= 0:
            continue

        capture_delay_ms = max(0, int((now_utc() - signal_at).total_seconds() * 1000))
        due = signal_at + timedelta(minutes=EXPECTED_HORIZON_MIN)

        raw_signal = {
            "pattern_key": pattern_key,
            "decision_time": signal_at_raw,
            "event_type": row["event_type"],
            "symbol": row["symbol"],
            "entry": EXPECTED_ENTRY,
            "side": EXPECTED_SIDE,
            "signal_price": signal_price,
            "book": {
                "best_bid": bid,
                "best_ask": ask,
                "spread_pct": spread_pct,
                "slip_sell_100": safe_float(book.get("slip_sell_100")),
            },
            "data_quality_score": safe_float(features.get("data_quality_score")),
            "liquidity_tier": features.get("liquidity_tier"),
            "low_liquidity_flag": features.get("low_liquidity_flag"),
        }

        inserted = c.execute(
            """
            INSERT INTO c9_live_validation_trades(
                event_id,candidate_id,symbol,side,pattern_key,signal_at,
                capture_delay_ms,signal_price,observed_entry_price,
                entry_bid,entry_ask,entry_spread_pct,horizon_min,exit_due_at,
                raw_signal
            )
            VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb)
            ON CONFLICT(event_id) DO NOTHING
            RETURNING id
            """,
            (
                row["event_id"], CANDIDATE_ID, row["symbol"], EXPECTED_SIDE,
                pattern_key, signal_at, capture_delay_ms, signal_price,
                observed_entry, bid, ask, spread_pct,
                EXPECTED_HORIZON_MIN, due,
                json.dumps(raw_signal, separators=(",", ":")),
            ),
        ).fetchone()

        if inserted:
            trade_id = inserted["id"]
            add_audit(
                c, trade_id, row["event_id"], "SHADOW_OPEN",
                {
                    "mode": "NO_ORDERS",
                    "observed_entry_price": observed_entry,
                    "signal_price": signal_price,
                    "capture_delay_ms": capture_delay_ms,
                },
            )
            captured += 1
            print(
                "C9_SHADOW_OPEN " +
                json.dumps({
                    "event_id": row["event_id"],
                    "symbol": row["symbol"],
                    "side": EXPECTED_SIDE,
                    "entry": observed_entry,
                    "signal_at": iso(signal_at),
                    "delay_ms": capture_delay_ms,
                }, separators=(",", ":")),
                flush=True,
            )

    with status_lock:
        STATUS["last_signal_scan_at"] = iso(now_utc())
        STATUS["captured_signals"] += captured
    return captured


def update_open_trades(c, prices):
    rows = c.execute(
        """
        SELECT id,event_id,symbol,observed_entry_price,exit_due_at,mfe_pct,mae_pct
        FROM c9_live_validation_trades
        WHERE status='OPEN'
        ORDER BY signal_at
        """
    ).fetchall()

    closed = 0
    for t in rows:
        px = prices.get(str(t["symbol"]).upper())
        if not px:
            continue
        entry = float(t["observed_entry_price"])
        mark_ret = short_mark_return_pct(entry, px)
        mfe = max(float(t["mfe_pct"] or 0), mark_ret)
        mae = min(float(t["mae_pct"] or 0), mark_ret)

        if now_utc() >= t["exit_due_at"]:
            gross = short_return_pct(entry, px)
            fees = ESTIMATED_FEE_PER_SIDE_PCT * 2.0
            net = gross - fees
            c.execute(
                """
                UPDATE c9_live_validation_trades
                SET status='CLOSED_240M',
                    last_price=%s,mfe_pct=%s,mae_pct=%s,
                    observed_exit_price=%s,gross_return_pct=%s,
                    estimated_round_trip_fee_pct=%s,shadow_net_pct=%s,
                    closed_at=now(),updated_at=now()
                WHERE id=%s AND status='OPEN'
                """,
                (px, mfe, mae, px, gross, fees, net, t["id"]),
            )
            add_audit(
                c, t["id"], t["event_id"], "SHADOW_CLOSE_240M",
                {
                    "observed_exit_price": px,
                    "gross_return_pct": gross,
                    "estimated_round_trip_fee_pct": fees,
                    "shadow_net_pct": net,
                    "mfe_pct": mfe,
                    "mae_pct": mae,
                },
            )
            closed += 1
            print(
                "C9_SHADOW_CLOSE " +
                json.dumps({
                    "event_id": t["event_id"],
                    "symbol": t["symbol"],
                    "exit": px,
                    "gross_pct": round(gross, 6),
                    "net_pct": round(net, 6),
                }, separators=(",", ":")),
                flush=True,
            )
        else:
            c.execute(
                """
                UPDATE c9_live_validation_trades
                SET last_price=%s,mfe_pct=%s,mae_pct=%s,updated_at=now()
                WHERE id=%s AND status='OPEN'
                """,
                (px, mfe, mae, t["id"]),
            )

    with status_lock:
        STATUS["last_price_poll_at"] = iso(now_utc())
    return closed


def link_formal_outcomes(c):
    # Formal Paper uses the same event_id, 240m horizon, and opposite SHORT entry.
    rows = c.execute(
        """
        SELECT t.id,t.event_id
        FROM c9_live_validation_trades t
        WHERE t.paper_net_pct IS NULL
          AND t.signal_at <= now()-interval '240 minutes'
        ORDER BY t.signal_at
        LIMIT 500
        """
    ).fetchall()

    linked = 0
    for t in rows:
        out = c.execute(
            """
            SELECT finalized_at,
                   NULLIF(payload->'follow'->%s->'entries'->%s->>'net','')::double precision AS paper_net
            FROM market_research_v8_outcomes
            WHERE event_id=%s
            LIMIT 1
            """,
            (str(EXPECTED_HORIZON_MIN), EXPECTED_ENTRY, t["event_id"]),
        ).fetchone()
        if not out or out["paper_net"] is None:
            continue

        current = c.execute(
            "SELECT shadow_net_pct FROM c9_live_validation_trades WHERE id=%s",
            (t["id"],),
        ).fetchone()
        shadow_net = safe_float(current["shadow_net_pct"]) if current else None
        delta = (shadow_net - float(out["paper_net"])) if shadow_net is not None else None

        c.execute(
            """
            UPDATE c9_live_validation_trades
            SET paper_net_pct=%s,paper_finalized_at=%s,
                comparison_delta_pct=%s,updated_at=now()
            WHERE id=%s
            """,
            (out["paper_net"], out["finalized_at"], delta, t["id"]),
        )
        add_audit(
            c, t["id"], t["event_id"], "PAPER_OUTCOME_LINKED",
            {
                "paper_net_pct": float(out["paper_net"]),
                "shadow_net_pct": shadow_net,
                "comparison_delta_pct": delta,
            },
        )
        linked += 1

    with status_lock:
        STATUS["last_outcome_link_at"] = iso(now_utc())
        STATUS["linked_paper_outcomes"] += linked
    return linked


def refresh_counts(c):
    row = c.execute(
        """
        SELECT
          count(*) FILTER(WHERE status='OPEN') AS open_n,
          count(*) FILTER(WHERE status LIKE 'CLOSED%') AS closed_n,
          count(*) FILTER(WHERE paper_net_pct IS NOT NULL) AS linked_n
        FROM c9_live_validation_trades
        """
    ).fetchone()
    with status_lock:
        STATUS["open_trades"] = int(row["open_n"] or 0)
        STATUS["closed_trades"] = int(row["closed_n"] or 0)
        STATUS["linked_paper_outcomes"] = int(row["linked_n"] or 0)


def metrics_payload(c):
    row = c.execute(
        """
        WITH x AS(
          SELECT shadow_net_pct v
          FROM c9_live_validation_trades
          WHERE shadow_net_pct IS NOT NULL
        )
        SELECT
          count(*)::int AS n,
          count(*) FILTER(WHERE v>0)::int AS wins,
          avg(v) AS avg_net,
          percentile_cont(.5) WITHIN GROUP(ORDER BY v) AS median_net,
          sum(v) FILTER(WHERE v>0) AS gp,
          abs(sum(v) FILTER(WHERE v<0)) AS gl
        FROM x
        """
    ).fetchone()

    n = int(row["n"] or 0)
    wins = int(row["wins"] or 0)
    gp = safe_float(row["gp"], 0.0) or 0.0
    gl = safe_float(row["gl"], 0.0) or 0.0
    pf = (gp / gl) if gl > 0 else (99.0 if gp > 0 else 0.0)

    comp = c.execute(
        """
        SELECT
          count(*)::int AS n,
          avg(comparison_delta_pct) AS avg_delta,
          percentile_cont(.5) WITHIN GROUP(ORDER BY comparison_delta_pct) AS median_delta
        FROM c9_live_validation_trades
        WHERE comparison_delta_pct IS NOT NULL
        """
    ).fetchone()

    return {
        "shadow": {
            "n": n,
            "wins": wins,
            "win_pct": (100.0 * wins / n) if n else 0.0,
            "avg_net_pct": safe_float(row["avg_net"], 0.0),
            "median_net_pct": safe_float(row["median_net"], 0.0),
            "pf": pf,
        },
        "paper_vs_shadow": {
            "n": int(comp["n"] or 0),
            "avg_delta_pct": safe_float(comp["avg_delta"], 0.0),
            "median_delta_pct": safe_float(comp["median_delta"], 0.0),
        },
    }


class Handler(BaseHTTPRequestHandler):
    def _json(self, code, obj):
        body = json.dumps(obj, ensure_ascii=False, default=str, indent=2).encode("utf-8")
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
                refresh_counts(c)
                metrics = metrics_payload(c)
            with status_lock:
                payload = dict(STATUS)
            payload["metrics"] = metrics
            payload["no_orders"] = True
            payload["order_endpoint_present"] = False
            self._json(200, payload)
        except Exception as e:
            self._json(500, {"ok": False, "error": str(e)})

    def log_message(self, fmt, *args):
        return


def serve_http():
    ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()


def main():
    print(
        "C9_LIVE_VALIDATOR_START " +
        json.dumps({
            "mode": "SHADOW_LIVE_NO_ORDERS",
            "candidate_id": CANDIDATE_ID,
            "signal": {
                "event_type": EXPECTED_EVENT_TYPE,
                "trend": EXPECTED_TREND,
                "atr": EXPECTED_ATR,
                "side": EXPECTED_SIDE,
                "entry": EXPECTED_ENTRY,
                "horizon_min": EXPECTED_HORIZON_MIN,
            },
            "no_orders": True,
        }, separators=(",", ":")),
        flush=True,
    )

    with conn() as c:
        init_db(c)
        refresh_counts(c)

    threading.Thread(target=serve_http, daemon=True).start()

    last_price_poll = 0.0
    last_outcome_link = 0.0

    while True:
        try:
            with conn() as c:
                scan_fresh_signals(c)

                now_mon = time.monotonic()
                if now_mon - last_price_poll >= PRICE_POLL_SECONDS:
                    prices = get_all_tickers()
                    update_open_trades(c, prices)
                    last_price_poll = now_mon

                if now_mon - last_outcome_link >= 60:
                    link_formal_outcomes(c)
                    last_outcome_link = now_mon

                refresh_counts(c)

        except Exception as e:
            record_error("main_loop", e)

        time.sleep(POLL_SECONDS)


if __name__ == "__main__":
    main()
