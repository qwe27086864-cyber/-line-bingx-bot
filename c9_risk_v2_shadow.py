from __future__ import annotations

import json
import math
import os
import threading
import time
import urllib.request
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import psycopg
from psycopg.rows import dict_row

# ============================================================
# C9 RISK V2 SHADOW — TP/SL/TIMEOUT ONLY / NO ORDER ENDPOINTS
# ============================================================
# Independent prospective shadow test:
# - Existing c9-live-validator remains untouched.
# - Clones only NEW C9 signals from c9_live_validation_trades.
# - Uses the SAME observed entry price as baseline C9 shadow.
# - TP +5%, SL -3%, otherwise close at 240 minutes.
# - Writes only to c9_risk_v2_* tables.
# - No private BingX API, no order endpoint, no real trades.
# ============================================================

DATABASE_URL = os.getenv("DATABASE_URL", "").strip()
PORT = int(os.getenv("PORT", "10000"))
POLL_SECONDS = float(os.getenv("C9_RISK_V2_POLL_SECONDS", "5"))
PRICE_POLL_SECONDS = float(os.getenv("C9_RISK_V2_PRICE_POLL_SECONDS", "15"))
ESTIMATED_FEE_PER_SIDE_PCT = float(os.getenv("C9_RISK_V2_FEE_PER_SIDE_PCT", "0.05"))

CANDIDATE_ID = "CORE-9C9FB2578612"
POLICY_ID = os.getenv("C9_RISK_V2_POLICY_ID", "RISK_V2_TP5_SL3_240M").strip()
TP_PCT = float(os.getenv("C9_RISK_V2_TP_PCT", "5.0"))
SL_PCT = float(os.getenv("C9_RISK_V2_SL_PCT", "3.0"))
MAX_HORIZON_MIN = int(os.getenv("C9_RISK_V2_MAX_HORIZON_MIN", "240"))

EXPECTED_STATUS = "LIVE_CANDIDATE"
EXPECTED_FAMILY_ROLE = "ACTIVE"
EXPECTED_HOLDOUT_STATUS = "PASS"

BINGX_BASE = "https://open-api.bingx.com"
SERVICE_STARTED_AT = datetime.now(timezone.utc)

STATUS = {
    "service": "c9-risk-v2-shadow",
    "mode": "RISK_V2_SHADOW_NO_ORDERS",
    "candidate_id": CANDIDATE_ID,
    "policy": {
        "policy_id": POLICY_ID,
        "tp_pct": TP_PCT,
        "sl_pct": SL_PCT,
        "max_horizon_min": MAX_HORIZON_MIN,
        "fee_per_side_pct": ESTIMATED_FEE_PER_SIDE_PCT,
    },
    "started_at": SERVICE_STARTED_AT.isoformat(),
    "candidate_gate": None,
    "last_source_scan_at": None,
    "last_price_poll_at": None,
    "last_baseline_link_at": None,
    "captured_signals": 0,
    "open_trades": 0,
    "closed_trades": 0,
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
    print("C9_RISK_V2_ERROR " + json.dumps(row, separators=(",", ":")), flush=True)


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
    c.execute("""
        CREATE TABLE IF NOT EXISTS c9_risk_v2_trades(
            id BIGSERIAL PRIMARY KEY,
            source_trade_id BIGINT NOT NULL UNIQUE,
            event_id TEXT NOT NULL UNIQUE,
            candidate_id TEXT NOT NULL,
            policy_id TEXT NOT NULL,
            symbol TEXT NOT NULL,
            side TEXT NOT NULL,
            signal_at TIMESTAMPTZ NOT NULL,
            source_captured_at TIMESTAMPTZ NOT NULL,
            risk_captured_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            clone_delay_ms INTEGER,
            observed_entry_price DOUBLE PRECISION NOT NULL,
            tp_pct DOUBLE PRECISION NOT NULL,
            sl_pct DOUBLE PRECISION NOT NULL,
            max_horizon_min INTEGER NOT NULL,
            exit_due_at TIMESTAMPTZ NOT NULL,
            status TEXT NOT NULL DEFAULT 'OPEN',
            exit_reason TEXT,
            last_price DOUBLE PRECISION,
            mfe_pct DOUBLE PRECISION NOT NULL DEFAULT 0,
            mae_pct DOUBLE PRECISION NOT NULL DEFAULT 0,
            observed_exit_price DOUBLE PRECISION,
            gross_return_pct DOUBLE PRECISION,
            estimated_round_trip_fee_pct DOUBLE PRECISION,
            risk_net_pct DOUBLE PRECISION,
            baseline_shadow_net_pct DOUBLE PRECISION,
            delta_vs_baseline_pct DOUBLE PRECISION,
            baseline_status TEXT,
            baseline_closed_at TIMESTAMPTZ,
            closed_at TIMESTAMPTZ,
            raw_context JSONB NOT NULL DEFAULT '{}'::jsonb,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
        )
    """)
    c.execute("""
        CREATE INDEX IF NOT EXISTS c9_risk_v2_trades_status_due_idx
        ON c9_risk_v2_trades(status, exit_due_at)
    """)
    c.execute("""
        CREATE TABLE IF NOT EXISTS c9_risk_v2_events(
            id BIGSERIAL PRIMARY KEY,
            risk_trade_id BIGINT REFERENCES c9_risk_v2_trades(id) ON DELETE CASCADE,
            event_id TEXT NOT NULL,
            event_type TEXT NOT NULL,
            details JSONB NOT NULL DEFAULT '{}'::jsonb,
            observed_at TIMESTAMPTZ NOT NULL DEFAULT now()
        )
    """)


def add_audit(c, trade_id, event_id, event_type, details=None):
    c.execute(
        """
        INSERT INTO c9_risk_v2_events(risk_trade_id,event_id,event_type,details)
        VALUES(%s,%s,%s,%s::jsonb)
        """,
        (trade_id, event_id, event_type, json.dumps(details or {}, separators=(",", ":"))),
    )


def candidate_gate(c):
    row = c.execute(
        """
        SELECT candidate_id,status,family_role,holdout_status,retired_at
        FROM core_discovery_candidates
        WHERE candidate_id=%s
        """,
        (CANDIDATE_ID,),
    ).fetchone()
    ok = bool(
        row
        and row["status"] == EXPECTED_STATUS
        and row["family_role"] == EXPECTED_FAMILY_ROLE
        and row["holdout_status"] == EXPECTED_HOLDOUT_STATUS
        and row["retired_at"] is None
    )
    with status_lock:
        STATUS["candidate_gate"] = {
            "ok": ok,
            "checked_at": iso(now_utc()),
            "status": row["status"] if row else None,
            "family_role": row["family_role"] if row else None,
            "holdout_status": row["holdout_status"] if row else None,
        }
    return ok


def get_all_tickers():
    req = urllib.request.Request(
        BINGX_BASE + "/openApi/swap/v2/quote/ticker",
        headers={"User-Agent": "C9RiskV2Shadow/1.0"},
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
        px = safe_float(x.get("lastPrice", x.get("price", x.get("last"))))
        if symbol and px and px > 0:
            out[symbol] = px
    return out


def short_return_pct(entry, exit_price):
    return (float(entry) - float(exit_price)) / float(entry) * 100.0


def clone_new_baseline_signals(c):
    if not candidate_gate(c):
        return 0

    rows = c.execute(
        """
        SELECT id,event_id,symbol,side,signal_at,captured_at,
               observed_entry_price,entry_bid,entry_ask,entry_spread_pct,raw_signal
        FROM c9_live_validation_trades
        WHERE candidate_id=%s
          AND captured_at >= %s
        ORDER BY captured_at
        """,
        (CANDIDATE_ID, SERVICE_STARTED_AT),
    ).fetchall()

    captured = 0
    for src in rows:
        entry = safe_float(src["observed_entry_price"])
        if not entry or entry <= 0:
            continue

        clone_delay_ms = max(0, int((now_utc() - src["captured_at"]).total_seconds() * 1000))
        due = src["signal_at"] + timedelta(minutes=MAX_HORIZON_MIN)

        inserted = c.execute(
            """
            INSERT INTO c9_risk_v2_trades(
                source_trade_id,event_id,candidate_id,policy_id,symbol,side,
                signal_at,source_captured_at,clone_delay_ms,observed_entry_price,
                tp_pct,sl_pct,max_horizon_min,exit_due_at,raw_context
            )
            VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb)
            ON CONFLICT(source_trade_id) DO NOTHING
            RETURNING id
            """,
            (
                src["id"], src["event_id"], CANDIDATE_ID, POLICY_ID,
                src["symbol"], src["side"], src["signal_at"], src["captured_at"],
                clone_delay_ms, entry, TP_PCT, SL_PCT, MAX_HORIZON_MIN, due,
                json.dumps({
                    "source": "c9_live_validation_trades",
                    "same_entry_as_baseline": True,
                    "prospective_only": True,
                    "entry_bid": safe_float(src["entry_bid"]),
                    "entry_ask": safe_float(src["entry_ask"]),
                    "entry_spread_pct": safe_float(src["entry_spread_pct"]),
                }, separators=(",", ":")),
            ),
        ).fetchone()

        if inserted:
            add_audit(c, inserted["id"], src["event_id"], "RISK_V2_OPEN", {
                "entry": entry, "tp_pct": TP_PCT, "sl_pct": SL_PCT,
                "max_horizon_min": MAX_HORIZON_MIN, "no_orders": True,
            })
            captured += 1

    with status_lock:
        STATUS["last_source_scan_at"] = iso(now_utc())
        STATUS["captured_signals"] += captured
    return captured


def close_trade(c, t, px, gross, mfe, mae, status, reason):
    fees = ESTIMATED_FEE_PER_SIDE_PCT * 2.0
    net = gross - fees
    row = c.execute(
        """
        UPDATE c9_risk_v2_trades
        SET status=%s,exit_reason=%s,last_price=%s,mfe_pct=%s,mae_pct=%s,
            observed_exit_price=%s,gross_return_pct=%s,
            estimated_round_trip_fee_pct=%s,risk_net_pct=%s,
            closed_at=now(),updated_at=now()
        WHERE id=%s AND status='OPEN'
        RETURNING id
        """,
        (status, reason, px, mfe, mae, px, gross, fees, net, t["id"]),
    ).fetchone()
    if not row:
        return False
    add_audit(c, t["id"], t["event_id"], "RISK_V2_CLOSE_" + reason, {
        "exit": px, "gross_pct": gross, "net_pct": net,
        "mfe_pct": mfe, "mae_pct": mae,
    })
    return True


def update_open_trades(c, prices):
    rows = c.execute(
        """
        SELECT id,event_id,symbol,observed_entry_price,exit_due_at,
               mfe_pct,mae_pct,tp_pct,sl_pct
        FROM c9_risk_v2_trades
        WHERE status='OPEN'
        ORDER BY signal_at
        """
    ).fetchall()

    closed = 0
    now = now_utc()
    for t in rows:
        px = prices.get(str(t["symbol"]).upper())
        if not px:
            continue

        entry = float(t["observed_entry_price"])
        mark_ret = short_return_pct(entry, px)
        mfe = max(float(t["mfe_pct"] or 0), mark_ret)
        mae = min(float(t["mae_pct"] or 0), mark_ret)

        if mark_ret >= float(t["tp_pct"]):
            closed += int(close_trade(c, t, px, mark_ret, mfe, mae, "CLOSED_TP", "TP"))
        elif mark_ret <= -float(t["sl_pct"]):
            closed += int(close_trade(c, t, px, mark_ret, mfe, mae, "CLOSED_SL", "SL"))
        elif now >= t["exit_due_at"]:
            closed += int(close_trade(c, t, px, mark_ret, mfe, mae, "CLOSED_240M", "TIMEOUT_240M"))
        else:
            c.execute(
                """
                UPDATE c9_risk_v2_trades
                SET last_price=%s,mfe_pct=%s,mae_pct=%s,updated_at=now()
                WHERE id=%s AND status='OPEN'
                """,
                (px, mfe, mae, t["id"]),
            )

    with status_lock:
        STATUS["last_price_poll_at"] = iso(now_utc())
    return closed


def link_baseline_results(c):
    rows = c.execute(
        """
        SELECT id,event_id,source_trade_id,risk_net_pct
        FROM c9_risk_v2_trades
        WHERE baseline_shadow_net_pct IS NULL
        ORDER BY signal_at
        LIMIT 500
        """
    ).fetchall()

    linked = 0
    for r in rows:
        b = c.execute(
            """
            SELECT status,shadow_net_pct,closed_at
            FROM c9_live_validation_trades
            WHERE id=%s
            """,
            (r["source_trade_id"],),
        ).fetchone()
        if not b or b["shadow_net_pct"] is None:
            continue

        baseline = float(b["shadow_net_pct"])
        risk = safe_float(r["risk_net_pct"])
        delta = (risk - baseline) if risk is not None else None

        c.execute(
            """
            UPDATE c9_risk_v2_trades
            SET baseline_shadow_net_pct=%s,delta_vs_baseline_pct=%s,
                baseline_status=%s,baseline_closed_at=%s,updated_at=now()
            WHERE id=%s
            """,
            (baseline, delta, b["status"], b["closed_at"], r["id"]),
        )
        add_audit(c, r["id"], r["event_id"], "BASELINE_LINKED", {
            "baseline_shadow_net_pct": baseline,
            "risk_net_pct": risk,
            "delta_vs_baseline_pct": delta,
        })
        linked += 1

    with status_lock:
        STATUS["last_baseline_link_at"] = iso(now_utc())
    return linked


def refresh_counts(c):
    row = c.execute(
        """
        SELECT count(*) FILTER(WHERE status='OPEN') open_n,
               count(*) FILTER(WHERE status LIKE 'CLOSED%') closed_n
        FROM c9_risk_v2_trades
        """
    ).fetchone()
    with status_lock:
        STATUS["open_trades"] = int(row["open_n"] or 0)
        STATUS["closed_trades"] = int(row["closed_n"] or 0)


def metrics_payload(c):
    row = c.execute(
        """
        WITH x AS (
          SELECT risk_net_pct v,exit_reason
          FROM c9_risk_v2_trades
          WHERE risk_net_pct IS NOT NULL
        )
        SELECT count(*)::int n,
               count(*) FILTER(WHERE v>0)::int wins,
               avg(v) avg_net,
               percentile_cont(.5) WITHIN GROUP(ORDER BY v) median_net,
               sum(v) FILTER(WHERE v>0) gp,
               abs(sum(v) FILTER(WHERE v<0)) gl,
               count(*) FILTER(WHERE exit_reason='TP')::int tp_n,
               count(*) FILTER(WHERE exit_reason='SL')::int sl_n,
               count(*) FILTER(WHERE exit_reason='TIMEOUT_240M')::int timeout_n
        FROM x
        """
    ).fetchone()

    n = int(row["n"] or 0)
    wins = int(row["wins"] or 0)
    gp = safe_float(row["gp"], 0.0) or 0.0
    gl = safe_float(row["gl"], 0.0) or 0.0
    pf = gp / gl if gl > 0 else (99.0 if gp > 0 else 0.0)

    return {
        "n": n,
        "wins": wins,
        "win_pct": 100.0 * wins / n if n else 0.0,
        "avg_net_pct": safe_float(row["avg_net"], 0.0),
        "median_net_pct": safe_float(row["median_net"], 0.0),
        "pf": pf,
        "tp_n": int(row["tp_n"] or 0),
        "sl_n": int(row["sl_n"] or 0),
        "timeout_n": int(row["timeout_n"] or 0),
    }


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
    if TP_PCT <= 0 or SL_PCT <= 0 or MAX_HORIZON_MIN <= 0:
        raise RuntimeError("TP/SL/horizon must be positive")

    print(json.dumps({
        "service": "c9-risk-v2-shadow",
        "mode": "NO_ORDERS",
        "candidate_id": CANDIDATE_ID,
        "policy_id": POLICY_ID,
        "tp_pct": TP_PCT,
        "sl_pct": SL_PCT,
        "max_horizon_min": MAX_HORIZON_MIN,
        "prospective_only": True,
    }), flush=True)

    with conn() as c:
        init_db(c)
        refresh_counts(c)

    threading.Thread(target=serve_http, daemon=True).start()

    last_price_poll = 0.0
    last_baseline_link = 0.0

    while True:
        try:
            with conn() as c:
                clone_new_baseline_signals(c)

                now_mon = time.monotonic()
                if now_mon - last_price_poll >= PRICE_POLL_SECONDS:
                    update_open_trades(c, get_all_tickers())
                    last_price_poll = now_mon

                if now_mon - last_baseline_link >= 60:
                    link_baseline_results(c)
                    last_baseline_link = now_mon

                refresh_counts(c)

        except Exception as e:
            record_error("main_loop", e)

        time.sleep(POLL_SECONDS)


if __name__ == "__main__":
    main()
