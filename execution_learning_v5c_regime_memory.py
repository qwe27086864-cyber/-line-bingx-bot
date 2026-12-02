from __future__ import annotations

import itertools
import json
import math
import os

import execution_learning_v4c_live_ready as v4

base = v4.base
MODE = "EXEC_V5C_REGIME_MEMORY_STRICT"

MEMORY_MIN_6H_N = int(os.getenv("EXEC_V5_MEMORY_MIN_6H_N", "20"))
MEMORY_MIN_1H_N = int(os.getenv("EXEC_V5_MEMORY_MIN_1H_N", "3"))
MEMORY_MIN_6H_SHARE = float(os.getenv("EXEC_V5_MEMORY_MIN_6H_SHARE", "0.02"))
WAKE_MATCH_STREAK = int(os.getenv("EXEC_V5_WAKE_MATCH_STREAK", "2"))
SLEEP_MISS_STREAK = int(os.getenv("EXEC_V5_SLEEP_MISS_STREAK", "1"))

FEEDBACK_MIN_N = int(os.getenv("EXEC_V5_FEEDBACK_MIN_N", "10"))
FEEDBACK_MIN_PF = float(os.getenv("EXEC_V5_FEEDBACK_MIN_PF", "1.00"))
FEEDBACK_MIN_ROBUST = float(os.getenv("EXEC_V5_FEEDBACK_MIN_ROBUST", "0.0"))

_previous_run_discovery = base.run_discovery
DIM_ORDER = tuple(base.DIMENSIONS.keys())


def fnum(v, default=0.0):
    try:
        x = float(v)
        return x if math.isfinite(x) else default
    except Exception:
        return default


def pf(gp, gl):
    gp = fnum(gp)
    gl = fnum(gl)
    if gl <= 0:
        return 99.0 if gp > 0 else 0.0
    return gp / gl


def init_v5_tables(c):
    c.execute("""
        CREATE TABLE IF NOT EXISTS execution_regime_memory_v1(
            candidate_id TEXT PRIMARY KEY,
            family_key TEXT NOT NULL,
            quality_status TEXT NOT NULL,
            runtime_state TEXT NOT NULL,
            market_match BOOLEAN NOT NULL DEFAULT false,
            context_1h_n INTEGER NOT NULL DEFAULT 0,
            context_6h_n INTEGER NOT NULL DEFAULT 0,
            context_6h_share DOUBLE PRECISION NOT NULL DEFAULT 0,
            reason TEXT,
            first_seen_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            last_matched_at TIMESTAMPTZ,
            last_unmatched_at TIMESTAMPTZ,
            last_activated_at TIMESTAMPTZ,
            last_dormant_at TIMESTAMPTZ,
            reactivation_count INTEGER NOT NULL DEFAULT 0,
            live_feedback JSONB NOT NULL DEFAULT '{}'::jsonb,
            vst_feedback JSONB NOT NULL DEFAULT '{}'::jsonb,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
        )
    """)
    c.execute("""
        CREATE INDEX IF NOT EXISTS execution_regime_memory_v1_state_idx
        ON execution_regime_memory_v1(runtime_state,family_key)
    """)
    c.execute("ALTER TABLE execution_regime_memory_v1 ADD COLUMN IF NOT EXISTS match_streak INTEGER NOT NULL DEFAULT 0")
    c.execute("ALTER TABLE execution_regime_memory_v1 ADD COLUMN IF NOT EXISTS miss_streak INTEGER NOT NULL DEFAULT 0")
    c.execute("""
        CREATE TABLE IF NOT EXISTS execution_live_feedback_v1(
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


def build_context_index(c):
    rows = c.execute("""
        SELECT event_type,pattern_key,
               count(*) FILTER(
                   WHERE finalized_at>=now()-interval '1 hour'
               )::int n1,
               count(*)::int n6
        FROM market_research_v8_outcomes
        WHERE finalized_at>=now()-interval '6 hours'
        GROUP BY event_type,pattern_key
    """).fetchall()

    totals = {}
    index = {}

    for row in rows:
        event_type = str(row["event_type"])
        n1 = int(row["n1"] or 0)
        n6 = int(row["n6"] or 0)
        totals[event_type] = totals.get(event_type, 0) + n6

        parts = str(row["pattern_key"] or "").split("|")
        if len(parts) < 7:
            continue

        state = {
            dim: parts[int(base.DIMENSIONS[dim]) - 1]
            for dim in DIM_ORDER
        }

        # Pre-compute every rule-dimension subset once. This replaces
        # thousands of candidate-by-candidate SQL queries.
        for r in range(1, len(DIM_ORDER) + 1):
            for dims in itertools.combinations(DIM_ORDER, r):
                key = (
                    event_type,
                    tuple((d, state[d]) for d in dims),
                )
                cur = index.get(key)
                if cur is None:
                    index[key] = [n1, n6]
                else:
                    cur[0] += n1
                    cur[1] += n6

    return index, totals


def context_stats(index, totals, row):
    rule = row["rule"] or {}
    dims = tuple(d for d in DIM_ORDER if d in rule)

    if not dims:
        return {
            "n1": 999999,
            "n6": 999999,
            "share6": 1.0,
            "generic": True,
        }

    key = (
        str(row["event_type"]),
        tuple((d, str(rule[d])) for d in dims),
    )
    n1, n6 = index.get(key, [0, 0])
    total = int(totals.get(str(row["event_type"]), 0))
    return {
        "n1": int(n1),
        "n6": int(n6),
        "share6": (float(n6) / total) if total else 0.0,
        "generic": False,
    }


def feedback_map(c):
    rows = c.execute("""
        SELECT candidate_id,source_mode,
               count(*) FILTER(
                   WHERE status='CLOSED' AND net_pct_notional IS NOT NULL
               )::int n,
               avg(net_pct_notional) FILTER(
                   WHERE status='CLOSED' AND net_pct_notional IS NOT NULL
               ) avg_net,
               avg(greatest(-5.0,least(5.0,net_pct_notional))) FILTER(
                   WHERE status='CLOSED' AND net_pct_notional IS NOT NULL
               ) robust,
               sum(net_pct_notional) FILTER(
                   WHERE status='CLOSED' AND net_pct_notional>0
               ) gp,
               abs(sum(net_pct_notional) FILTER(
                   WHERE status='CLOSED' AND net_pct_notional<0
               )) gl,
               avg(entry_slippage_pct) FILTER(
                   WHERE entry_slippage_pct IS NOT NULL
               ) avg_slippage,
               max(closed_at) last_closed_at
        FROM execution_live_feedback_v1
        GROUP BY candidate_id,source_mode
    """).fetchall()

    out = {}
    for row in rows:
        out[(row["candidate_id"], row["source_mode"])] = {
            "n": int(row["n"] or 0),
            "avg_net_pct": fnum(row["avg_net"]),
            "robust_avg_net_pct": fnum(row["robust"]),
            "pf": pf(row["gp"], row["gl"]),
            "avg_entry_slippage_pct": fnum(row["avg_slippage"]),
            "last_closed_at": (
                row["last_closed_at"].isoformat()
                if row["last_closed_at"]
                else None
            ),
        }
    return out


def empty_feedback():
    return {
        "n": 0,
        "avg_net_pct": 0.0,
        "robust_avg_net_pct": 0.0,
        "pf": 0.0,
        "avg_entry_slippage_pct": 0.0,
        "last_closed_at": None,
    }


def feedback_health(metrics):
    if metrics["n"] < FEEDBACK_MIN_N:
        return {"enough": False, "healthy": None, "reason": "COLLECTING"}

    reasons = []
    if metrics["avg_net_pct"] <= 0:
        reasons.append("AVG_NET")
    if metrics["pf"] < FEEDBACK_MIN_PF:
        reasons.append("PF")
    if metrics["robust_avg_net_pct"] <= FEEDBACK_MIN_ROBUST:
        reasons.append("ROBUST")

    return {
        "enough": True,
        "healthy": not reasons,
        "reason": ",".join(reasons) if reasons else "PASS",
    }


def desired_runtime_state(row, market_match, live_fb, vst_fb):
    quality = row["status"]

    if quality not in ("EXEC_PASS", "EXEC_LIVE_CANDIDATE"):
        return "RECHECK", "QUALITY_RECHECK"

    live_h = feedback_health(live_fb)
    vst_h = feedback_health(vst_fb)

    if live_h["enough"] and not live_h["healthy"]:
        return "RECHECK", "LIVE_FEEDBACK_RECHECK"

    if vst_h["enough"] and not vst_h["healthy"]:
        return "RECHECK", "VST_FEEDBACK_RECHECK"

    if not market_match:
        return "DORMANT", "MARKET_CONTEXT_ABSENT"

    return "ELIGIBLE", "MARKET_CONTEXT_MATCH"


def update_memory(c):
    candidates = c.execute("""
        SELECT candidate_id,family_key,status,exec_role,event_type,side,
               policy_id,rule,metrics
        FROM execution_discovery_v1_candidates
    """).fetchall()

    context_index, totals = build_context_index(c)
    fb_map = feedback_map(c)

    old_rows = c.execute("""
        SELECT candidate_id,runtime_state,reactivation_count,match_streak,miss_streak
        FROM execution_regime_memory_v1
    """).fetchall()
    old_map = {
        r["candidate_id"]: {
            "runtime_state": r["runtime_state"],
            "reactivation_count": int(r["reactivation_count"] or 0),
            "match_streak": int(r["match_streak"] or 0),
            "miss_streak": int(r["miss_streak"] or 0),
        }
        for r in old_rows
    }

    prepared = []
    for row in candidates:
        ctx = context_stats(context_index, totals, row)
        current_match = (
            True
            if ctx["generic"]
            else (
                ctx["n6"] >= MEMORY_MIN_6H_N
                and ctx["n1"] >= MEMORY_MIN_1H_N
            )
        )

        prior = old_map.get(row["candidate_id"], {})
        if current_match:
            match_streak = int(prior.get("match_streak", 0)) + 1
            miss_streak = 0
        else:
            match_streak = 0
            miss_streak = int(prior.get("miss_streak", 0)) + 1

        if ctx["generic"]:
            market_match = True
        elif prior.get("runtime_state") == "DORMANT":
            market_match = current_match and match_streak >= WAKE_MATCH_STREAK
        else:
            market_match = current_match and miss_streak < SLEEP_MISS_STREAK

        live_fb = fb_map.get(
            (row["candidate_id"], "LIVE"),
            empty_feedback(),
        )
        vst_fb = fb_map.get(
            (row["candidate_id"], "VST"),
            empty_feedback(),
        )

        base_state, reason = desired_runtime_state(
            row,
            market_match,
            live_fb,
            vst_fb,
        )

        prepared.append({
            "row": row,
            "ctx": ctx,
            "market_match": market_match,
            "current_match": current_match,
            "match_streak": match_streak,
            "miss_streak": miss_streak,
            "live_fb": live_fb,
            "vst_fb": vst_fb,
            "base_state": base_state,
            "reason": reason,
        })

    by_family = {}
    for x in prepared:
        by_family.setdefault(x["row"]["family_key"], []).append(x)

    upserts = []
    live_demotions = []

    for family, items in by_family.items():
        eligible = [
            x for x in items
            if x["base_state"] == "ELIGIBLE"
        ]
        eligible.sort(
            key=lambda x: (
                0 if x["row"]["status"] == "EXEC_LIVE_CANDIDATE" else 1,
                0 if x["row"]["exec_role"] == "PRIMARY" else 1,
                -fnum((x["row"]["metrics"] or {}).get("score"), -1e99),
            )
        )

        runtime_assignment = {}
        unique_eligible = []
        seen_rules = set()

        for x in eligible:
            fingerprint = json.dumps(
                x["row"]["rule"] or {},
                sort_keys=True,
                separators=(",", ":"),
            )
            if fingerprint in seen_rules:
                runtime_assignment[x["row"]["candidate_id"]] = "ELIGIBLE"
                continue
            seen_rules.add(fingerprint)
            unique_eligible.append(x)

        if unique_eligible:
            runtime_assignment[
                unique_eligible[0]["row"]["candidate_id"]
            ] = "ACTIVE_PRIMARY"

            for x in unique_eligible[1 : 1 + base.FAMILY_STANDBY]:
                runtime_assignment[
                    x["row"]["candidate_id"]
                ] = "ACTIVE_STANDBY"

            for x in unique_eligible[1 + base.FAMILY_STANDBY :]:
                runtime_assignment[
                    x["row"]["candidate_id"]
                ] = "ELIGIBLE"

        for x in items:
            row = x["row"]
            cid = row["candidate_id"]

            runtime_state = (
                runtime_assignment.get(cid, x["base_state"])
                if x["base_state"] == "ELIGIBLE"
                else x["base_state"]
            )

            old = old_map.get(cid, {})
            reactivations = int(old.get("reactivation_count", 0))
            if (
                old.get("runtime_state") == "DORMANT"
                and runtime_state in (
                    "ACTIVE_PRIMARY",
                    "ACTIVE_STANDBY",
                    "ELIGIBLE",
                )
            ):
                reactivations += 1

            upserts.append((
                cid,
                row["family_key"],
                row["status"],
                runtime_state,
                x["market_match"],
                x["ctx"]["n1"],
                x["ctx"]["n6"],
                x["ctx"]["share6"],
                x["reason"],
                reactivations,
                x["match_streak"],
                x["miss_streak"],
                json.dumps(x["live_fb"], separators=(",", ":")),
                json.dumps(x["vst_fb"], separators=(",", ":")),
            ))

            live_h = feedback_health(x["live_fb"])
            if (
                row["status"] == "EXEC_LIVE_CANDIDATE"
                and live_h["enough"]
                and not live_h["healthy"]
            ):
                live_demotions.append(cid)

    sql = """
        INSERT INTO execution_regime_memory_v1(
            candidate_id,family_key,quality_status,runtime_state,market_match,
            context_1h_n,context_6h_n,context_6h_share,reason,
            reactivation_count,match_streak,miss_streak,live_feedback,vst_feedback,
            last_matched_at,last_unmatched_at,last_activated_at,last_dormant_at,
            updated_at
        )
        VALUES(
            %s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb,%s::jsonb,
            CASE WHEN %s THEN now() ELSE NULL END,
            CASE WHEN %s THEN NULL ELSE now() END,
            CASE WHEN %s IN ('ACTIVE_PRIMARY','ACTIVE_STANDBY')
                 THEN now() ELSE NULL END,
            CASE WHEN %s='DORMANT' THEN now() ELSE NULL END,
            now()
        )
        ON CONFLICT(candidate_id) DO UPDATE SET
            family_key=excluded.family_key,
            quality_status=excluded.quality_status,
            runtime_state=excluded.runtime_state,
            market_match=excluded.market_match,
            context_1h_n=excluded.context_1h_n,
            context_6h_n=excluded.context_6h_n,
            context_6h_share=excluded.context_6h_share,
            reason=excluded.reason,
            reactivation_count=excluded.reactivation_count,
            match_streak=excluded.match_streak,
            miss_streak=excluded.miss_streak,
            live_feedback=excluded.live_feedback,
            vst_feedback=excluded.vst_feedback,
            last_matched_at=CASE
                WHEN excluded.market_match THEN now()
                ELSE execution_regime_memory_v1.last_matched_at
            END,
            last_unmatched_at=CASE
                WHEN NOT excluded.market_match THEN now()
                ELSE execution_regime_memory_v1.last_unmatched_at
            END,
            last_activated_at=CASE
                WHEN excluded.runtime_state IN ('ACTIVE_PRIMARY','ACTIVE_STANDBY')
                THEN now()
                ELSE execution_regime_memory_v1.last_activated_at
            END,
            last_dormant_at=CASE
                WHEN excluded.runtime_state='DORMANT' THEN now()
                ELSE execution_regime_memory_v1.last_dormant_at
            END,
            updated_at=now()
    """

    expanded = [
        x + (x[4], x[4], x[3], x[3])
        for x in upserts
    ]

    with c.cursor() as cur:
        cur.executemany(sql, expanded)

    if live_demotions:
        c.execute("""
            UPDATE execution_discovery_v1_candidates
            SET status='EXEC_PASS',updated_at=now()
            WHERE candidate_id=ANY(%s)
        """, (live_demotions,))

    return {
        "candidate_count": len(candidates),
        "memory_rows_upserted": len(upserts),
        "live_demotions": len(live_demotions),
        "context_groups": len(context_index),
    }


def run_discovery(c):
    result = _previous_run_discovery(c)

    init_v5_tables(c)
    memory_result = update_memory(c)

    states = c.execute("""
        SELECT runtime_state,count(*)::int n
        FROM execution_regime_memory_v1
        GROUP BY runtime_state
        ORDER BY runtime_state
    """).fetchall()

    result["v5_regime_memory"] = {
        "mode": MODE,
        "states": states,
        "batch_result": memory_result,
        "auto_retire": False,
        "dormant_keeps_history": True,
        "reactivation_enabled": True,
        "live_feedback_isolated_from_shadow_training": True,
    }

    with base.STATUS_LOCK:
        base.STATUS["last_discovery"] = result
        base.STATUS["regime_memory"] = result["v5_regime_memory"]

    print(
        "EXEC_V5C_MEMORY_UPDATED "
        + json.dumps(
            result["v5_regime_memory"],
            default=str,
            separators=(",", ":"),
        ),
        flush=True,
    )
    return result


base.run_discovery = run_discovery
base.STATUS["execution_architecture"] = MODE
base.STATUS["auto_retire"] = False
base.STATUS["dormant_memory"] = True
base.STATUS["live_feedback_channel"] = "SEPARATE_NO_SHADOW_CONTAMINATION"


def main():
    with base.conn() as c:
        base.init_db(c)
        init_v5_tables(c)

    print(
        "EXEC_V5C_REGIME_MEMORY_OK "
        + json.dumps(
            {
                "mode": MODE,
                "batched_memory": True,
                "strict_1h_6h_context": True,
                "wake_match_streak": WAKE_MATCH_STREAK,
                "active_entry_rule_dedupe": True,
                "dormant_keeps_history": True,
                "reactivation_enabled": True,
                "auto_retire": False,
                "live_feedback_separate": True,
                "no_orders": True,
                "core_family_state_untouched": True,
            },
            separators=(",", ":"),
        ),
        flush=True,
    )

    base.main()


if __name__ == "__main__":
    main()
