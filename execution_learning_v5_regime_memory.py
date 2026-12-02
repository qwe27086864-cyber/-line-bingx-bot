from __future__ import annotations

import json
import math
import os

# V5 intentionally builds on V4 instead of replacing it.
# V4 = execution-aware evidence + strict PASS/LIVE gates.
# V5 = regime memory + DORMANT/reactivation + live/VST feedback gate.
import execution_learning_v4_live_ready as v4

base = v4.base
MODE = "EXEC_V5_REGIME_MEMORY_FEEDBACK"
MEMORY_MIN_6H_N = int(os.getenv("EXEC_V5_MEMORY_MIN_6H_N", "20"))
MEMORY_MIN_1H_N = int(os.getenv("EXEC_V5_MEMORY_MIN_1H_N", "3"))
MEMORY_MIN_6H_SHARE = float(os.getenv("EXEC_V5_MEMORY_MIN_6H_SHARE", "0.02"))
FEEDBACK_MIN_N = int(os.getenv("EXEC_V5_FEEDBACK_MIN_N", "10"))
FEEDBACK_MIN_PF = float(os.getenv("EXEC_V5_FEEDBACK_MIN_PF", "1.00"))
FEEDBACK_MIN_ROBUST = float(os.getenv("EXEC_V5_FEEDBACK_MIN_ROBUST", "0.0"))

_previous_run_discovery = base.run_discovery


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
    c.execute(
        """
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
        """
    )
    c.execute(
        """
        CREATE INDEX IF NOT EXISTS execution_regime_memory_v1_state_idx
        ON execution_regime_memory_v1(runtime_state,family_key)
        """
    )
    c.execute(
        """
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
        """
    )


def context_dims(rule):
    return [d for d in base.DIMENSIONS if d in (rule or {})]


def context_stats(c, row, hours):
    rule = row["rule"] or {}
    dims = context_dims(rule)

    # A generic rule has no regime-specific dimensions; do not put it to sleep
    # merely because one market regime changed.
    if not dims:
        return {"n": 999999, "total": 999999, "share": 1.0, "generic": True}

    params = [hours, row["event_type"]]
    conds = [
        "finalized_at >= now()-(%s * interval '1 hour')",
        "event_type=%s",
    ]
    for dim in dims:
        pos = int(base.DIMENSIONS[dim])
        conds.append(f"split_part(pattern_key,'|',{pos})=%s")
        params.append(str(rule[dim]))

    matched = c.execute(
        f"""
        SELECT count(*)::int n
        FROM market_research_v8_outcomes
        WHERE {" AND ".join(conds)}
        """,
        params,
    ).fetchone()["n"]

    total = c.execute(
        """
        SELECT count(*)::int n
        FROM market_research_v8_outcomes
        WHERE finalized_at >= now()-(%s * interval '1 hour')
          AND event_type=%s
        """,
        (hours, row["event_type"]),
    ).fetchone()["n"]

    total = int(total or 0)
    matched = int(matched or 0)
    return {
        "n": matched,
        "total": total,
        "share": (matched / total) if total else 0.0,
        "generic": False,
    }


def feedback_metrics(c, candidate_id, source_mode):
    row = c.execute(
        """
        SELECT count(*) FILTER(WHERE status='CLOSED' AND net_pct_notional IS NOT NULL)::int n,
               avg(net_pct_notional) FILTER(WHERE status='CLOSED' AND net_pct_notional IS NOT NULL) avg_net,
               avg(greatest(-5.0,least(5.0,net_pct_notional)))
                   FILTER(WHERE status='CLOSED' AND net_pct_notional IS NOT NULL) robust,
               sum(net_pct_notional) FILTER(
                   WHERE status='CLOSED' AND net_pct_notional>0
               ) gp,
               abs(sum(net_pct_notional) FILTER(
                   WHERE status='CLOSED' AND net_pct_notional<0
               )) gl,
               avg(entry_slippage_pct) FILTER(WHERE entry_slippage_pct IS NOT NULL) avg_slippage,
               max(closed_at) last_closed_at
        FROM execution_live_feedback_v1
        WHERE candidate_id=%s AND source_mode=%s
        """,
        (candidate_id, source_mode),
    ).fetchone()

    gl = fnum((row or {}).get("gl"))
    # The SQL abs(sum()) expression above can return a positive loss magnitude.
    return {
        "n": int((row or {}).get("n") or 0),
        "avg_net_pct": fnum((row or {}).get("avg_net")),
        "robust_avg_net_pct": fnum((row or {}).get("robust")),
        "pf": pf((row or {}).get("gp"), gl),
        "avg_entry_slippage_pct": fnum((row or {}).get("avg_slippage")),
        "last_closed_at": (
            (row or {}).get("last_closed_at").isoformat()
            if (row or {}).get("last_closed_at")
            else None
        ),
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

    # A strategy failing its own quality gate is RECHECK, not DORMANT.
    if quality not in ("EXEC_PASS", "EXEC_LIVE_CANDIDATE"):
        return "RECHECK", "QUALITY_RECHECK"

    live_h = feedback_health(live_fb)
    vst_h = feedback_health(vst_fb)

    # Actual LIVE evidence has priority. Bad LIVE execution/realized results
    # pauses the core but never deletes its history.
    if live_h["enough"] and not live_h["healthy"]:
        return "RECHECK", "LIVE_FEEDBACK_RECHECK"

    # VST is an execution-quality warning. It blocks activation but does not
    # rewrite research evidence.
    if vst_h["enough"] and not vst_h["healthy"]:
        return "RECHECK", "VST_FEEDBACK_RECHECK"

    if not market_match:
        return "DORMANT", "MARKET_CONTEXT_ABSENT"

    return "ELIGIBLE", "MARKET_CONTEXT_MATCH"


def update_memory(c):
    rows = c.execute(
        """
        SELECT candidate_id,family_key,status,exec_role,event_type,side,policy_id,rule,metrics
        FROM execution_discovery_v1_candidates
        """
    ).fetchall()

    prepared = []
    for row in rows:
        s1 = context_stats(c, row, 1)
        s6 = context_stats(c, row, 6)
        if s6["generic"]:
            match = True
        else:
            match = (
                s6["n"] >= MEMORY_MIN_6H_N
                and (
                    s1["n"] >= MEMORY_MIN_1H_N
                    or s6["share"] >= MEMORY_MIN_6H_SHARE
                )
            )

        live_fb = feedback_metrics(c, row["candidate_id"], "LIVE")
        vst_fb = feedback_metrics(c, row["candidate_id"], "VST")
        base_state, reason = desired_runtime_state(row, match, live_fb, vst_fb)

        prepared.append(
            {
                "row": row,
                "match": match,
                "s1": s1,
                "s6": s6,
                "live_fb": live_fb,
                "vst_fb": vst_fb,
                "base_state": base_state,
                "reason": reason,
            }
        )

    # Within each family, choose runtime PRIMARY/STANDBY only from
    # currently eligible cores. DORMANT cores keep their memory and data.
    by_family = {}
    for x in prepared:
        by_family.setdefault(x["row"]["family_key"], []).append(x)

    for family, items in by_family.items():
        eligible = [x for x in items if x["base_state"] == "ELIGIBLE"]
        eligible.sort(
            key=lambda x: (
                0 if x["row"]["status"] == "EXEC_LIVE_CANDIDATE" else 1,
                0 if x["row"]["exec_role"] == "PRIMARY" else 1,
                -fnum((x["row"]["metrics"] or {}).get("score"), -1e99),
            )
        )

        runtime_assignment = {}
        if eligible:
            runtime_assignment[eligible[0]["row"]["candidate_id"]] = "ACTIVE_PRIMARY"
            for x in eligible[1 : 1 + base.FAMILY_STANDBY]:
                runtime_assignment[x["row"]["candidate_id"]] = "ACTIVE_STANDBY"
            for x in eligible[1 + base.FAMILY_STANDBY :]:
                runtime_assignment[x["row"]["candidate_id"]] = "ELIGIBLE"

        for x in items:
            row = x["row"]
            cid = row["candidate_id"]
            runtime_state = (
                runtime_assignment.get(cid, x["base_state"])
                if x["base_state"] == "ELIGIBLE"
                else x["base_state"]
            )

            old = c.execute(
                """
                SELECT runtime_state,reactivation_count
                FROM execution_regime_memory_v1
                WHERE candidate_id=%s
                """,
                (cid,),
            ).fetchone()
            old_state = old["runtime_state"] if old else None
            reactivations = int((old or {}).get("reactivation_count") or 0)
            if old_state == "DORMANT" and runtime_state in (
                "ACTIVE_PRIMARY",
                "ACTIVE_STANDBY",
                "ELIGIBLE",
            ):
                reactivations += 1

            c.execute(
                """
                INSERT INTO execution_regime_memory_v1(
                    candidate_id,family_key,quality_status,runtime_state,market_match,
                    context_1h_n,context_6h_n,context_6h_share,reason,
                    last_matched_at,last_unmatched_at,last_activated_at,last_dormant_at,
                    reactivation_count,live_feedback,vst_feedback,updated_at
                )
                VALUES(
                    %s,%s,%s,%s,%s,%s,%s,%s,%s,
                    CASE WHEN %s THEN now() ELSE NULL END,
                    CASE WHEN %s THEN NULL ELSE now() END,
                    CASE WHEN %s IN ('ACTIVE_PRIMARY','ACTIVE_STANDBY') THEN now() ELSE NULL END,
                    CASE WHEN %s='DORMANT' THEN now() ELSE NULL END,
                    %s,%s::jsonb,%s::jsonb,now()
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
                    reactivation_count=excluded.reactivation_count,
                    live_feedback=excluded.live_feedback,
                    vst_feedback=excluded.vst_feedback,
                    updated_at=now()
                """,
                (
                    cid,
                    row["family_key"],
                    row["status"],
                    runtime_state,
                    x["match"],
                    x["s1"]["n"],
                    x["s6"]["n"],
                    x["s6"]["share"],
                    x["reason"],
                    x["match"],
                    x["match"],
                    runtime_state,
                    runtime_state,
                    reactivations,
                    json.dumps(x["live_fb"], separators=(",", ":")),
                    json.dumps(x["vst_fb"], separators=(",", ":")),
                ),
            )

            # Actual bad LIVE feedback may demote LIVE_CANDIDATE back to PASS,
            # but never deletes or retires the core.
            live_h = feedback_health(x["live_fb"])
            if (
                row["status"] == "EXEC_LIVE_CANDIDATE"
                and live_h["enough"]
                and not live_h["healthy"]
            ):
                c.execute(
                    """
                    UPDATE execution_discovery_v1_candidates
                    SET status='EXEC_PASS',updated_at=now()
                    WHERE candidate_id=%s
                    """,
                    (cid,),
                )


def run_discovery(c):
    result = _previous_run_discovery(c)
    init_v5_tables(c)
    update_memory(c)

    counts = c.execute(
        """
        SELECT runtime_state,count(*)::int n
        FROM execution_regime_memory_v1
        GROUP BY runtime_state
        ORDER BY runtime_state
        """
    ).fetchall()

    result["v5_regime_memory"] = {
        "mode": MODE,
        "states": counts,
        "auto_retire": False,
        "dormant_keeps_history": True,
        "reactivation_enabled": True,
        "live_feedback_isolated_from_shadow_training": True,
    }
    with base.STATUS_LOCK:
        base.STATUS["last_discovery"] = result
        base.STATUS["regime_memory"] = result["v5_regime_memory"]

    print(
        "EXEC_V5_MEMORY_UPDATED "
        + json.dumps(result["v5_regime_memory"], default=str, separators=(",", ":")),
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
        "EXEC_V5_REGIME_MEMORY_OK "
        + json.dumps(
            {
                "mode": MODE,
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
