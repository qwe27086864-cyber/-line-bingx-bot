from __future__ import annotations

import json
import math
import os

import execution_learning_v1 as base

MODE = "EXEC_SIDE_EVENT_V4_LIVE_READY"
FAMILY_MODE = "GLOBAL_PASS_FIRST_DIVERSE"
ROBUST_GATE = "TRAIN_OOS_COMBINED_GT_0"

LIVE_MIN_N = int(os.getenv("EXEC_V4_LIVE_MIN_N", "200"))
LIVE_MIN_SPAN_H = float(os.getenv("EXEC_V4_LIVE_MIN_SPAN_H", "168"))
LIVE_MIN_PF = float(os.getenv("EXEC_V4_LIVE_MIN_PF", "1.25"))
LIVE_MIN_ROBUST = float(os.getenv("EXEC_V4_LIVE_MIN_ROBUST", "0.08"))
LIVE_MIN_OOS_N = int(os.getenv("EXEC_V4_LIVE_MIN_OOS_N", "50"))
LIVE_MIN_OOS_PF = float(os.getenv("EXEC_V4_LIVE_MIN_OOS_PF", "1.20"))
LIVE_MIN_OOS_ROBUST = float(os.getenv("EXEC_V4_LIVE_MIN_OOS_ROBUST", "0.08"))

RECENT_HOURS = int(os.getenv("EXEC_V4_RECENT_HOURS", "48"))
RECENT_MIN_N = int(os.getenv("EXEC_V4_RECENT_MIN_N", "20"))
RECENT_MIN_PF = float(os.getenv("EXEC_V4_RECENT_MIN_PF", "1.05"))
RECENT_MIN_ROBUST = float(os.getenv("EXEC_V4_RECENT_MIN_ROBUST", "0.0"))

# Headroom for 240m policies. The previous 3000 cap was close to saturation.
base.MAX_OPEN_SIGNALS = int(os.getenv("EXEC_MAX_OPEN_SIGNALS", "6000"))
# Better TP/SL observation granularity without materially changing discovery logic.
base.PRICE_POLL_SECONDS = float(os.getenv("EXEC_PRICE_POLL_SECONDS", "10"))

_original_candidate_from_row = base.candidate_from_row
_original_run_discovery = base.run_discovery


def pf(gp, gl):
    gp = float(gp or 0)
    gl = float(gl or 0)
    if gl <= 0:
        return 99.0 if gp > 0 else 0.0
    return gp / gl


def protected_policy(policy_id):
    cfg = base.POLICIES.get(policy_id) or {}
    return cfg.get("tp") is not None and cfg.get("sl") is not None


def candidate_from_row(row, specificity, dims):
    """Add FLAT split + robust PASS gate. LIVE promotion is handled post-discovery."""
    candidate = _original_candidate_from_row(row, specificity, dims)
    rule = candidate.get("rule") or {}
    metrics = candidate.get("metrics") or {}

    if str(rule.get("trend") or "").upper() == "FLAT":
        candidate["family_key"] = (
            f"FLAT|{candidate.get('side')}|{candidate.get('event_type')}"
        )

    train_robust = float(((metrics.get("train") or {}).get("robust_avg_net_pct")) or 0.0)
    oos_robust = float(((metrics.get("oos") or {}).get("robust_avg_net_pct")) or 0.0)
    combined_robust = float(((metrics.get("combined") or {}).get("robust_avg_net_pct")) or 0.0)

    reasons = list(metrics.get("gate_reasons") or [])
    robust_reasons = []
    if train_robust <= 0:
        robust_reasons.append("TRAIN_ROBUST")
    if oos_robust <= 0:
        robust_reasons.append("OOS_ROBUST")
    if combined_robust <= 0:
        robust_reasons.append("COMBINED_ROBUST")

    for reason in robust_reasons:
        if reason not in reasons:
            reasons.append(reason)

    metrics["gate_reasons"] = reasons
    metrics["gate_pass"] = not reasons
    metrics["robust_gate"] = {
        "required": True,
        "train_gt": 0.0,
        "oos_gt": 0.0,
        "combined_gt": 0.0,
        "passed": not robust_reasons,
    }

    if candidate.get("status") == "EXEC_LIVE_CANDIDATE":
        candidate["status"] = "EXEC_PASS"

    if robust_reasons and candidate.get("status") == "EXEC_PASS":
        n = int(((metrics.get("combined") or {}).get("n")) or 0)
        candidate["status"] = "EXEC_COLLECTING" if n >= 30 else "EXEC_WATCH"

    candidate["metrics"] = metrics
    return candidate


def recent_metrics(c, row):
    rule = row["rule"] or {}
    params = [RECENT_HOURS, row["event_type"], row["side"], row["policy_id"]]
    conds = [
        "net_pct IS NOT NULL",
        "signal_at >= now()-(%s * interval '1 hour')",
        "event_type=%s",
        "side=%s",
        "policy_id=%s",
    ]
    for dim, pos in base.DIMENSIONS.items():
        if dim in rule:
            conds.append(f"split_part(pattern_key,'|',{int(pos)})=%s")
            params.append(str(rule[dim]))

    sql = f"""
        SELECT count(*)::int n,
               avg(net_pct) avg_net,
               avg(greatest(-%s,least(%s,net_pct))) robust,
               sum(net_pct) FILTER(WHERE net_pct>0) gp,
               abs(sum(net_pct) FILTER(WHERE net_pct<0)) gl,
               percentile_cont(.95) WITHIN GROUP(ORDER BY capture_delay_ms) p95_delay_ms,
               percentile_cont(.95) WITHIN GROUP(ORDER BY entry_spread_pct) p95_spread_pct
        FROM execution_learning_v1_outcomes
        WHERE {" AND ".join(conds)}
    """
    qparams = [base.CLIP, base.CLIP] + params
    x = c.execute(sql, qparams).fetchone()
    return {
        "hours": RECENT_HOURS,
        "n": int(x["n"] or 0),
        "avg_net_pct": float(x["avg_net"] or 0),
        "robust_avg_net_pct": float(x["robust"] or 0),
        "pf": pf(x["gp"], x["gl"]),
        "p95_delay_ms": float(x["p95_delay_ms"] or 0),
        "p95_spread_pct": float(x["p95_spread_pct"] or 0),
    }


def promote_live(c, run_id):
    # Fail closed on stale LIVE rows not seen in this discovery.
    c.execute(
        """
        UPDATE execution_discovery_v1_candidates
        SET status='EXEC_PASS',family_rank=NULL,exec_role=NULL,updated_at=now()
        WHERE status='EXEC_LIVE_CANDIDATE' AND last_run_id<>%s
        """,
        (run_id,),
    )

    rows = c.execute(
        """
        SELECT candidate_id,family_key,event_type,side,policy_id,rule,metrics,status,last_run_id
        FROM execution_discovery_v1_candidates
        WHERE last_run_id=%s AND status='EXEC_PASS'
        """,
        (run_id,),
    ).fetchall()

    live_n = 0
    for row in rows:
        m = row["metrics"] or {}
        combined = m.get("combined") or {}
        oos = m.get("oos") or {}
        recent = recent_metrics(c, row)

        reasons = []
        if not protected_policy(row["policy_id"]):
            reasons.append("POLICY_NO_HARD_TP_SL")
        if int(combined.get("n") or 0) < LIVE_MIN_N:
            reasons.append("LIVE_N")
        if float(m.get("observed_hours") or 0) < LIVE_MIN_SPAN_H:
            reasons.append("LIVE_SPAN")
        if float(combined.get("pf") or 0) < LIVE_MIN_PF:
            reasons.append("LIVE_PF")
        if float(combined.get("robust_avg_net_pct") or 0) < LIVE_MIN_ROBUST:
            reasons.append("LIVE_ROBUST")
        if int(oos.get("n") or 0) < LIVE_MIN_OOS_N:
            reasons.append("LIVE_OOS_N")
        if float(oos.get("pf") or 0) < LIVE_MIN_OOS_PF:
            reasons.append("LIVE_OOS_PF")
        if float(oos.get("robust_avg_net_pct") or 0) < LIVE_MIN_OOS_ROBUST:
            reasons.append("LIVE_OOS_ROBUST")
        if recent["n"] < RECENT_MIN_N:
            reasons.append("RECENT_N")
        if recent["pf"] < RECENT_MIN_PF:
            reasons.append("RECENT_PF")
        if recent["robust_avg_net_pct"] <= RECENT_MIN_ROBUST:
            reasons.append("RECENT_ROBUST")
        if recent["avg_net_pct"] <= 0:
            reasons.append("RECENT_AVG")

        m["live_gate"] = {
            "passed": not reasons,
            "reasons": reasons,
            "protected_policy_required": True,
            "min_n": LIVE_MIN_N,
            "min_span_h": LIVE_MIN_SPAN_H,
            "min_pf": LIVE_MIN_PF,
            "min_robust": LIVE_MIN_ROBUST,
            "min_oos_n": LIVE_MIN_OOS_N,
            "min_oos_pf": LIVE_MIN_OOS_PF,
            "min_oos_robust": LIVE_MIN_OOS_ROBUST,
            "recent": recent,
            "recent_min_n": RECENT_MIN_N,
            "recent_min_pf": RECENT_MIN_PF,
            "recent_min_robust": RECENT_MIN_ROBUST,
        }
        status = "EXEC_LIVE_CANDIDATE" if not reasons else "EXEC_PASS"
        if status == "EXEC_LIVE_CANDIDATE":
            live_n += 1

        c.execute(
            """
            UPDATE execution_discovery_v1_candidates
            SET status=%s,metrics=%s::jsonb,updated_at=now()
            WHERE candidate_id=%s
            """,
            (status, json.dumps(m, separators=(",", ":")), row["candidate_id"]),
        )
        c.execute(
            """
            UPDATE execution_discovery_v1_history
            SET status=%s,metrics=%s::jsonb
            WHERE run_id=%s AND candidate_id=%s
            """,
            (status, json.dumps(m, separators=(",", ":")), run_id, row["candidate_id"]),
        )
    return live_n


def rule_fingerprint(rule):
    return json.dumps(rule or {}, sort_keys=True, separators=(",", ":"))


def rerank_all_families(c):
    """PASS-first globally; role slots prefer distinct entry rules, not exit-policy clones."""
    families = [
        r["family_key"]
        for r in c.execute(
            "SELECT DISTINCT family_key FROM execution_discovery_v1_candidates ORDER BY family_key"
        ).fetchall()
    ]

    slots = 1 + base.FAMILY_STANDBY
    for family in families:
        rows = c.execute(
            """
            SELECT candidate_id,status,rule,
                   COALESCE((metrics->>'score')::double precision,-1e99) score
            FROM execution_discovery_v1_candidates
            WHERE family_key=%s
            ORDER BY
              CASE status
                WHEN 'EXEC_LIVE_CANDIDATE' THEN 0
                WHEN 'EXEC_PASS' THEN 1
                WHEN 'EXEC_COLLECTING' THEN 2
                ELSE 3
              END,
              COALESCE((metrics->>'score')::double precision,-1e99) DESC,
              candidate_id
            """,
            (family,),
        ).fetchall()

        c.execute(
            """
            UPDATE execution_discovery_v1_candidates
            SET family_rank=NULL,exec_role=NULL
            WHERE family_key=%s
            """,
            (family,),
        )

        qualified = [r for r in rows if r["status"] in ("EXEC_PASS", "EXEC_LIVE_CANDIDATE")]
        selected = []
        seen = set()

        for r in qualified:
            fp = rule_fingerprint(r["rule"])
            if fp in seen:
                continue
            seen.add(fp)
            selected.append(r)
            if len(selected) >= slots:
                break

        if len(selected) < slots:
            for r in rows:
                if r["candidate_id"] in {x["candidate_id"] for x in selected}:
                    continue
                if r["status"] in ("EXEC_PASS", "EXEC_LIVE_CANDIDATE"):
                    continue
                fp = rule_fingerprint(r["rule"])
                if fp in seen:
                    continue
                seen.add(fp)
                selected.append(r)
                if len(selected) >= slots:
                    break

        for idx, r in enumerate(selected, 1):
            if r["status"] in ("EXEC_PASS", "EXEC_LIVE_CANDIDATE"):
                role = "PRIMARY" if idx == 1 else "STANDBY"
            else:
                role = "RECHECK"
            c.execute(
                """
                UPDATE execution_discovery_v1_candidates
                SET family_rank=%s,exec_role=%s,updated_at=now()
                WHERE candidate_id=%s
                """,
                (idx, role, r["candidate_id"]),
            )

        selected_fps = {
            rule_fingerprint(r["rule"])
            for r in selected
            if r["status"] in ("EXEC_PASS", "EXEC_LIVE_CANDIDATE")
        }
        for r in qualified:
            if r["candidate_id"] in {x["candidate_id"] for x in selected}:
                continue
            if rule_fingerprint(r["rule"]) in selected_fps:
                c.execute(
                    """
                    UPDATE execution_discovery_v1_candidates
                    SET exec_role='VARIANT',family_rank=NULL,updated_at=now()
                    WHERE candidate_id=%s
                    """,
                    (r["candidate_id"],),
                )


def run_discovery(c):
    result = _original_run_discovery(c)
    run_id = result.get("run_id")
    if not run_id:
        return result

    live_n = promote_live(c, run_id)
    rerank_all_families(c)

    extra_cfg = {
        "family_schema": MODE,
        "family_mode": FAMILY_MODE,
        "robust_pass_gate": ROBUST_GATE,
        "live_policy_requires_tp_sl": True,
        "live_min_n": LIVE_MIN_N,
        "live_min_span_h": LIVE_MIN_SPAN_H,
        "live_min_pf": LIVE_MIN_PF,
        "live_min_robust": LIVE_MIN_ROBUST,
        "live_min_oos_n": LIVE_MIN_OOS_N,
        "live_min_oos_pf": LIVE_MIN_OOS_PF,
        "live_min_oos_robust": LIVE_MIN_OOS_ROBUST,
        "recent_hours": RECENT_HOURS,
        "recent_min_n": RECENT_MIN_N,
        "recent_min_pf": RECENT_MIN_PF,
        "recent_min_robust": RECENT_MIN_ROBUST,
        "max_open_signals": base.MAX_OPEN_SIGNALS,
        "price_poll_seconds": base.PRICE_POLL_SECONDS,
        "no_orders": True,
    }
    c.execute(
        """
        UPDATE execution_discovery_v1_runs
        SET config=config || %s::jsonb
        WHERE run_id=%s
        """,
        (json.dumps(extra_cfg, separators=(",", ":")), run_id),
    )

    result["live_candidates"] = live_n
    result["v4"] = extra_cfg
    with base.STATUS_LOCK:
        base.STATUS["last_discovery"] = result
    print("EXEC_V4_DISCOVERY_READY " + json.dumps(result, separators=(",", ":")), flush=True)
    return result


base.candidate_from_row = candidate_from_row
base.run_discovery = run_discovery
base.STATUS["family_schema"] = MODE
base.STATUS["family_mode"] = FAMILY_MODE
base.STATUS["robust_pass_gate"] = ROBUST_GATE
base.STATUS["max_open_signals"] = base.MAX_OPEN_SIGNALS
base.STATUS["price_poll_seconds"] = base.PRICE_POLL_SECONDS


def main():
    print(
        "EXEC_V4_PATCH_OK "
        + json.dumps(
            {
                "mode": MODE,
                "family_mode": FAMILY_MODE,
                "robust_pass_gate": ROBUST_GATE,
                "live_policy_requires_tp_sl": True,
                "live_min_n": LIVE_MIN_N,
                "live_min_span_h": LIVE_MIN_SPAN_H,
                "recent_hours": RECENT_HOURS,
                "max_open_signals": base.MAX_OPEN_SIGNALS,
                "price_poll_seconds": base.PRICE_POLL_SECONDS,
                "no_orders": True,
                "core_family_state_untouched": True,
                "entry_exit_logic_untouched": True,
            },
            separators=(",", ":"),
        ),
        flush=True,
    )
    base.main()


if __name__ == "__main__":
    main()
