from __future__ import annotations

import hashlib
import json
import math
import os
import time

import execution_learning_v1 as base

MODE = "EXEC_SIDE_EVENT_V4C_LIVE_READY_ALIGNED"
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
LIVE_EVIDENCE_SOURCE = os.getenv("EXEC_V4_LIVE_EVIDENCE_SOURCE", "GENERIC_LIVE_SHADOW")
LIVE_MAX_CAPTURE_DELAY_MS = int(os.getenv("EXEC_V4_LIVE_MAX_CAPTURE_DELAY_MS", "20000"))

# Headroom for 240m policies. The previous 3000 cap was close to saturation.
base.MAX_OPEN_SIGNALS = int(os.getenv("EXEC_MAX_OPEN_SIGNALS", "6000"))
# Better TP/SL observation granularity without materially changing discovery logic.
base.PRICE_POLL_SECONDS = float(os.getenv("EXEC_PRICE_POLL_SECONDS", "10"))

_original_candidate_from_row = base.candidate_from_row
_original_run_discovery = None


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
    params = [LIVE_EVIDENCE_SOURCE, LIVE_MAX_CAPTURE_DELAY_MS, RECENT_HOURS, row["event_type"], row["side"], row["policy_id"]]
    conds = [
        "net_pct IS NOT NULL",
        "source=%s",
        "capture_delay_ms IS NOT NULL",
        "capture_delay_ms<=%s",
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



def aligned_base_run_discovery(c):
    """Base discovery, but only on source-pure, execution-aligned evidence."""
    run_id = "EXECDISC-" + hashlib.sha1(f"{time.time_ns()}".encode()).hexdigest()[:12].upper()
    started = base.now_utc()
    errors = []

    src = c.execute(
        """
        SELECT count(*)::int n,min(signal_at) lo,max(signal_at) hi
        FROM execution_learning_v1_outcomes
        WHERE net_pct IS NOT NULL
          AND source=%s
          AND capture_delay_ms IS NOT NULL
          AND capture_delay_ms<=%s
        """,
        (LIVE_EVIDENCE_SOURCE, LIVE_MAX_CAPTURE_DELAY_MS),
    ).fetchone()

    n = int(src["n"] or 0)
    lo = src["lo"]
    hi = src["hi"]

    cfg = {
        "mode": "EXECUTION_AWARE_ALIGNED_NO_ORDERS",
        "train_frac": base.TRAIN_FRAC,
        "min_train": base.MIN_TRAIN,
        "min_oos": base.MIN_OOS,
        "min_train_avg": base.MIN_TRAIN_AVG,
        "min_oos_avg": base.MIN_OOS_AVG,
        "min_train_pf": base.MIN_TRAIN_PF,
        "min_oos_pf": base.MIN_OOS_PF,
        "live_n": base.LIVE_N,
        "live_min_span_h": base.LIVE_MIN_SPAN_H,
        "policies": list(base.POLICIES),
        "groups": [g for g, _ in base.GROUPS],
        "evidence_source": LIVE_EVIDENCE_SOURCE,
        "max_capture_delay_ms": LIVE_MAX_CAPTURE_DELAY_MS,
    }

    if not lo or not hi or n < 20:
        c.execute(
            """
            INSERT INTO execution_discovery_v1_runs(
                run_id,started_at,finished_at,source_n,source_min_at,source_max_at,config
            )
            VALUES(%s,%s,now(),%s,%s,%s,%s::jsonb)
            """,
            (run_id, started, n, lo, hi, json.dumps(cfg, separators=(",", ":"))),
        )
        result = {"run_id": run_id, "source_n": n, "state": "INSUFFICIENT_DATA"}
        with base.STATUS_LOCK:
            base.STATUS["last_discovery_at"] = base.iso()
            base.STATUS["last_discovery"] = result
        return result

    split = lo + (hi - lo) * base.TRAIN_FRAC

    c.execute(
        """
        INSERT INTO execution_discovery_v1_runs(
            run_id,started_at,source_n,source_min_at,source_max_at,split_at,config
        )
        VALUES(%s,%s,%s,%s,%s,%s,%s::jsonb)
        """,
        (run_id, started, n, lo, hi, split, json.dumps(cfg, separators=(",", ":"))),
    )

    candidates = []
    evaluated = 0

    for specificity, dims in base.GROUPS:
        try:
            dim_select = ",".join(
                [f"split_part(pattern_key,'|',{base.DIMENSIONS[d]}) AS {d}" for d in dims]
            )
            dim_names = ",".join(dims)
            prefix = (dim_select + ",") if dim_select else ""
            group_dims = ("," + dim_names) if dim_names else ""

            sql = f"""
                WITH x AS(
                    SELECT event_type,side,policy_id,signal_at,net_pct,{prefix}
                           CASE WHEN signal_at<=%s THEN 'train' ELSE 'oos' END bucket
                    FROM execution_learning_v1_outcomes
                    WHERE net_pct IS NOT NULL
                      AND source=%s
                      AND capture_delay_ms IS NOT NULL
                      AND capture_delay_ms<=%s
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
            rows = c.execute(
                sql,
                (
                    split,
                    LIVE_EVIDENCE_SOURCE,
                    LIVE_MAX_CAPTURE_DELAY_MS,
                    base.CLIP,
                    base.CLIP,
                    base.CLIP,
                    base.CLIP,
                ),
            ).fetchall()

            evaluated += len(rows)

            for row in rows:
                cand = candidate_from_row(row, specificity, dims)
                if cand["metrics"]["combined"]["n"] >= 8:
                    candidates.append(cand)

        except Exception as exc:
            errors.append({
                "group": specificity,
                "error": f"{type(exc).__name__}:{str(exc)[:300]}",
            })

    for x in candidates:
        c.execute(
            """
            INSERT INTO execution_discovery_v1_candidates(
                candidate_id,family_key,specificity,event_type,side,policy_id,
                rule,metrics,status,last_run_id
            )
            VALUES(%s,%s,%s,%s,%s,%s,%s::jsonb,%s::jsonb,%s,%s)
            ON CONFLICT(candidate_id) DO UPDATE SET
                family_key=excluded.family_key,
                specificity=excluded.specificity,
                event_type=excluded.event_type,
                side=excluded.side,
                policy_id=excluded.policy_id,
                rule=excluded.rule,
                metrics=excluded.metrics,
                status=excluded.status,
                last_seen_at=now(),
                last_run_id=excluded.last_run_id,
                updated_at=now()
            """,
            (
                x["candidate_id"],
                x["family_key"],
                x["specificity"],
                x["event_type"],
                x["side"],
                x["policy_id"],
                json.dumps(x["rule"], separators=(",", ":")),
                json.dumps(x["metrics"], separators=(",", ":")),
                x["status"],
                run_id,
            ),
        )
        c.execute(
            """
            INSERT INTO execution_discovery_v1_history(
                run_id,candidate_id,status,rule,metrics
            )
            VALUES(%s,%s,%s,%s::jsonb,%s::jsonb)
            ON CONFLICT(run_id,candidate_id) DO NOTHING
            """,
            (
                run_id,
                x["candidate_id"],
                x["status"],
                json.dumps(x["rule"], separators=(",", ":")),
                json.dumps(x["metrics"], separators=(",", ":")),
            ),
        )

    # Fail closed when the aligned evidence universe no longer retains an old PASS/LIVE.
    # History is preserved; only the current qualification state is downgraded.
    c.execute(
        """
        UPDATE execution_discovery_v1_candidates
        SET status=CASE
                WHEN COALESCE((metrics->'combined'->>'n')::int,0)>=30
                THEN 'EXEC_COLLECTING'
                ELSE 'EXEC_WATCH'
            END,
            family_rank=NULL,
            exec_role=NULL,
            updated_at=now()
        WHERE status IN ('EXEC_PASS','EXEC_LIVE_CANDIDATE')
          AND last_run_id<>%s
        """,
        (run_id,),
    )

    # Base ranking is overwritten by V4C PASS-first ranking immediately after this.
    families = sorted({x["family_key"] for x in candidates})
    for family in families:
        fam = sorted(
            [x for x in candidates if x["family_key"] == family],
            key=lambda z: z["score"],
            reverse=True,
        )
        c.execute(
            """
            UPDATE execution_discovery_v1_candidates
            SET family_rank=NULL,exec_role=NULL
            WHERE family_key=%s
            """,
            (family,),
        )
        for idx, x in enumerate(fam[: 1 + base.FAMILY_STANDBY], 1):
            role = (
                "PRIMARY"
                if idx == 1 and x["status"] in ("EXEC_PASS", "EXEC_LIVE_CANDIDATE")
                else (
                    "STANDBY"
                    if x["status"] in ("EXEC_PASS", "EXEC_LIVE_CANDIDATE")
                    else "RECHECK"
                )
            )
            c.execute(
                """
                UPDATE execution_discovery_v1_candidates
                SET family_rank=%s,exec_role=%s
                WHERE candidate_id=%s
                """,
                (idx, role, x["candidate_id"]),
            )

    passed = sum(
        1 for x in candidates if x["status"] in ("EXEC_PASS", "EXEC_LIVE_CANDIDATE")
    )

    c.execute(
        """
        UPDATE execution_discovery_v1_runs
        SET finished_at=now(),evaluated=%s,passed=%s,errors=%s::jsonb
        WHERE run_id=%s
        """,
        (
            evaluated,
            passed,
            json.dumps(errors, separators=(",", ":")),
            run_id,
        ),
    )

    result = {
        "run_id": run_id,
        "source_n": n,
        "split_at": split.isoformat(),
        "evaluated": evaluated,
        "retained": len(candidates),
        "passed": passed,
        "live_candidates": sum(
            1 for x in candidates if x["status"] == "EXEC_LIVE_CANDIDATE"
        ),
        "errors": errors[:10],
    }

    with base.STATUS_LOCK:
        base.STATUS["last_discovery_at"] = base.iso()
        base.STATUS["last_discovery"] = result

    print(
        "EXEC_DISCOVERY_ALIGNED_DONE "
        + json.dumps(result, separators=(",", ":")),
        flush=True,
    )
    return result


_original_run_discovery = aligned_base_run_discovery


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
        "live_evidence_source": LIVE_EVIDENCE_SOURCE,
        "live_max_capture_delay_ms": LIVE_MAX_CAPTURE_DELAY_MS,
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
    print("EXEC_V4C_DISCOVERY_READY " + json.dumps(result, separators=(",", ":")), flush=True)
    return result


base.candidate_from_row = candidate_from_row
base.run_discovery = run_discovery
base.STATUS["family_schema"] = MODE
base.STATUS["family_mode"] = FAMILY_MODE
base.STATUS["robust_pass_gate"] = ROBUST_GATE
base.STATUS["max_open_signals"] = base.MAX_OPEN_SIGNALS
base.STATUS["price_poll_seconds"] = base.PRICE_POLL_SECONDS
base.STATUS["live_evidence_source"] = LIVE_EVIDENCE_SOURCE
base.STATUS["live_max_capture_delay_ms"] = LIVE_MAX_CAPTURE_DELAY_MS


def main():
    print(
        "EXEC_V4C_PATCH_OK "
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
                "live_evidence_source": LIVE_EVIDENCE_SOURCE,
                "live_max_capture_delay_ms": LIVE_MAX_CAPTURE_DELAY_MS,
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
