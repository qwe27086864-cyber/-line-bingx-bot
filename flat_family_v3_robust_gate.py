from __future__ import annotations

import json

import execution_learning_v1 as base

MODE = "EXEC_SIDE_EVENT_V3_ROBUST_GATE_FLAT_SPLIT"
FLAT_FAMILY_MODE = "INDEPENDENT_EXECUTION_RANKING_PASS_FIRST"
ROBUST_GATE = "TRAIN_OOS_COMBINED_GT_0"

_original_candidate_from_row = base.candidate_from_row
_original_run_discovery = base.run_discovery


def candidate_from_row(row, specificity, dims):
    """Reuse base execution candidate logic, then add robust-positive PASS gating."""
    candidate = _original_candidate_from_row(row, specificity, dims)
    rule = candidate.get("rule") or {}
    metrics = candidate.get("metrics") or {}

    # Keep explicit FLAT candidates in their own execution-only family namespace.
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

    # Only change qualification status. Never modify metrics, entries, exits,
    # policies, outcomes, Core Discovery state, or any live-trading setting.
    if robust_reasons and candidate.get("status") in ("EXEC_PASS", "EXEC_LIVE_CANDIDATE"):
        n = int(((metrics.get("combined") or {}).get("n")) or 0)
        candidate["status"] = "EXEC_COLLECTING" if n >= 30 else "EXEC_WATCH"

    candidate["metrics"] = metrics
    return candidate


def rerank_flat_families(c):
    """Rank only FLAT families, prioritizing validated PASS/LIVE candidates."""
    families = [
        r["family_key"]
        for r in c.execute(
            """
            SELECT DISTINCT family_key
            FROM execution_discovery_v1_candidates
            WHERE family_key LIKE 'FLAT|%'
            ORDER BY family_key
            """
        ).fetchall()
    ]

    for family in families:
        rows = c.execute(
            """
            SELECT candidate_id,status,
                   COALESCE((metrics->>'score')::double precision, -1e99) AS score
            FROM execution_discovery_v1_candidates
            WHERE family_key=%s
            ORDER BY
              CASE status
                WHEN 'EXEC_LIVE_CANDIDATE' THEN 0
                WHEN 'EXEC_PASS' THEN 1
                ELSE 2
              END,
              COALESCE((metrics->>'score')::double precision, -1e99) DESC,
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

        for idx, row in enumerate(rows[: 1 + base.FAMILY_STANDBY], 1):
            status = row["status"]
            if idx == 1 and status in ("EXEC_PASS", "EXEC_LIVE_CANDIDATE"):
                role = "PRIMARY"
            elif status in ("EXEC_PASS", "EXEC_LIVE_CANDIDATE"):
                role = "STANDBY"
            else:
                role = "RECHECK"

            c.execute(
                """
                UPDATE execution_discovery_v1_candidates
                SET family_rank=%s,exec_role=%s,updated_at=now()
                WHERE candidate_id=%s
                """,
                (idx, role, row["candidate_id"]),
            )


def run_discovery(c):
    result = _original_run_discovery(c)
    rerank_flat_families(c)
    return result


# Patch only the execution-discovery namespace.
base.candidate_from_row = candidate_from_row
base.run_discovery = run_discovery

base.STATUS["family_schema"] = MODE
base.STATUS["flat_family_mode"] = FLAT_FAMILY_MODE
base.STATUS["robust_pass_gate"] = ROBUST_GATE


def migrate_existing_flat_family_labels():
    """Idempotent metadata-only migration inside execution_discovery_v1_candidates."""
    with base.conn() as c:
        base.init_db(c)

        row = c.execute(
            """
            WITH moved AS (
                UPDATE execution_discovery_v1_candidates
                SET family_key = 'FLAT|' || side || '|' || event_type,
                    family_rank = NULL,
                    exec_role = NULL,
                    updated_at = now()
                WHERE upper(coalesce(rule->>'trend','')) = 'FLAT'
                  AND family_key <> 'FLAT|' || side || '|' || event_type
                RETURNING candidate_id
            )
            SELECT count(*)::int AS n FROM moved
            """
        ).fetchone()

        moved = int((row or {}).get("n") or 0)
        rerank_flat_families(c)
        return moved


def main():
    moved = migrate_existing_flat_family_labels()

    print(
        "EXEC_ROBUST_GATE_PATCH_OK "
        + json.dumps(
            {
                "mode": MODE,
                "flat_family_mode": FLAT_FAMILY_MODE,
                "robust_pass_gate": ROBUST_GATE,
                "migrated_existing_candidates": moved,
                "pass_first_ranking": True,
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
