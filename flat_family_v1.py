from __future__ import annotations

import json

import execution_learning_v1 as base

MODE = "EXEC_SIDE_EVENT_V2_FLAT_SPLIT"
FLAT_FAMILY_MODE = "INDEPENDENT_EXECUTION_RANKING_ONLY"

_original_candidate_from_row = base.candidate_from_row


def candidate_from_row(row, specificity, dims):
    """Reuse existing candidate logic and split only explicit FLAT rules."""
    candidate = _original_candidate_from_row(row, specificity, dims)
    rule = candidate.get("rule") or {}

    if str(rule.get("trend") or "").upper() == "FLAT":
        candidate["family_key"] = (
            f"FLAT|{candidate.get('side')}|{candidate.get('event_type')}"
        )

    return candidate


# run_discovery() resolves candidate_from_row from execution_learning_v1 globals,
# so this changes only family grouping/ranking. Candidate IDs, metrics, gates,
# outcomes and original core_discovery family state remain untouched.
base.candidate_from_row = candidate_from_row

base.STATUS["family_schema"] = MODE
base.STATUS["flat_family_mode"] = FLAT_FAMILY_MODE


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

        return int((row or {}).get("n") or 0)


def main():
    moved = migrate_existing_flat_family_labels()

    print(
        "EXEC_FLAT_FAMILY_PATCH_OK "
        + json.dumps(
            {
                "mode": MODE,
                "flat_family_mode": FLAT_FAMILY_MODE,
                "migrated_existing_candidates": moved,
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
