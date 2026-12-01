import sys
from datetime import datetime, timezone

import core_discovery_v2_learning_launcher as base

MODE = "CORE_V2_HARDENED_LOGGED_CACHE"


def _reset_meta(ns, c, reason):
    meta = {
        "schema": base.CACHE_SCHEMA,
        "return_model": base.RETURN_MODEL,
        "last_event_id": "",
        "initial_complete": False,
        "rebuild_reason": reason,
        "updated_at": datetime.now(timezone.utc).isoformat(),
    }
    base._set_meta(ns, c, meta)
    return meta


def cache_consistency_guard(ns, c):
    base._init_cache(ns, c)
    meta = dict(base._get_meta(ns, c) or {})
    last_id = str(meta.get("last_event_id") or "")

    if last_id:
        exists = bool(
            ns["read"](
                c,
                "select exists(select 1 from core_discovery_v2_flat where event_id=%s)",
                (last_id,),
            ).fetchone()[0]
        )
        if not exists:
            print("V2_CACHE_GUARD_REBUILD reason=LAST_ID_MISSING", flush=True)
            ns["write"](c, "truncate core_discovery_v2_flat")
            return _reset_meta(ns, c, "LAST_ID_MISSING")

    if meta.get("initial_complete"):
        cached = int(
            ns["read"](
                c, "select count(distinct event_id)::bigint from core_discovery_v2_flat"
            ).fetchone()[0]
            or 0
        )
        source = int(
            ns["read"](
                c,
                "select count(*)::bigint from market_research_v8_outcomes where event_type<>'NORMAL_CONTROL'",
            ).fetchone()[0]
            or 0
        )
        if cached == 0 or cached > source:
            print(
                f"V2_CACHE_GUARD_REBUILD reason=COUNT_MISMATCH cached={cached} source={source}",
                flush=True,
            )
            ns["write"](c, "truncate core_discovery_v2_flat")
            return _reset_meta(ns, c, "COUNT_MISMATCH")

    print(
        "V2_CACHE_GUARD_OK "
        f"last_event_id={last_id or 'EMPTY'} initial_complete={bool(meta.get('initial_complete'))}",
        flush=True,
    )
    return meta


def ensure_logged(ns, c):
    row = ns["read"](
        c, "select relpersistence from pg_class where relname='core_discovery_v2_flat'"
    ).fetchone()
    persistence = row[0] if row else None
    if persistence == "u":
        print("V2_CACHE_SET_LOGGED_START", flush=True)
        ns["write"](c, "alter table core_discovery_v2_flat set logged")
        print("V2_CACHE_SET_LOGGED_DONE", flush=True)
    else:
        print(f"V2_CACHE_LOGGED_OK persistence={persistence}", flush=True)


def check():
    path, ns = base._load_ns()
    print(
        f"CORE_V2_HARDENED_CHECK_OK mode={MODE} return_model={base.RETURN_MODEL} base={path}",
        flush=True,
    )


def run():
    path, ns = base._load_ns()
    print(
        f"CORE_V2_HARDENED_PATCH_OK mode={MODE} return_model={base.RETURN_MODEL}",
        flush=True,
    )
    base._install_fast_learning(ns)

    with ns["conn"]() as c:
        cache_consistency_guard(ns, c)
        cache = base._sync_cache(ns, c)
        if not cache.get("initial_complete"):
            raise RuntimeError("V2_CACHE_NOT_COMPLETE")
        # Convert only after the initial backfill is complete, so normal runs are durable.
        ensure_logged(ns, c)

    # Reuse the existing Core lifecycle: candidate discovery, Holdout, Forward,
    # ACTIVE/STANDBY ranking, and no-order safety guards.
    ns["main"]()


if __name__ == "__main__":
    mode = sys.argv[1].strip().lower() if len(sys.argv) > 1 else "check"
    if mode == "check":
        check()
    elif mode == "core":
        run()
    else:
        raise SystemExit("usage: python core_discovery_v2_hardened_launcher.py [check|core]")
