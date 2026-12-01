import os
import sys
import time
import json
from datetime import datetime, timezone

import linear_notional_v2_launcher as v2

RETURN_MODEL = "LINEAR_NOTIONAL_V2"
CACHE_SCHEMA = "CORE_V2_FLAT_WIDE_V1"
ROOT = os.path.dirname(os.path.abspath(__file__))
BATCH = int(os.getenv("CORE_V2_CACHE_BATCH", "750"))
RECENT_HOURS = int(os.getenv("CORE_V2_RECENT_REFRESH_HOURS", "8"))

HORIZONS = (15, 30, 60, 120, 240)
ENTRIES = ("market","delay1","delay3","delay5","atr025","atr050","opposite","retest","wick25","wick50")

def _f(x, default=None):
    try:
        if x is None:
            return default
        return float(x)
    except Exception:
        return default

def _iso_to_dt(x, fallback):
    if not x:
        return fallback
    if isinstance(x, datetime):
        return x
    try:
        return datetime.fromisoformat(str(x).replace("Z", "+00:00"))
    except Exception:
        return fallback

def _normalize_metric(value, side, source_model, cost_pct):
    v = _f(value)
    if v is None:
        return None
    if side == "SHORT" and source_model != RETURN_MODEL:
        gross = v + cost_pct
        den = 100.0 + gross
        if den <= 0:
            return None
        return 100.0 * gross / den - cost_pct
    return v

def _payload_cost_pct(payload):
    cm = payload.get("cost_model") or {}
    feat = payload.get("features") or {}
    book = feat.get("book") or {}
    fee = _f(cm.get("fee_per_side_pct"), 0.05) or 0.05
    slip_sell = _f(book.get("slip_sell_100"), 0.0) or 0.0
    return 2.0 * fee + slip_sell

def _parse_outcome(row):
    event_id, finalized_at, event_type, pattern_key, payload = row
    payload = payload or {}
    pattern_key = pattern_key or ""
    parts = pattern_key.split("|")
    dims = [(parts[i] if len(parts) > i else "") for i in range(1, 7)]
    trend, volume, spread, regime, atr, session = dims
    signal_at = _iso_to_dt(payload.get("decision_time") or payload.get("time"), finalized_at)
    source_model = payload.get("return_model")
    cost_pct = _payload_cost_pct(payload)
    entries_meta = payload.get("entries") or {}
    follow = payload.get("follow") or {}
    out = []

    for entry in ENTRIES:
        meta = entries_meta.get(entry)
        if not isinstance(meta, dict):
            continue
        side = str(meta.get("side") or "").upper()
        if side not in ("LONG", "SHORT"):
            continue

        vals = []
        for h in HORIZONS:
            hs = follow.get(str(h)) or {}
            es = (hs.get("entries") or {}).get(entry) or {}
            filled = bool(es.get("filled"))
            net = _normalize_metric(es.get("net"), side, source_model, cost_pct) if filled else None
            mfe = _normalize_metric(es.get("mfe"), side, source_model, cost_pct) if filled else None
            mae = _normalize_metric(es.get("mae"), side, source_model, cost_pct) if filled else None
            vals.extend([filled, net, mfe, mae])

        out.append((
            event_id, finalized_at, signal_at, event_type, pattern_key,
            trend, volume, spread, regime, atr, session,
            entry, side, source_model, *vals
        ))
    return out

def _load_ns():
    path, src = v2.read_source("core_discovery_engine.py")
    patched = v2.patch_core(src)
    ns = {
        "__name__": "core_discovery_v2_module",
        "__file__": path,
        "__package__": None,
        "__cached__": None,
    }
    exec(compile(patched, path, "exec"), ns, ns)
    return path, ns

def _init_cache(ns, c):
    write = ns["write"]
    write(c, """create unlogged table if not exists core_discovery_v2_flat(
      event_id text not null,
      finalized_at timestamptz not null,
      signal_at timestamptz not null,
      event_type text not null,
      pattern_key text not null,
      trend text, volume text, spread text, regime text, atr text, session text,
      entry text not null,
      side text not null,
      source_return_model text,
      h15_filled boolean not null default false, h15_net double precision, h15_mfe double precision, h15_mae double precision,
      h30_filled boolean not null default false, h30_net double precision, h30_mfe double precision, h30_mae double precision,
      h60_filled boolean not null default false, h60_net double precision, h60_mfe double precision, h60_mae double precision,
      h120_filled boolean not null default false, h120_net double precision, h120_mfe double precision, h120_mae double precision,
      h240_filled boolean not null default false, h240_net double precision, h240_mfe double precision, h240_mae double precision,
      cached_at timestamptz not null default now(),
      primary key(event_id, entry)
    )""")
    write(c, """create table if not exists core_discovery_v2_cache_meta(
      key text primary key,
      value jsonb not null default '{}'::jsonb,
      updated_at timestamptz not null default now()
    )""")
    for sql in (
        "create index if not exists core_discovery_v2_flat_event_time_idx on core_discovery_v2_flat(event_type,finalized_at)",
        "create index if not exists core_discovery_v2_flat_entry_idx on core_discovery_v2_flat(event_type,entry,side,finalized_at)",
        "create index if not exists core_discovery_v2_flat_signal_idx on core_discovery_v2_flat(event_type,entry,side,signal_at)",
        "create index if not exists core_discovery_v2_flat_pattern_idx on core_discovery_v2_flat(pattern_key,entry,side,finalized_at)",
    ):
        write(c, sql)

def _get_meta(ns, c):
    row = ns["read"](c, "select value from core_discovery_v2_cache_meta where key='flat_v1'").fetchone()
    return (row[0] or {}) if row else {}

def _set_meta(ns, c, value):
    ns["write"](
        c,
        """insert into core_discovery_v2_cache_meta(key,value,updated_at)
           values('flat_v1',%s::jsonb,now())
           on conflict(key) do update set value=excluded.value,updated_at=now()""",
        (json.dumps(value, separators=(",", ":"), default=str),),
    )

def _copy_replace_batch(ns, c, source_rows):
    if not source_rows:
        return 0
    flat_rows = []
    event_ids = []
    for r in source_rows:
        event_ids.append(r[0])
        flat_rows.extend(_parse_outcome(r))

    with c.transaction():
        ns["write"](c, "delete from core_discovery_v2_flat where event_id=any(%s)", (event_ids,))
        if flat_rows:
            cols = """event_id,finalized_at,signal_at,event_type,pattern_key,
                      trend,volume,spread,regime,atr,session,entry,side,source_return_model,
                      h15_filled,h15_net,h15_mfe,h15_mae,
                      h30_filled,h30_net,h30_mfe,h30_mae,
                      h60_filled,h60_net,h60_mfe,h60_mae,
                      h120_filled,h120_net,h120_mfe,h120_mae,
                      h240_filled,h240_net,h240_mfe,h240_mae"""
            with c.cursor().copy(f"COPY core_discovery_v2_flat({cols}) FROM STDIN") as cp:
                for rr in flat_rows:
                    cp.write_row(rr)
    return len(flat_rows)

def _sync_cache(ns, c):
    _init_cache(ns, c)
    meta = _get_meta(ns, c)
    last_id = str(meta.get("last_event_id") or "")
    complete = bool(meta.get("initial_complete"))
    batches = 0
    source_events = 0
    flat_rows = 0
    started = time.time()

    if not complete:
        while True:
            rows = ns["read"](
                c,
                """select event_id,finalized_at,event_type,pattern_key,payload
                   from market_research_v8_outcomes
                   where event_type<>'NORMAL_CONTROL' and event_id>%s
                   order by event_id
                   limit %s""",
                (last_id, BATCH),
            ).fetchall()
            if not rows:
                complete = True
                break
            nflat = _copy_replace_batch(ns, c, rows)
            source_events += len(rows)
            flat_rows += nflat
            batches += 1
            last_id = rows[-1][0]
            meta = {
                "schema": CACHE_SCHEMA,
                "return_model": RETURN_MODEL,
                "last_event_id": last_id,
                "initial_complete": False,
                "source_events_this_run": source_events,
                "flat_rows_this_run": flat_rows,
                "updated_at": datetime.now(timezone.utc).isoformat(),
            }
            _set_meta(ns, c, meta)
            if batches == 1 or batches % 10 == 0:
                print("V2_CACHE_BACKFILL " + json.dumps({
                    "batches": batches,
                    "source_events": source_events,
                    "flat_rows": flat_rows,
                    "last_event_id": last_id,
                    "elapsed_sec": round(time.time() - started, 2),
                }, separators=(",", ":")), flush=True)

    if complete:
        # Refresh recent finalized outcomes to catch late-finishing older event IDs and
        # any restored legacy in-flight events that finalized after the initial pass.
        rows = ns["read"](
            c,
            f"""select event_id,finalized_at,event_type,pattern_key,payload
                from market_research_v8_outcomes
                where event_type<>'NORMAL_CONTROL'
                  and finalized_at>=now()-interval '{RECENT_HOURS} hours'
                order by finalized_at,event_id"""
        ).fetchall()
        recent_flat = _copy_replace_batch(ns, c, rows) if rows else 0
        meta = {
            "schema": CACHE_SCHEMA,
            "return_model": RETURN_MODEL,
            "last_event_id": last_id,
            "initial_complete": True,
            "recent_refresh_hours": RECENT_HOURS,
            "recent_events": len(rows),
            "recent_flat_rows": recent_flat,
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }
        _set_meta(ns, c, meta)

    ns["write"](c, "analyze core_discovery_v2_flat")
    stat = ns["read"](
        c,
        """select count(*)::bigint,
                  count(distinct event_id)::bigint,
                  count(*) filter(where side='SHORT')::bigint,
                  min(finalized_at),max(finalized_at)
           from core_discovery_v2_flat"""
    ).fetchone()
    out = {
        "schema": CACHE_SCHEMA,
        "return_model": RETURN_MODEL,
        "initial_complete": complete,
        "rows": int(stat[0] or 0),
        "events": int(stat[1] or 0),
        "short_rows": int(stat[2] or 0),
        "min_at": stat[3].isoformat() if stat[3] else None,
        "max_at": stat[4].isoformat() if stat[4] else None,
        "backfilled_source_events": source_events,
        "backfilled_flat_rows": flat_rows,
        "elapsed_sec": round(time.time() - started, 2),
    }
    print("V2_CACHE_READY " + json.dumps(out, separators=(",", ":")), flush=True)
    return out

def _install_fast_learning(ns):
    AGG = {"key": None, "data": None}

    def aggregate(c, gname, dims, split, dev_end):
        key = (split, dev_end)
        if AGG["key"] != key or AGG["data"] is None:
            dims_all = ("trend","volume","spread","regime","atr","session")
            dim_to_group = {tuple(ds): g for g, ds in ns["GROUPS"]}
            cache = {g: [] for g, _ in ns["GROUPS"]}
            group_sets = []
            for _, ds in ns["GROUPS"]:
                cols = ["event_type"] + list(ds) + ["entry","side","horizon_min"]
                group_sets.append("(" + ",".join(cols) + ")")
            group_sets_sql = ",".join(group_sets)
            vals = """(15,f.h15_filled,f.h15_net,f.h15_mfe,f.h15_mae),
                      (30,f.h30_filled,f.h30_net,f.h30_mfe,f.h30_mae),
                      (60,f.h60_filled,f.h60_net,f.h60_mfe,f.h60_mae),
                      (120,f.h120_filled,f.h120_net,f.h120_mfe,f.h120_mae),
                      (240,f.h240_filled,f.h240_net,f.h240_mfe,f.h240_mae)"""
            events = [r[0] for r in ns["read"](
                c,
                "select distinct event_type from core_discovery_v2_flat where finalized_at<=%s order by event_type",
                (dev_end,),
            ).fetchall()]

            for et in events:
                q = f"""with x as(
                  select f.event_type,f.finalized_at,f.trend,f.volume,f.spread,f.regime,f.atr,f.session,
                         f.entry,f.side,v.horizon_min,v.filled,v.net,v.mfe,v.mae,
                         case when f.finalized_at<=%s then 'train' else 'oos' end bucket
                  from core_discovery_v2_flat f
                  cross join lateral (values {vals}) v(horizon_min,filled,net,mfe,mae)
                  where f.event_type=%s and f.finalized_at<=%s
                )
                select event_type,trend,volume,spread,regime,atr,session,entry,side,horizon_min,
                       grouping(trend)::int g_trend,grouping(volume)::int g_volume,
                       grouping(spread)::int g_spread,grouping(regime)::int g_regime,
                       grouping(atr)::int g_atr,grouping(session)::int g_session,
                       {ns["metric"]('train')},{ns["metric"]('oos')},
                       min(finalized_at) first_at,max(finalized_at) last_at
                from x
                group by grouping sets ({group_sets_sql})"""
                cur = ns["read"](c, q, (split, et, dev_end))
                cols = [d.name for d in cur.description]
                for rr in cur.fetchall():
                    row = dict(zip(cols, rr))
                    gd = {
                        "trend": row.pop("g_trend"),
                        "volume": row.pop("g_volume"),
                        "spread": row.pop("g_spread"),
                        "regime": row.pop("g_regime"),
                        "atr": row.pop("g_atr"),
                        "session": row.pop("g_session"),
                    }
                    ds = tuple(d for d in dims_all if gd[d] == 0)
                    target = dim_to_group.get(ds)
                    if not target:
                        continue
                    for d in dims_all:
                        if d not in ds:
                            row.pop(d, None)
                    cache[target].append(row)
                print("V2_ENTRY_LEARNING_EVENT_DONE " + json.dumps({
                    "event_type": et,
                    "candidate_rows": {k: len(v) for k, v in cache.items()},
                }, separators=(",", ":")), flush=True)

            AGG["key"] = key
            AGG["data"] = cache
            print("V2_ENTRY_LEARNING_READY " + json.dumps({
                "groups": {k: len(v) for k, v in cache.items()}
            }, separators=(",", ":")), flush=True)

        return list((AGG["data"] or {}).get(gname, []))

    def window_metrics(c, cid, start, end=None):
        row = ns["read"](c, "select rule,entry,horizon_min from core_discovery_candidates where candidate_id=%s", (cid,)).fetchone()
        if not row:
            return None
        rule, entry, hz = row
        hz = int(hz)
        if hz not in HORIZONS:
            return None
        filled = f"f.h{hz}_filled"
        net = f"f.h{hz}_net"
        wh = ["f.event_type=%s","f.finalized_at>%s","f.entry=%s"]
        args = [rule["event_type"], start, entry]
        if end is not None:
            wh.append("f.finalized_at<=%s")
            args.append(end)
        if rule.get("side") in ("LONG","SHORT"):
            wh.append("f.side=%s")
            args.append(rule["side"])
        for d in ("trend","volume","spread","regime","atr","session"):
            if d in rule:
                wh.append(f"f.{d}=%s")
                args.append(rule[d])

        sql = f"""select count(*)::int,
                         count(*) filter(where {filled})::int,
                         count(*) filter(where {filled} and {net}>0)::int,
                         avg({net}) filter(where {filled}),
                         avg(greatest(-%s,least(%s,{net}))) filter(where {filled}),
                         percentile_cont(.5) within group(order by {net}) filter(where {filled}),
                         sum({net}) filter(where {filled} and {net}>0),
                         abs(sum({net}) filter(where {filled} and {net}<0)),
                         min(f.finalized_at) filter(where {filled}),
                         max(f.finalized_at) filter(where {filled})
                  from core_discovery_v2_flat f
                  where {' and '.join(wh)}"""
        total,n,wins,av,rav,med,gp,gl,first_at,last_at = ns["read"](c, sql, tuple([ns["CLIP"],ns["CLIP"]] + args)).fetchone()
        total=int(total or 0); n=int(n or 0); wins=int(wins or 0)
        span=((last_at-first_at).total_seconds()/3600) if first_at and last_at else 0.0
        return {
            "total":total,"n":n,"wins":wins,
            "win_pct":100*wins/n if n else 0,
            "fill_pct":100*n/total if total else 0,
            "avg_net_pct":ns["f"](av),
            "robust_avg_net_pct":ns["f"](rav),
            "median_net_pct":ns["f"](med),
            "pf":ns["pf"](gp,gl),
            "window_start_at":start.isoformat(),
            "window_end_at":end.isoformat() if end else None,
            "observed_hours":span,
            "first_outcome_at":first_at.isoformat() if first_at else None,
            "last_outcome_at":last_at.isoformat() if last_at else None,
        }

    def shadow_window_metrics(c, cid, start, end=None):
        row = ns["read"](c, "select rule,entry,horizon_min from core_discovery_candidates where candidate_id=%s", (cid,)).fetchone()
        if not row:
            return None
        rule, entry, hz = row
        hz = int(hz)
        if hz not in HORIZONS:
            return None
        filled = f"f.h{hz}_filled"
        net = f"f.h{hz}_net"
        wh = ["f.event_type=%s","f.signal_at>%s","f.entry=%s"]
        args = [rule["event_type"], start, entry]
        if end is not None:
            wh.append("f.signal_at<=%s")
            args.append(end)
        if rule.get("side") in ("LONG","SHORT"):
            wh.append("f.side=%s")
            args.append(rule["side"])
        for d in ("trend","volume","spread","regime","atr","session"):
            if d in rule:
                wh.append(f"f.{d}=%s")
                args.append(rule[d])

        sql = f"""select count(*)::int,
                         count(*) filter(where {filled})::int,
                         count(*) filter(where {filled} and {net}>0)::int,
                         avg({net}) filter(where {filled}),
                         avg(greatest(-%s,least(%s,{net}))) filter(where {filled}),
                         percentile_cont(.5) within group(order by {net}) filter(where {filled}),
                         sum({net}) filter(where {filled} and {net}>0),
                         abs(sum({net}) filter(where {filled} and {net}<0)),
                         min(f.signal_at) filter(where {filled}),
                         max(f.signal_at) filter(where {filled}),
                         max(f.finalized_at) filter(where {filled})
                  from core_discovery_v2_flat f
                  where {' and '.join(wh)}"""
        total,n,wins,av,rav,med,gp,gl,first_at,last_at,last_finalized = ns["read"](c, sql, tuple([ns["CLIP"],ns["CLIP"]] + args)).fetchone()
        total=int(total or 0); n=int(n or 0); wins=int(wins or 0)
        span=((last_at-first_at).total_seconds()/3600) if first_at and last_at else 0.0
        return {
            "total":total,"n":n,"wins":wins,
            "win_pct":100*wins/n if n else 0,
            "fill_pct":100*n/total if total else 0,
            "avg_net_pct":ns["f"](av),
            "robust_avg_net_pct":ns["f"](rav),
            "median_net_pct":ns["f"](med),
            "pf":ns["pf"](gp,gl),
            "window_start_at":start.isoformat(),
            "window_end_at":end.isoformat() if end else None,
            "observed_hours":span,
            "first_outcome_at":first_at.isoformat() if first_at else None,
            "last_outcome_at":last_at.isoformat() if last_at else None,
            "last_finalized_at":last_finalized.isoformat() if last_finalized else None,
            "time_basis":"decision_time",
        }

    ns["aggregate"] = aggregate
    ns["window_metrics"] = window_metrics
    ns["shadow_window_metrics"] = shadow_window_metrics

def check():
    path, ns = _load_ns()
    print("CORE_V2_LEARNING_CHECK_OK " + json.dumps({
        "base": os.path.basename(path),
        "return_model": RETURN_MODEL,
        "cache_schema": CACHE_SCHEMA,
        "entries": ENTRIES,
        "horizons": HORIZONS,
    }, separators=(",", ":")), flush=True)

def run():
    path, ns = _load_ns()
    print("CORE_V2_LEARNING_PATCH_OK " + json.dumps({
        "return_model": RETURN_MODEL,
        "cache_schema": CACHE_SCHEMA,
    }, separators=(",", ":")), flush=True)

    _install_fast_learning(ns)
    with ns["conn"]() as c:
        cache = _sync_cache(ns, c)
        if not cache.get("initial_complete"):
            raise RuntimeError("V2_CACHE_NOT_COMPLETE")

    # Run the normal Core lifecycle using the same candidate/holdout/forward logic,
    # but with V2-normalized persistent derived data and V2 entry/horizon learning.
    ns["main"]()

if __name__ == "__main__":
    mode = sys.argv[1].strip().lower() if len(sys.argv) > 1 else "check"
    if mode == "check":
        check()
    elif mode == "core":
        run()
    else:
        raise SystemExit("usage: python core_discovery_v2_learning_launcher.py [check|core]")
