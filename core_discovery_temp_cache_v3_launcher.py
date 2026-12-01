import os
import sys
import linear_notional_v2_launcher as v2

ROOT = os.path.dirname(os.path.abspath(__file__))
CACHE_MODE = "TEMP_GROUPING_SETS_V1"


def replace_once(src, old, new, label):
    n = src.count(old)
    if n != 1:
        raise RuntimeError(f"{label}: expected 1 match, found {n}")
    return src.replace(old, new)


def replace_function(src, name, replacement, next_name):
    start = src.find(f"def {name}(")
    if start < 0:
        raise RuntimeError(f"function not found: {name}")
    end = src.find(f"def {next_name}(", start)
    if end < 0:
        raise RuntimeError(f"next function not found: {next_name}")
    return src[:start] + replacement.rstrip() + "\n\n" + src[end:]


def patch_core_v3(src):
    src = v2.patch_core(src)
    src = replace_once(
        src,
        "RETURN_MODEL='LINEAR_NOTIONAL_V2'\nHORIZONS=",
        "RETURN_MODEL='LINEAR_NOTIONAL_V2'\nCACHE_MODE='TEMP_GROUPING_SETS_V1'\nHORIZONS=",
        "inject-cache-mode",
    )

    replacement = r'''_AGG_CACHE_KEY=None
_AGG_CACHE={}


def _build_agg_cache(c,split,dev_end):
 global _AGG_CACHE_KEY,_AGG_CACHE
 key=(split,dev_end)
 if _AGG_CACHE_KEY==key and _AGG_CACHE:return

 side_expr="en.value->>'side'"
 def nm(h,field):
  raw=f"nullif(o.payload->'follow'->'{h}'->'entries'->en.key->>'{field}','')::double precision"
  return normalized_metric_sql(raw,side_expr)

 write(c,"drop table if exists core_discovery_flat_tmp")
 sql=f"""create temp table core_discovery_flat_tmp on commit preserve rows as
 select o.finalized_at,o.event_type,
        split_part(o.pattern_key,'|',2) trend,split_part(o.pattern_key,'|',3) volume,
        split_part(o.pattern_key,'|',4) spread,split_part(o.pattern_key,'|',5) regime,
        split_part(o.pattern_key,'|',6) atr,split_part(o.pattern_key,'|',7) session,
        en.key entry,{side_expr} side,
        coalesce((o.payload->'follow'->'15'->'entries'->en.key->>'filled')::boolean,false) h15_filled,
        {nm(15,'net')} h15_net,{nm(15,'mfe')} h15_mfe,{nm(15,'mae')} h15_mae,
        coalesce((o.payload->'follow'->'30'->'entries'->en.key->>'filled')::boolean,false) h30_filled,
        {nm(30,'net')} h30_net,{nm(30,'mfe')} h30_mfe,{nm(30,'mae')} h30_mae,
        coalesce((o.payload->'follow'->'60'->'entries'->en.key->>'filled')::boolean,false) h60_filled,
        {nm(60,'net')} h60_net,{nm(60,'mfe')} h60_mfe,{nm(60,'mae')} h60_mae,
        coalesce((o.payload->'follow'->'120'->'entries'->en.key->>'filled')::boolean,false) h120_filled,
        {nm(120,'net')} h120_net,{nm(120,'mfe')} h120_mfe,{nm(120,'mae')} h120_mae,
        coalesce((o.payload->'follow'->'240'->'entries'->en.key->>'filled')::boolean,false) h240_filled,
        {nm(240,'net')} h240_net,{nm(240,'mfe')} h240_mfe,{nm(240,'mae')} h240_mae
 from market_research_v8_outcomes o
 cross join lateral jsonb_each(o.payload->'entries') en
 where o.event_type<>'NORMAL_CONTROL' and o.finalized_at<=%s
   and en.key=any(%s) and {side_expr} in ('LONG','SHORT')"""
 write(c,sql,(dev_end,list(ENTRIES)))
 write(c,"create index core_discovery_flat_tmp_event_idx on core_discovery_flat_tmp(event_type)")
 write(c,"analyze core_discovery_flat_tmp")
 n=read(c,"select count(*)::bigint from core_discovery_flat_tmp").fetchone()[0]
 print('TEMP_CACHE_READY '+jd({'mode':CACHE_MODE,'rows':int(n or 0),'dev_end':dev_end.isoformat()}),flush=True)

 dims_all=('trend','volume','spread','regime','atr','session')
 dim_to_group={tuple(dims):g for g,dims in GROUPS}
 cache={g:[] for g,_ in GROUPS}
 group_sets=[]
 for _,dims in GROUPS:
  cols=['event_type']+list(dims)+['entry','side','horizon_min']
  group_sets.append('('+','.join(cols)+')')
 group_sets_sql=','.join(group_sets)
 vals="""(15,f.h15_filled,f.h15_net,f.h15_mfe,f.h15_mae),
          (30,f.h30_filled,f.h30_net,f.h30_mfe,f.h30_mae),
          (60,f.h60_filled,f.h60_net,f.h60_mfe,f.h60_mae),
          (120,f.h120_filled,f.h120_net,f.h120_mfe,f.h120_mae),
          (240,f.h240_filled,f.h240_net,f.h240_mfe,f.h240_mae)"""
 events=[r[0] for r in read(c,"select distinct event_type from core_discovery_flat_tmp order by event_type").fetchall()]
 for event_type in events:
  q=f"""with x as(
   select f.event_type,f.finalized_at,f.trend,f.volume,f.spread,f.regime,f.atr,f.session,
          f.entry,f.side,v.horizon_min,v.filled,v.net,v.mfe,v.mae,
          case when f.finalized_at<=%s then 'train' else 'oos' end bucket
   from core_discovery_flat_tmp f
   cross join lateral (values {vals}) v(horizon_min,filled,net,mfe,mae)
   where f.event_type=%s)
  select event_type,trend,volume,spread,regime,atr,session,entry,side,horizon_min,
         grouping(trend)::int g_trend,grouping(volume)::int g_volume,
         grouping(spread)::int g_spread,grouping(regime)::int g_regime,
         grouping(atr)::int g_atr,grouping(session)::int g_session,
         {metric('train')},{metric('oos')},min(finalized_at) first_at,max(finalized_at) last_at
  from x
  group by grouping sets ({group_sets_sql})"""
  cur=read(c,q,(split,event_type)); cols=[d.name for d in cur.description]
  for rr in cur.fetchall():
   row=dict(zip(cols,rr))
   gd={'trend':row.pop('g_trend'),'volume':row.pop('g_volume'),'spread':row.pop('g_spread'),
       'regime':row.pop('g_regime'),'atr':row.pop('g_atr'),'session':row.pop('g_session')}
   dims=tuple(d for d in dims_all if gd[d]==0)
   gname=dim_to_group.get(dims)
   if not gname:continue
   for d in dims_all:
    if d not in dims:row.pop(d,None)
   cache[gname].append(row)
  print('TEMP_AGG_EVENT_DONE '+jd({'event_type':event_type,'cache_counts':{k:len(v) for k,v in cache.items()}}),flush=True)
 _AGG_CACHE_KEY=key; _AGG_CACHE=cache
 print('TEMP_AGG_READY '+jd({'mode':CACHE_MODE,'counts':{k:len(v) for k,v in cache.items()}}),flush=True)


def aggregate(c,gname,dims,split,dev_end):
 _build_agg_cache(c,split,dev_end)
 return list(_AGG_CACHE.get(gname,[]))
'''
    src = replace_function(src, "aggregate", replacement, "candidate")

    src = replace_once(
        src,
        "       'run_full_discovery':run_full,'new_eligible_dev_hours':new_dev_h,'return_model':RETURN_MODEL,'standby_shadow_paper':True,\n",
        "       'run_full_discovery':run_full,'new_eligible_dev_hours':new_dev_h,'return_model':RETURN_MODEL,'aggregate_cache':CACHE_MODE,'standby_shadow_paper':True,\n",
        "config-cache-mode",
    )
    return src


def load():
    path = os.path.join(ROOT, "core_discovery_engine.py")
    with open(path, "r", encoding="utf-8") as f:
        src = f.read()
    patched = patch_core_v3(src)
    compile(patched, path, "exec")
    return path, patched


def check():
    path, patched = load()
    print(f"TEMP_CACHE_V3_CHECK_OK bytes={len(patched)} mode={CACHE_MODE}", flush=True)


def run():
    path, patched = load()
    print(f"TEMP_CACHE_V3_PATCH_OK mode={CACHE_MODE}", flush=True)
    sys.argv = [path]
    ns = {"__name__":"__main__","__file__":path,"__package__":None,"__cached__":None}
    exec(compile(patched, path, "exec"), ns, ns)


if __name__ == "__main__":
    mode = sys.argv[1].strip().lower() if len(sys.argv) > 1 else "check"
    if mode == "check":
        check()
    elif mode == "core":
        run()
    else:
        raise SystemExit("usage: python core_discovery_temp_cache_v3_launcher.py [check|core]")
