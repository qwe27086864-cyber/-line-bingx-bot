import os
import sys

RETURN_MODEL = "LINEAR_NOTIONAL_V2"
ROOT = os.path.dirname(os.path.abspath(__file__))

def _replace_once(src, old, new, label):
    count = src.count(old)
    if count == 1:
        return src.replace(old, new)
    if count == 0 and new in src:
        return src
    raise RuntimeError(f"{label}: expected exactly one source match, found {count}")

def patch_core(src):
    src = _replace_once(
        src,
        "FAMILY_SCHEMA='SIDE_V2'\nHORIZONS=",
        "FAMILY_SCHEMA='SIDE_V2'\nRETURN_MODEL='LINEAR_NOTIONAL_V2'\nHORIZONS=",
        "core:return-model-constant",
    )

    old = """def conn():
 if not DBURL: raise RuntimeError('DATABASE_URL missing')
 return psycopg.connect(DBURL,autocommit=True,connect_timeout=10)
"""
    new = """def conn():
 if not DBURL: raise RuntimeError('DATABASE_URL missing')
 return psycopg.connect(DBURL,autocommit=True,connect_timeout=10)

def normalized_metric_sql(value_expr,side_expr,payload_expr="o.payload"):
 # Legacy SHORT used entry/current-1. Read-time conversion preserves raw rows.
 fee=f"coalesce(nullif({payload_expr}->'cost_model'->>'fee_per_side_pct','')::double precision,0.05)"
 slip=f"coalesce(nullif({payload_expr}->'features'->'book'->>'slip_sell_100','')::double precision,0.0)"
 cost=f"(2.0*({fee})+({slip}))"
 gross=f"(({value_expr})+({cost}))"
 corrected=f"(100.0*({gross})/nullif(100.0+({gross}),0.0)-({cost}))"
 return f\"\"\"case when {side_expr}='SHORT'
                    and coalesce({payload_expr}->>'return_model','')<>'{RETURN_MODEL}'
               then {corrected}
               else ({value_expr}) end\"\"\"

"""
    src = _replace_once(src, old, new, "core:normalizer-helper")

    src = _replace_once(
        src,
        "cfg={'mode':'FROZEN_FUTURE_HOLDOUT','family_schema':FAMILY_SCHEMA,'holdout_hours':HOLDOUT_HOURS,\n       'train_frac':TRAIN_FRAC,'reason':reason}",
        "cfg={'mode':'FROZEN_FUTURE_HOLDOUT','family_schema':FAMILY_SCHEMA,'return_model':RETURN_MODEL,'holdout_hours':HOLDOUT_HOURS,\n       'train_frac':TRAIN_FRAC,'reason':reason}",
        "core:epoch-return-model",
    )

    src = _replace_once(
        src,
        """ if state=='EVALUATED' and lock_cfg.get('family_schema')!=FAMILY_SCHEMA:
  return create_epoch(hi,'MIGRATE_TO_SIDE_V2')
""",
        """ if state=='EVALUATED' and lock_cfg.get('family_schema')!=FAMILY_SCHEMA:
  return create_epoch(hi,'MIGRATE_TO_SIDE_V2')
 if state=='EVALUATED' and lock_cfg.get('return_model')!=RETURN_MODEL:
  return create_epoch(hi,'MIGRATE_RETURN_MODEL_V2')
""",
        "core:return-model-migration",
    )

    old = """  sql=f\"\"\"with x as(
   select o.event_type,o.finalized_at{ds},fh.key::int horizon_min,en.key entry,
    o.payload->'entries'->en.key->>'side' side,
    coalesce((en.value->>'filled')::boolean,false) filled,
    case when coalesce((en.value->>'filled')::boolean,false) then nullif(en.value->>'net','')::double precision end net,
    case when coalesce((en.value->>'filled')::boolean,false) then nullif(en.value->>'mfe','')::double precision end mfe,
    case when coalesce((en.value->>'filled')::boolean,false) then nullif(en.value->>'mae','')::double precision end mae,
"""
    new = """  side_expr="o.payload->'entries'->en.key->>'side'"
  net_expr=normalized_metric_sql("nullif(en.value->>'net','')::double precision",side_expr)
  mfe_expr=normalized_metric_sql("nullif(en.value->>'mfe','')::double precision",side_expr)
  mae_expr=normalized_metric_sql("nullif(en.value->>'mae','')::double precision",side_expr)
  sql=f\"\"\"with x as(
   select o.event_type,o.finalized_at{ds},fh.key::int horizon_min,en.key entry,
    {side_expr} side,
    coalesce((en.value->>'filled')::boolean,false) filled,
    case when coalesce((en.value->>'filled')::boolean,false) then {net_expr} end net,
    case when coalesce((en.value->>'filled')::boolean,false) then {mfe_expr} end mfe,
    case when coalesce((en.value->>'filled')::boolean,false) then {mae_expr} end mae,
"""
    src = _replace_once(src, old, new, "core:aggregate-normalization")

    old = """ sql=f\"\"\"with p as(select o.finalized_at,coalesce((en.value->>'filled')::boolean,false) filled,
 case when coalesce((en.value->>'filled')::boolean,false) then nullif(en.value->>'net','')::double precision end net
"""
    new = """ side_expr="o.payload->'entries'->en.key->>'side'"
 net_expr=normalized_metric_sql("nullif(en.value->>'net','')::double precision",side_expr)
 sql=f\"\"\"with p as(select o.finalized_at,coalesce((en.value->>'filled')::boolean,false) filled,
 case when coalesce((en.value->>'filled')::boolean,false) then {net_expr} end net
"""
    src = _replace_once(src, old, new, "core:window-normalization")

    old = """ sql=f\"\"\"with p as(select {signal_at} signal_at,o.finalized_at,coalesce((en.value->>'filled')::boolean,false) filled,
 case when coalesce((en.value->>'filled')::boolean,false) then nullif(en.value->>'net','')::double precision end net
"""
    new = """ side_expr="o.payload->'entries'->en.key->>'side'"
 net_expr=normalized_metric_sql("nullif(en.value->>'net','')::double precision",side_expr)
 sql=f\"\"\"with p as(select {signal_at} signal_at,o.finalized_at,coalesce((en.value->>'filled')::boolean,false) filled,
 case when coalesce((en.value->>'filled')::boolean,false) then {net_expr} end net
"""
    src = _replace_once(src, old, new, "core:shadow-normalization")

    src = _replace_once(
        src,
        "       'run_full_discovery':run_full,'new_eligible_dev_hours':new_dev_h,'standby_shadow_paper':True,\n",
        "       'run_full_discovery':run_full,'new_eligible_dev_hours':new_dev_h,'return_model':RETURN_MODEL,'standby_shadow_paper':True,\n",
        "core:run-config-marker",
    )
    return src

def patch_recorder(src):
    src = _replace_once(
        src,
        'FOLLOW=(1,3,5,15,30,60,120,240); FEE=float(os.getenv("SIM_FEE_PER_SIDE_PCT","0.05"))/100\n',
        'FOLLOW=(1,3,5,15,30,60,120,240); FEE=float(os.getenv("SIM_FEE_PER_SIDE_PCT","0.05"))/100\nRETURN_MODEL="LINEAR_NOTIONAL_V2"\n',
        "recorder:return-model-constant",
    )

    src = _replace_once(
        src,
        ',"schema_version":"8.1-coarse","time":iso(),\n',
        ',"schema_version":"8.1-coarse","return_model":RETURN_MODEL,"time":iso(),\n',
        "recorder:event-return-model-marker",
    )

    old = '        gross=(p/z["px"]-1) if z["side"]=="LONG" else (z["px"]/p-1)\n'
    new = """        if z["side"]=="LONG":
            gross=p/z["px"]-1
        elif e.get("return_model")==RETURN_MODEL:
            gross=(z["px"]-p)/z["px"]
        else:
            # Restored in-flight legacy events finish under the old model.
            # They remain untagged so Discovery normalizes them at read time.
            gross=z["px"]/p-1
"""
    src = _replace_once(src, old, new, "recorder:linear-short-formula")

    src = _replace_once(
        src,
        '"state":STATE,"schema_version":"8.1-coarse","followups_min":list(FOLLOW)',
        '"state":STATE,"schema_version":"8.1-coarse","return_model":RETURN_MODEL,"followups_min":list(FOLLOW)',
        "recorder:health-return-model-marker",
    )
    return src

def read_source(name):
    path = os.path.join(ROOT, name)
    with open(path, "r", encoding="utf-8") as f:
        return path, f.read()

def load_and_patch(mode):
    if mode == "core":
        path, src = read_source("core_discovery_engine.py")
        patched = patch_core(src)
    elif mode == "recorder":
        path, src = read_source("market_research_recorder_v2.py")
        patched = patch_recorder(src)
    else:
        raise RuntimeError("mode must be core, recorder, or check")
    compile(patched, path, "exec")
    return path, patched

def check_all():
    out = []
    for mode in ("core", "recorder"):
        path, patched = load_and_patch(mode)
        out.append((mode, os.path.basename(path), len(patched)))
    print("LINEAR_V2_CHECK_OK", out, flush=True)

def run(mode):
    path, patched = load_and_patch(mode)
    print(f"LINEAR_V2_PATCH_OK mode={mode} return_model={RETURN_MODEL}", flush=True)
    sys.argv = [path]
    ns = {
        "__name__": "__main__",
        "__file__": path,
        "__package__": None,
        "__cached__": None,
    }
    exec(compile(patched, path, "exec"), ns, ns)

if __name__ == "__main__":
    mode = sys.argv[1].strip().lower() if len(sys.argv) > 1 else "check"
    if mode == "check":
        check_all()
    else:
        run(mode)
