#!/usr/bin/env python3
"""Isolated FLAT research only. Preview is the default; --run requires a separate
Postgres database named flat_research*. No trading libraries or source writes.
Install: pip install 'psycopg[binary]'. See --help for environment variables.
"""
import argparse
import hashlib
import json
import math
import os
from datetime import datetime, timedelta, timezone

MODEL = 'LINEAR_NOTIONAL_V2'
DIMS = ('trend', 'volume', 'spread', 'regime', 'atr', 'session')
ENTRIES = ('market','delay1','delay3','delay5','atr025','atr050','opposite','retest','wick25','wick50')
HORIZONS = (15,30,60,120,240)
HOLDOUT = timedelta(hours=24)
GRACE = timedelta(hours=6)
REFRESH = timedelta(hours=48)
MAX_TRACKED = 120  # Stop adding, never silently delete or reset existing candidates.
MAX_PER_FAMILY = 5
SCHEMA = 'flat_research_v1'

def iso(t): return t.isoformat()
def dt(s): return datetime.fromisoformat(s)
def dump(x): return json.dumps(x, ensure_ascii=False, allow_nan=False, default=iso)
def num(v):
    x = float(v or 0)
    if not math.isfinite(x): raise ValueError('nonfinite metric')
    return x

def candidate(row):
    cid, rule, entry, hz, metrics, updated = row
    if not isinstance(rule, dict) or set(rule) - set(DIMS + ('event_type','side')): return None
    if rule.get('trend') != 'FLAT' or rule.get('side') not in ('LONG','SHORT'): return None
    if not rule.get('event_type') or entry not in ENTRIES or hz not in HORIZONS: return None
    if any(not isinstance(v,str) or not v for v in rule.values()): return None
    if metrics.get('gate_pass') is not True: return None
    t,o = metrics.get('train',{}), metrics.get('oos',{})
    # Recheck original minimum gates; do not inherit a weaker historical flag.
    if not (num(t.get('n'))>=60 and num(o.get('n'))>=20 and
            num(t.get('fill_pct'))>=50 and num(o.get('fill_pct'))>=50 and
            num(t.get('robust_avg_net_pct'))>=.12 and num(o.get('robust_avg_net_pct'))>=.08 and
            num(t.get('pf'))>=1.15 and num(o.get('pf'))>=1.10 and
            num(o.get('median_net_pct'))>=-.05 and num(metrics.get('observed_hours'))>=24): return None
    key = json.dumps([rule,entry,hz], sort_keys=True, separators=(',',':'))
    return {'id':'FLAT-'+hashlib.sha256(key.encode()).hexdigest()[:24], 'source_id':cid,
            'rule':rule,'entry':entry,'horizon':hz,'score':num(metrics.get('discovery_score')),
            'source_metrics':metrics,'source_updated':iso(updated),
            'family':rule['side']+'|'+rule['event_type']}

def select_candidates(c, known=(), limit=MAX_TRACKED):
    rows=c.execute("""SELECT candidate_id,rule,entry,horizon_min,metrics,updated_at
        FROM public.core_discovery_candidates WHERE retired_at IS NULL
        AND rule->>'trend'='FLAT' AND rule->>'side' IN ('LONG','SHORT')
        AND metrics->>'gate_pass'='true'""").fetchall()
    pool=[]
    for row in rows:
        x=candidate(row)
        if x: pool.append(x)
    pool.sort(key=lambda x:(-x['score'],x['id']))
    seen=set(known); counts={}; chosen=[]
    for x in pool:
        if len(chosen)>=limit: break
        if x['id'] in seen or counts.get(x['family'],0)>=MAX_PER_FAMILY: continue
        seen.add(x['id']); counts[x['family']]=counts.get(x['family'],0)+1
        chosen.append(x)
    return chosen,len(pool)

def metrics(c,x,start,end,asof):
    h=x['horizon']; assert h in HORIZONS
    rule=x['rule']; wh=['event_type=%s','entry=%s','side=%s','trend=%s',
        'signal_at>%s','signal_at<=%s','finalized_at<=%s','cached_at<=%s',
        'source_return_model=%s']
    args=[rule['event_type'],x['entry'],rule['side'],'FLAT',start,end,asof,asof,MODEL]
    for d in DIMS[1:]:
        if d in rule: wh.append(d+'=%s'); args.append(rule[d])
    # Source primary key (event_id,entry) makes each event unique per frozen rule.
    # Different candidates may share events; never sum their returns as a portfolio.
    sql=f"""WITH a AS (SELECT signal_at,h{h}_filled AS filled,h{h}_net AS net
        FROM public.core_discovery_v2_flat WHERE {' AND '.join(wh)}),
        b AS (SELECT *, (filled IS TRUE AND net>'-Infinity'::float8 AND net<'Infinity'::float8) AS valid FROM a)
        SELECT count(*),count(*) FILTER(WHERE valid),count(*) FILTER(WHERE filled IS TRUE AND valid IS NOT TRUE),
        count(*) FILTER(WHERE valid AND net>0),avg(net) FILTER(WHERE valid),
        avg(greatest(-5.0,least(5.0,net))) FILTER(WHERE valid),
        percentile_cont(.5) WITHIN GROUP(ORDER BY net) FILTER(WHERE valid),
        sum(net) FILTER(WHERE valid AND net>0),-sum(net) FILTER(WHERE valid AND net<0),
        min(signal_at) FILTER(WHERE valid),max(signal_at) FILTER(WHERE valid) FROM b"""
    total,n,bad,wins,av,rob,med,gp,gl,lo,hi=c.execute(sql,args).fetchone()
    return {'total':total,'n':n,'invalid_filled':bad,'wins':wins,'fill_pct':100*n/total if total else 0,
        'win_pct':100*wins/n if n else 0,'avg_net_pct':num(av),'robust_avg_net_pct':num(rob),
        'median_net_pct':num(med),'pf':num(gp)/num(gl) if num(gl)>0 else (99.0 if num(gp)>0 else 0.0),
        'observed_hours':(hi-lo).total_seconds()/3600 if lo and hi else 0,
        'start':iso(start),'end':iso(end),'first_signal':iso(lo) if lo else None,'last_signal':iso(hi) if hi else None}

def holdout_grade(m):
    if m['invalid_filled']: return 'DATA_INVALID'
    if m['n']<20 or m['fill_pct']<50: return 'INSUFFICIENT'
    if m['robust_avg_net_pct']>=.08 and m['pf']>=1.10: return 'PASS'
    if m['robust_avg_net_pct']<=-.05 or m['pf']<.90: return 'FAIL'
    return 'NEUTRAL'

def forward_grade(m):
    if m['invalid_filled']: return 'DATA_INVALID'
    if m['fill_pct']<50: return 'COLLECTING'
    if m['n']>=100 and m['observed_hours']>=168 and m['robust_avg_net_pct']>=.08 and m['pf']>=1.25:
        return 'RESEARCH_READY_NOT_LIVE'
    if m['n']>=30 and m['robust_avg_net_pct']>0 and m['pf']>=1.10: return 'PAPER_PASS'
    return 'COLLECTING'

def source_identity(c):
    return c.execute('SELECT current_database(), current_user, current_setting(\'transaction_read_only\')').fetchone()

def preview(c,asof):
    chosen,n=select_candidates(c)
    print(dump({'mode':'SOURCE_READ_ONLY_PREVIEW','asof':iso(asof),'eligible_after_recheck':n,
        'selected':len(chosen),'long':sum(x['rule']['side']=='LONG' for x in chosen),
        'short':sum(x['rule']['side']=='SHORT' for x in chosen),
        'candidates':[{k:v for k,v in x.items() if k!='source_metrics'} for x in chosen]}))

def run(c,out,asof):
    # Everything below writes to OUT only; source handle c is read-only at PostgreSQL level.
    out.execute("SELECT pg_advisory_xact_lock(1841926031)")
    out.execute('CREATE SCHEMA IF NOT EXISTS flat_research_v1')
    out.execute('''CREATE TABLE IF NOT EXISTS flat_research_v1.candidates(
        id text PRIMARY KEY, frozen jsonb NOT NULL, state jsonb NOT NULL)''')
    out.execute('''CREATE TABLE IF NOT EXISTS flat_research_v1.runs(
        asof timestamptz PRIMARY KEY, summary jsonb NOT NULL)''')
    out.execute('''CREATE TABLE IF NOT EXISTS flat_research_v1.snapshots(
        asof timestamptz NOT NULL, id text NOT NULL, state jsonb NOT NULL, PRIMARY KEY(asof,id))''')
    watermark=c.execute("""SELECT max(signal_at),max(finalized_at) FROM public.core_discovery_v2_flat
        WHERE trend='FLAT' AND source_return_model=%s AND finalized_at>%s AND finalized_at<=%s AND cached_at<=%s""",
        (MODEL,asof-timedelta(hours=24),asof,asof)).fetchone()
    if not all(watermark) or watermark[0]<asof-timedelta(hours=18):
        raise RuntimeError('SOURCE_STALE_OR_EMPTY: no state committed')
    end=min(asof-GRACE,watermark[0])
    records=out.execute('SELECT id,frozen,state FROM flat_research_v1.candidates ORDER BY id').fetchall()
    last=out.execute("SELECT max(asof) FROM flat_research_v1.runs WHERE summary->>'selection_run'='true'").fetchone()[0]
    selected=0; eligible=None; selection_run=last is None or asof-last>=REFRESH
    if selection_run:
        new,eligible=select_candidates(c,[r[0] for r in records],max(0,MAX_TRACKED-len(records)))
        for x in new:
            # Freeze prospectively, never use historical signals for holdout/forward.
            # Seed at the actual wall clock, not at the previous cache watermark.
            freeze=datetime.now(timezone.utc)
            if abs((freeze-asof).total_seconds())>120: raise RuntimeError('CLOCK_OR_SNAPSHOT_DRIFT')
            st={'freeze':iso(freeze),'holdout_end':iso(freeze+HOLDOUT),'holdout_status':'COLLECTING',
                'holdout_metrics':None,'forward_start':None,'forward_metrics':None,'forward_status':'NOT_STARTED',
                'shadow_metrics':None}
            out.execute('INSERT INTO flat_research_v1.candidates(id,frozen,state) VALUES(%s,%s::jsonb,%s::jsonb)',(x['id'],dump(x),dump(st)))
            records.append((x['id'],x,st)); selected+=1
    counts={}
    for cid,x,st in records:
        start=dt(st['freeze']); stop=dt(st['holdout_end'])
        if end>start:
            # Shadow is descriptive only. It overlaps holdout and is not independent evidence.
            st['shadow_metrics']=metrics(c,x,start,end,asof)
        if st['holdout_status']=='COLLECTING' and end>=stop and asof>=stop+GRACE:
            m=metrics(c,x,start,stop,asof); st['holdout_metrics']=m; st['holdout_status']=holdout_grade(m)
            if st['holdout_status']=='PASS':
                # Formal Forward starts only AFTER a holdout decision, not retrospectively.
                st['forward_start']=iso(datetime.now(timezone.utc)); st['forward_status']='COLLECTING'
        if st['forward_start'] and end>dt(st['forward_start']):
            m=metrics(c,x,dt(st['forward_start']),end,asof)
            st['forward_metrics']=m; st['forward_status']=forward_grade(m)
        out.execute('UPDATE flat_research_v1.candidates SET state=%s::jsonb WHERE id=%s',(dump(st),cid))
        out.execute('INSERT INTO flat_research_v1.snapshots(asof,id,state) VALUES(%s,%s,%s::jsonb)',(asof,cid,dump(st)))
        k=x['rule']['side']+'|'+st['holdout_status']+'|'+st['forward_status']; counts[k]=counts.get(k,0)+1
    summary={'mode':'RESEARCH_ONLY_NO_ORDERS','asof':iso(asof),'signal_cutoff':iso(end),
        'source_signal_watermark':iso(watermark[0]),'source_finalized_watermark':iso(watermark[1]),
        'selection_run':selection_run,'eligible_after_recheck':eligible,'new':selected,'total':len(records),
        'capacity':MAX_TRACKED,'counts':counts,'return_model':MODEL,'cost_basis':'cached net; no added costs; not verified live execution'}
    out.execute('INSERT INTO flat_research_v1.runs(asof,summary) VALUES(%s,%s::jsonb)',(asof,dump(summary)))
    return summary

def self_test():
    m={'n':20,'fill_pct':100,'invalid_filled':0,'robust_avg_net_pct':.08,'pf':1.10,'observed_hours':168}
    assert holdout_grade(m)=='PASS'
    assert holdout_grade({**m,'n':19})=='INSUFFICIENT'
    assert holdout_grade({**m,'invalid_filled':1})=='DATA_INVALID'
    assert holdout_grade({**m,'pf':.89})=='FAIL'
    assert forward_grade({**m,'n':100,'pf':1.25})=='RESEARCH_READY_NOT_LIVE'
    assert forward_grade({**m,'n':100,'pf':1.25,'observed_hours':167})=='PAPER_PASS'
    assert forward_grade({**m,'n':100,'pf':1.25,'fill_pct':49})=='COLLECTING'
    assert forward_grade({**m,'n':100,'pf':1.25,'invalid_filled':1})=='DATA_INVALID'
    print('SELF_TEST_OK: thresholds only; no database connection')

def main():
    p=argparse.ArgumentParser(description=__doc__)
    g=p.add_mutually_exclusive_group(); g.add_argument('--preview',action='store_true');g.add_argument('--run',action='store_true');g.add_argument('--self-test',action='store_true')
    a=p.parse_args()
    if a.self_test: return self_test()
    import psycopg
    source=os.environ.get('FLAT_SOURCE_DATABASE_URL'); target=os.environ.get('FLAT_RESULTS_DATABASE_URL')
    if not source: raise SystemExit('FLAT_SOURCE_DATABASE_URL required')
    if a.run and (not target or source==target): raise SystemExit('Distinct FLAT_RESULTS_DATABASE_URL required')
    with psycopg.connect(source,connect_timeout=10,options='-c default_transaction_read_only=on -c statement_timeout=60000 -c lock_timeout=3000') as c:
        c.read_only=True
        c.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY')
        db,user,ro=source_identity(c)
        if ro!='on': raise RuntimeError('SOURCE_NOT_READ_ONLY')
        asof=c.execute('SELECT transaction_timestamp()').fetchone()[0]
        if not a.run: return preview(c,asof)
        with psycopg.connect(target,connect_timeout=10,options='-c statement_timeout=60000 -c lock_timeout=3000') as out:
            other,_,_=source_identity(out)
            if db==other or not other.startswith('flat_research'):
                raise RuntimeError('RESULT_DATABASE_MUST_BE_DISTINCT_AND_NAMED_flat_research*')
            summary=run(c,out,asof)
        print(dump(summary))  # Printed only after output transaction commits.

if __name__=='__main__': main()
