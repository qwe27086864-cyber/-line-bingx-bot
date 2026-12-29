"""Bounded dual-version public-market rehearsal. No production DB, keys or orders.

The two exact Market implementations share one read-only quote tape and one
clock. Candidate writes only to a disposable loopback PostgreSQL schema; the
baseline is an in-memory reference. Paper reads the disposable candidate rows.
This does not reconstruct or claim to export the existing live legacy process.
"""
import ast
import copy
import json
import random
import sys
import time
import urllib.parse
import urllib.request
from datetime import datetime, timezone
import psycopg
from psycopg.rows import dict_row, tuple_row
from test_handoff_runtime_smoke import new_schema, DSN
from recorder_v2_clean_launcher import load_and_patch
from recorder_handoff_v1 import candidate_source
from handoff_safety import HandoffAbort, require_writer, MARKET_LOCK
from market_handoff_manifest import capture_runtime, seal_drain, consume_drain
import execution_learning_v5c_regime_memory as v5

SYMBOLS=("BTC-USDT","ETH-USDT","SOL-USDT","XRP-USDT","DOGE-USDT","ADA-USDT",
         "AVAX-USDT","LINK-USDT","LTC-USDT","BCH-USDT","DOT-USDT","SUI-USDT")
ALLOWED={"/openApi/swap/v2/quote/contracts","/openApi/swap/v2/quote/ticker",
         "/openApi/swap/v3/quote/klines","/openApi/swap/v2/quote/depth",
         "/openApi/swap/v2/quote/openInterest","/openApi/swap/v2/quote/premiumIndex"}
TICK=15
DURATION=375
MAX_REQUESTS=220
MAX_PER_TICK=40
FULL_HORIZON=False

class QuoteTape:
    """One HTTP GET per distinct quote request per tick, no auth and no redirects."""
    def __init__(self):
        self.cache={};self.requests=0;self.errors=0
        class NoRedirect(urllib.request.HTTPRedirectHandler):
            def redirect_request(self,*args,**kwargs):raise RuntimeError("redirect refused")
        self.opener=urllib.request.build_opener(NoRedirect)
    def reset(self):self.cache.clear()
    def __call__(self,path,p=None,tries=1):
        if path not in ALLOWED or set(p or {})-{"symbol","interval","limit"}:
            raise HandoffAbort("non-quote endpoint rejected")
        if p and p.get("symbol") not in SYMBOLS:raise HandoffAbort("symbol outside test universe")
        key=path,tuple(sorted((p or {}).items()))
        if key not in self.cache:
            if self.requests>=MAX_REQUESTS or len(self.cache)>=MAX_PER_TICK:
                raise HandoffAbort("bounded request allowance exhausted")
            self.requests+=1
            try:
                start=time.monotonic()
                url="https://open-api.bingx.com"+path+("?" +urllib.parse.urlencode(p) if p else "")
                req=urllib.request.Request(url,method="GET",headers={"User-Agent":"MarketReadOnlyValidation/1.0","Accept":"application/json"})
                with self.opener.open(req,timeout=6) as r:
                    obj=json.loads(r.read(10_000_000))
                if not isinstance(obj,dict) or str(obj.get("code"))!="0" or "data" not in obj:
                    raise RuntimeError("public quote non-success")
                self.cache[key]=(obj,int((time.monotonic()-start)*1000))
            except Exception as ex:
                self.errors+=1
                self.cache[key]=RuntimeError("public quote failed: "+type(ex).__name__)
        value=self.cache[key]
        if isinstance(value,Exception):raise value
        return copy.deepcopy(value)

class Clock:
    stamp=0.0
    def time(self):return self.stamp

CLOCK=Clock()
class FixedDatetime(datetime):
    @classmethod
    def now(cls,tz=None):
        return datetime.fromtimestamp(CLOCK.stamp,tz)

def namespace(candidate, conn, tape):
    path,src=candidate_source() if candidate else load_and_patch()
    cut="\nlastscan=0;last_tick=0;handoff_ready=False;dbinit();" if candidate else '\nthreading.Thread(target=lambda:ThreadingHTTPServer(("0.0.0.0",PORT),W).serve_forever(),daemon=True).start()'
    if src.count(cut)!=1:raise HandoffAbort("source boundary changed")
    ns={"HANDOFF_CONN":conn,"HandoffAbort":HandoffAbort,"require_writer":require_writer}
    exec(compile(src.split(cut)[0],path,"exec"),ns,ns)
    ns.update(time=CLOCK,datetime=FixedDatetime,getj=tape,TICK=TICK,DEEP=1,WICK_PER_MIN=3,NEG=1,
              DBURL="disposable-loopback-only",lastscan=0,last_tick=CLOCK.stamp,
              CONTRACTS=list(SYMBOLS),LAST_CONTRACT=CLOCK.stamp)
    # Keep the same bounded universe across the normal hourly contract refresh.
    underlying_refresh=ns["refresh_contracts"]
    def restricted_refresh():
        underlying_refresh()
        ns["CONTRACTS"]=[s for s in ns["CONTRACTS"] if s in SYMBOLS]
    ns["refresh_contracts"]=restricted_refresh
    ns["STATE"]["started"]=ns["iso"]()
    if not candidate:
        ns["random"]=random.Random(290126)
        ns["save"]=lambda *a,**k:None
        ns["finish"]=lambda *a,**k:None
    return ns

def process(ns,tick):
    ns["last_tick"]=CLOCK.stamp
    for s,x in tick.items():ns["H"][s].append((CLOCK.stamp,x["p"]))
    done=[]
    for eid,e in list(ns["ACTIVE"].items()):
        q=tick.get(e["symbol"])
        if q and ns["upd"](e,q["p"]):ns["finalize"](e);done.append(eid)
    for eid in done:ns["ACTIVE"].pop(eid)
    if CLOCK.stamp-ns["lastscan"]>=60:
        ns["scan"](tick);ns["lastscan"]=CLOCK.stamp
    ns["STATE"]["ticks"]+=1

def compare(old,new):
    # Fail at the handoff itself, not only once divergent processing reaches
    # the one-symbol follow context cache at a later horizon.
    if list(old["ACTIVE"])!=list(new["ACTIVE"]):
        raise HandoffAbort("same-input active processing order discrepancy")
    for k in ("ACTIVE","H","LAST","LAST_WICK_BAR","PAT","REC","FIN","CTRL",
              "FOLLOW_CACHE","CONTRACTS","LAST_CONTRACT","ROT","lastscan","last_tick"):
        if old[k]!=new[k]:raise HandoffAbort("same-input version discrepancy: "+k)
    for k in ("ticks","events","controls","final","wick_symbols_scanned"):
        if old["STATE"][k]!=new["STATE"][k]:raise HandoffAbort("same-input counter discrepancy: "+k)
    if old["random"].getstate()!=random.getstate():raise HandoffAbort("random state discrepancy")
    if old["STATE"]["errors"] or new["STATE"]["errors"]:raise HandoffAbort("recorder error in sample")

def tickers_for_paper(raw):
    out={}
    for x in (raw.get("data",[]) if isinstance(raw.get("data"),list) else raw.get("data",{}).get("tickers",[])):
        s=str(x.get("symbol","")).upper()
        if s not in SYMBOLS:continue
        try:
            p=float(x.get("lastPrice",x.get("price",x.get("last"))))
            b=float(x.get("bidPrice") or x.get("bid1") or x.get("bestBid") or p)
            a=float(x.get("askPrice") or x.get("ask1") or x.get("bestAsk") or p)
            if min(p,b,a)>0 and a>=b:out[s]={"last":p,"bid":b,"ask":a,"spread_pct":(a-b)/((a+b)/2)*100}
        except (ValueError,TypeError):continue
    return out

def run():
    tape=QuoteTape()
    init,schema=new_schema();init.close()
    dsn=DSN+" options=-csearch_path="+schema
    with psycopg.connect(dsn,autocommit=True,row_factory=tuple_row) as c, psycopg.connect(dsn,autocommit=True,row_factory=dict_row) as p:
        assert c.execute("SELECT host(inet_server_addr()),inet_server_port(),current_database()").fetchone()==("127.0.0.1",55437,"postgres")
        assert c.execute("SELECT pg_try_advisory_lock(%s)",(MARKET_LOCK,)).fetchone()[0]
        base=v5.base;base.init_db(p);v5.init_v5_tables(p)
        base.SERVICE_STARTED_AT=datetime.now(timezone.utc)
        CLOCK.stamp=time.time()
        old=namespace(False,c,tape);new=namespace(True,c,tape);random.seed(290126)
        # Independent empty test installation, not a production checkpoint.
        contract_data,_=tape("/openApi/swap/v2/quote/contracts")
        allowed={str(x.get("symbol","")).upper() for x in old["data"](contract_data)}
        selected=[s for s in SYMBOLS if s in allowed]
        if len(selected)<6:raise HandoffAbort("public contract coverage insufficient")
        old["CONTRACTS"]=selected;new["CONTRACTS"]=selected
        start=time.monotonic();cycles=0;seal_count=0;expected=set();max_age=0
        while time.monotonic()-start<DURATION:
            wall=time.monotonic();tape.reset()
            raw,_=tape("/openApi/swap/v2/quote/ticker")
            CLOCK.stamp=time.time()
            a,_=old["ticker"]();b,_=new["ticker"]()
            if a!=b or set(a)!=set(selected):raise HandoffAbort("public ticker coverage mismatch")
            before=set(new["ACTIVE"])
            process(old,a);process(new,b);compare(old,new)
            if tape.errors:raise HandoffAbort("public quote error; no continuity claim")
            for eid in set(new["ACTIVE"])-before:
                if new["ACTIVE"][eid]["event_type"]!="NORMAL_CONTROL":expected.add(eid)
            ticks=tickers_for_paper(raw)
            with p.transaction():
                base.scan_fresh_signals(p,ticks)
                base.update_open_signals(p,ticks)
            rows=p.execute("SELECT event_id,side,capture_delay_ms FROM execution_learning_v1_signals").fetchall()
            actual={(r["event_id"],r["side"]) for r in rows}
            if actual!={(eid,side) for eid in expected for side in ("LONG","SHORT")}:
                raise HandoffAbort("Paper fresh-side coverage mismatch")
            max_age=max([max_age]+[r["capture_delay_ms"] for r in rows])
            if max_age>base.SIGNAL_MAX_AGE_SECONDS*1000:raise HandoffAbort("Paper signal exceeded existing expiry")
            # Actual cooperative writer seal/restore in disposable DB mid-stream.
            if cycles in ((10,480) if FULL_HORIZON else (10,)):
                generation=seal_drain(c,new["ACTIVE"],capture_runtime(new),new["save"])
                resumed=namespace(True,c,tape)
                if consume_drain(c,resumed,TICK)!=generation:raise HandoffAbort("generation mismatch")
                new=resumed;compare(old,new);seal_count+=1
                print("PUBLIC_SHADOW_HANDOFF_OK",json.dumps({"active":len(new["ACTIVE"]),"generation":generation}),flush=True)
            cycles+=1
            if cycles%4==0:print("PUBLIC_SHADOW_PROGRESS",json.dumps({"ticks":cycles,"active":len(new["ACTIVE"]),"matched_sides":len(actual),"request_count":tape.requests}),flush=True)
            elapsed=time.monotonic()-wall
            if elapsed>=TICK:raise HandoffAbort("public sampling cadence exceeded; continuity unproved")
            time.sleep(TICK-elapsed)
        if seal_count!=(2 if FULL_HORIZON else 1) or cycles<(960 if FULL_HORIZON else 20) or not expected:
            raise HandoffAbort("insufficient live shadow evidence (no eligible event or no completed handoff)")
        snapshots=sum(len(e["follow"]) for e in new["ACTIVE"].values())
        if not snapshots:raise HandoffAbort("no observed follow-up snapshots")
        finalized=c.execute("SELECT event_id,payload FROM market_research_v8_outcomes").fetchall()
        complete_horizon=0
        for eid,payload in finalized:
            if set(payload.get("follow",{}))!=set(map(str,new["FOLLOW"])):
                raise HandoffAbort("settled event without complete observed horizons")
            if eid in expected:complete_horizon+=1
        closed_paper=p.execute("SELECT count(*) AS n FROM execution_learning_v1_outcomes").fetchone()["n"]
        if FULL_HORIZON and (complete_horizon<1 or closed_paper<1):
            raise HandoffAbort("full-horizon real eligible evidence insufficient")
        print("PUBLIC_SHADOW_ACCEPTANCE",json.dumps({"same_input_ticks":cycles,"symbols":len(selected),
              "active_events":len(new["ACTIVE"]),"follow_snapshots":snapshots,"matched_paper_sides":len(expected)*2,
              "max_capture_delay_ms":max_age,"cooperative_restores":seal_count,"quote_requests":tape.requests,
              "full_horizon_mode":FULL_HORIZON,"settled_market_events":len(finalized),
              "eligible_complete_240m_events":complete_horizon,"paper_policy_outcomes":closed_paper,
              "production_writes":False,"orders":False,"legacy_export_verified":False}),flush=True)
if __name__=="__main__":
    if sys.argv[1:]==["--full-horizon"]:
        FULL_HORIZON=True
        DURATION=4*3600+12*60
        MAX_REQUESTS=12000
    elif sys.argv[1:]:
        raise SystemExit("unsupported argument")
    run()
