"""Exact pinned Market scanner, connected to the isolated rebuild journal.

Only an injected fixture or bounded public quote callback is accepted here; no private network connector, database
credentials, production launch, replay or trading. The pinned strategy source
is executed only above its server/main-loop boundary. A failed frame is never
replaced with stale data. Restore is from the complete new journal, not legacy.
"""
import copy
import random
from datetime import datetime, timezone
from market_handoff_manifest import capture_runtime, restore_runtime
from recorder_v2_clean_launcher import load_and_patch
from rebuild.journal import MARKETS, Rejected, encode, require

class Clock:
    stamp=0.0
    def time(self):
        return self.stamp

def denied(*args,**kwargs):
    raise Rejected("direct network/database operation denied")

class MarketAdapter:
    def __init__(self,journal,source="synthetic_fixture",profile="original_fixture_defaults", *, stdlib_only=False):
        require((source,profile) in (("synthetic_fixture","original_fixture_defaults"),("public_bingx","public_12_bounded")),"unsupported isolated source/profile")
        self.source=source
        self.profile=profile
        self.j=journal
        self.clock=Clock()
        self.failed=False
        path,src=load_and_patch()
        boundary='\nthreading.Thread(target=lambda:ThreadingHTTPServer(("0.0.0.0",PORT),W).serve_forever(),daemon=True).start()'
        require(src.count(boundary)==1,"pinned scanner boundary changed")
        ns={}
        isolated_src=src.split(boundary)[0]
        if stdlib_only:
            # The database driver is unused: all scanner DB hooks below fail
            # closed. On the stdlib-only research host, remove only this exact
            # import, not a single scanner decision or configuration.
            original_import="import os,json,time,statistics,threading,urllib.request,urllib.parse,urllib.error,random,psycopg\n"
            require(isolated_src.startswith(original_import),"exact pinned import changed")
            isolated_src=isolated_src.replace(original_import,original_import.replace(",psycopg",""),1)
            ns["psycopg"]=type("DisabledDatabaseDriver",(),{"connect":staticmethod(denied)})()
        exec(compile(isolated_src,path,"exec"),ns,ns)
        clock=self.clock
        class FixedDatetime(datetime):
            @classmethod
            def now(cls,tz=None):
                return datetime.fromtimestamp(clock.stamp,tz)
        ns.update(time=clock,datetime=FixedDatetime,random=random.Random(291226),DBURL="",TICK=15,
                  CONTRACTS=sorted(MARKETS),LAST_CONTRACT=0,lastscan=0,last_tick=0,
                  getj=denied,q=denied,dbc=denied,dbinit=denied,save=denied,finish=denied)
        if profile=="public_12_bounded":
            ns.update(DEEP=1,WICK_PER_MIN=3,NEG=1)
        self.ns=ns
        recovered=journal.recover()
        require(not recovered["gap"],"input gap: new shadow epoch required")
        self.last=recovered["frame"]
        if self.last:
            runtime=self.last["runtime"]
            require(runtime.get("source")==source and runtime.get("profile")==profile and "scanner" in runtime,"scanner checkpoint required")
            global_rng=random.getstate()
            try:
                restore_runtime(ns,runtime["scanner"])
                ns["random"].setstate(random.getstate())
            finally:
                random.setstate(global_rng)
            for e in self.last["active"]:
                ns["ACTIVE"][e["id"]]=copy.deepcopy(e["payload"])
            # The pinned scanner's rings shallow-reference mutable event fields.
            for ring in ("REC","CTRL"):
                for row in ns[ring]:
                    e=ns["ACTIVE"].get(row.get("id"))
                    if e:
                        for key,value in list(row.items()):
                            if isinstance(value,(dict,list)) and key in e and value==e[key]:
                                row[key]=e[key]
            require(encode(self.snapshot())==encode(runtime["scanner"]),"restored scanner runtime differs")
    def snapshot(self):
        state=capture_runtime(self.ns)
        state["rng"]=self.ns["random"].getstate()
        return copy.deepcopy(state)
    @staticmethod
    def wrap(e):
        return {"id":e["id"],"symbol":e["symbol"],"event_type":e["event_type"],
                "pattern_key":e["pattern_key"],"decision_ms":round(e["_t0"]*1000),
                "payload":copy.deepcopy(e)}
    def step_fixture(self,seq,scheduled_ms,observed_ms,capture_ms,fetch):
        require(self.source=="synthetic_fixture","public input cannot use a fixture clock")
        return self._step(seq,scheduled_ms,observed_ms,lambda:capture_ms,fetch)
    def step_public(self,seq,scheduled_ms,observed_ms,fetch):
        import time
        require(self.source=="public_bingx","fixture source cannot claim public observations")
        return self._step(seq,scheduled_ms,observed_ms,lambda:time.time_ns()//1000000,fetch)
    def _step(self,seq,scheduled_ms,observed_ms,capture_clock,fetch):
        require(not self.failed,"adapter must reopen from durable state after a failure")
        require(seq==(self.last["seq"]+1 if self.last else 1),"unexpected frame sequence")
        ns=self.ns
        self.clock.stamp=observed_ms/1000
        tape=[]; cache={}; faults=[]; finished=[]
        allowed={"/openApi/swap/v2/quote/contracts","/openApi/swap/v2/quote/ticker",
                 "/openApi/swap/v3/quote/klines","/openApi/swap/v2/quote/depth",
                 "/openApi/swap/v2/quote/openInterest","/openApi/swap/v2/quote/premiumIndex"}
        def getj(path,p=None,tries=1):
            try:
                require(path in allowed and set(p or {})<={"symbol","interval","limit"},"non-public input rejected")
                if p:require(p.get("symbol") in MARKETS,"unapproved market")
                key=encode([path,p or {}])
                if key not in cache:
                    raw,lat=fetch(path,p or {})
                    require(isinstance(raw,dict) and str(raw.get("code"))=="0" and "data" in raw,"missing or failed fixture quote")
                    require(type(lat) is int and lat>=0,"invalid input latency")
                    cache[key]=(copy.deepcopy(raw),lat)
                    tape.append({"path":path,"params":copy.deepcopy(p or {}),"response":copy.deepcopy(raw),"latency_ms":lat})
                return copy.deepcopy(cache[key])
            except Exception:
                faults.append(path)
                raise
        ns["getj"]=getj
        ns["save"]=lambda *args,**kwargs:None
        ns["finish"]=lambda e:finished.append(self.wrap(e))
        try:
            raw,_=getj("/openApi/swap/v2/quote/ticker")
            tick,_=ns["ticker"]()
            require(set(tick)==set(MARKETS),"missing ticker market")
            quotes={}
            for row in ns["data"](raw):
                s=row.get("symbol")
                if s in MARKETS:
                    require(s not in quotes and all(k in row for k in ("lastPrice","bidPrice","askPrice")),"ambiguous ticker")
                    quotes[s]={"last":str(row["lastPrice"]),"bid":str(row["bidPrice"]),"ask":str(row["askPrice"]),
                               "observed_ms":observed_ms}
            from rebuild.journal import check_quotes
            check_quotes(quotes,scheduled_ms,observed_ms,self.j.contract)
            before=set(ns["ACTIVE"])
            ns["last_tick"]=self.clock.stamp
            for s,x in tick.items():
                ns["H"][s].append((self.clock.stamp,x["p"]))
            done=[]
            for eid,e in list(ns["ACTIVE"].items()):
                if ns["upd"](e,tick[e["symbol"]]["p"]):
                    ns["finalize"](e)
                    done.append(eid)
            for eid in done:ns["ACTIVE"].pop(eid)
            if self.clock.stamp-ns["lastscan"]>=60:
                ns["scan"](tick);ns["lastscan"]=self.clock.stamp
            ns["STATE"]["ticks"]+=1
            require(not faults and not ns["STATE"]["errors"],"incomplete fixture quote or scanner error")
            active=[self.wrap(e) for e in ns["ACTIVE"].values()]
            frame={"seq":seq,"scheduled_ms":scheduled_ms,"observed_ms":observed_ms,"quotes":quotes,
                   "capture_ms":capture_clock(),"active":active,"new_events":[e for e in active if e["id"] not in before],
                   "finalized":finished,"runtime":{"source":self.source,"profile":self.profile,"scanner":self.snapshot(),"input_tape":tape}}
        except Exception as ex:
            self.failed=True
            self.j.record_gap(seq,"fixture input/scanner failed: "+type(ex).__name__)
            raise
        try:
            self.j.commit_frame(frame)
        except Rejected as ex:
            self.failed=True
            self.j.record_gap(seq,"frame validation failed: "+str(ex)[:180])
            raise
        except BaseException:
            # A DB failure is not a proven quote gap. Reopen from committed
            # state and reconcile the exact frame; never proceed from memory.
            self.failed=True
            raise
        self.last=frame
        return frame
