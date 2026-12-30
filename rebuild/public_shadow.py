"""Independent 330-minute real public quote test for the rebuilt journal.

No secrets/production DB or order APIs. The old scanner reference and rebuilt
scanner share one bounded quote stream. All input gaps fail closed; synthetic
outputs never substitute for a live venue failure. This is NOT cutover proof.
"""
import json
import time
from datetime import datetime, timedelta, timezone
from psycopg import sql
from psycopg.rows import dict_row
import psycopg
import execution_learning_v5c_regime_memory as v5
from rebuild.journal import Contract, Journal, DSN, MARKETS, Rejected, transition, require, encode
from rebuild.market_adapter import MarketAdapter
from rebuild.public_quote_safe import SafeTape
from rebuild.test_journal import source_digest
from rebuild.source_guard import verify

ALLOWED={"/openApi/swap/v2/quote/contracts","/openApi/swap/v2/quote/ticker",
         "/openApi/swap/v3/quote/klines","/openApi/swap/v2/quote/depth",
         "/openApi/swap/v2/quote/openInterest","/openApi/swap/v2/quote/premiumIndex"}
from rebuild.public_horizon_gate import DURATION_FRAMES, passes as horizon_passes
class Reference:
    """Independent in-memory reference; only the new writer persists frames."""
    def __init__(self,contract):
        self.contract=contract;self.last=None;self.gap=None
    def recover(self):
        return {"frame":self.last,"gap":self.gap}
    def record_gap(self,seq,reason):
        self.gap=(seq,reason)
    def commit_frame(self,f):
        transition(self.contract,self.last,f);self.last=f

def paper_connection(j):
    c=psycopg.connect(DSN,autocommit=True,row_factory=dict_row)
    c.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(j.schema)))
    c.execute("""CREATE VIEW market_research_v8_events AS
        SELECT e.id AS event_id,to_timestamp((e.content::jsonb->>'decision_ms')::double precision/1000) AS created_at,
          e.content::jsonb->>'symbol' AS symbol,e.content::jsonb->>'event_type' AS event_type,
          e.content::jsonb->'payload' AS payload,(o.id IS NOT NULL) AS finalized
        FROM events e LEFT JOIN outcomes o USING(id)""")
    v5.base.init_db(c);v5.init_v5_tables(c)
    return c

def run():
    verify()
    # Use pinned Paper configuration; no extra tolerance or lowered TTL.
    base=v5.base
    contract=Contract("shadow-rebuild-public-12",source_digest(),base.SIGNAL_MAX_AGE_SECONDS*1000)
    tape=SafeTape(ALLOWED,MARKETS,15,12000,40,Rejected)
    j=Journal(contract);p=paper_connection(j)
    ref=MarketAdapter(Reference(contract),"public_bingx","public_12_bounded")
    candidate=MarketAdapter(j,"public_bingx","public_12_bounded")
    base.SERVICE_STARTED_AT=datetime.now(timezone.utc)
    start_mono=time.monotonic()
    start_wall=time.time_ns()//1000000
    max_capture=0;restores=0;matched=0;cycles=0
    try:
        for seq in range(1,DURATION_FRAMES+1):
            target=start_mono+(seq-1)*15
            wait=target-time.monotonic()
            if wait>0:time.sleep(wait)
            scheduled=start_wall+(seq-1)*15000
            tape.reset(deadline=target+15)
            def fetch(path,params):
                raw,lat=tape(path,params or None)
                # Restrict the public input universe to the same twelve markets.
                # Preserve every field of each selected row, never invent prices.
                if path.endswith(("/ticker","/contracts")):
                    data=raw["data"]
                    if isinstance(data,list):
                        selected=[x for x in data if isinstance(x,dict) and x.get("symbol") in MARKETS]
                        require(len(selected)==12 and {x["symbol"] for x in selected}==set(MARKETS),"incomplete public universe")
                        raw={**raw,"data":selected}
                    elif isinstance(data,dict):
                        keys=[k for k in ("list","data","symbols","contracts","tickers") if isinstance(data.get(k),list)]
                        require(len(keys)==1,"ambiguous public universe")
                        k=keys[0];selected=[x for x in data[k] if isinstance(x,dict) and x.get("symbol") in MARKETS]
                        require(len(selected)==12 and {x["symbol"] for x in selected}==set(MARKETS),"incomplete public universe")
                        raw={**raw,"data":{**data,k:selected}}
                    else:raise Rejected("invalid public universe")
                return raw,lat
            try:
                fetch("/openApi/swap/v2/quote/ticker",{})
                observed=time.time_ns()//1000000
                a=ref.step_public(seq,scheduled,observed,fetch)
                b=candidate.step_public(seq,scheduled,observed,fetch)
                # Capture timestamps differ because the writers run sequentially.
                # Everything else, including exact input and state, must match.
                require(encode({k:v for k,v in a.items() if k!="capture_ms"})==
                        encode({k:v for k,v in b.items() if k!="capture_ms"}),"public same-input scanner mismatch")
                require(tape.errors==0,"public quote error")
                ticks={s:{"last":float(q["last"]),"bid":float(q["bid"]),"ask":float(q["ask"]),
                          "spread_pct":(float(q["ask"])-float(q["bid"]))/((float(q["ask"])+float(q["bid"]))/2)*100}
                       for s,q in b["quotes"].items()}
                with p.transaction():
                    base.scan_fresh_signals(p,ticks)
                    base.update_open_signals(p,ticks)
                rows=p.execute("SELECT event_id,side,capture_delay_ms FROM execution_learning_v1_signals").fetchall()
                expected={(eid,side) for eid,side in j.c.execute("SELECT event_id,side FROM paper_intents")}
                actual={(r["event_id"],r["side"]) for r in rows}
                require(actual==expected and len(rows)==len(expected),"actual Paper pair missing/duplicated")
                max_capture=max([max_capture]+[r["capture_delay_ms"] or 0 for r in rows])
                require(max_capture<=contract.ttl_ms,"actual Paper capture exceeded TTL")
                matched=len(actual)
                if seq in (10,480):
                    resumed=MarketAdapter(j,"public_bingx","public_12_bounded")
                    require(encode(resumed.snapshot())==encode(candidate.snapshot()),"public restore differs")
                    candidate=resumed;restores+=1
                    print("REBUILD_PUBLIC_RESTORE_OK",json.dumps({"seq":seq,"active":len(b["active"])}),flush=True)
                require(time.monotonic()<target+15,"frame deadline exceeded")
                cycles=seq
                if seq%4==0:
                    print("REBUILD_PUBLIC_PROGRESS",json.dumps({"frames":seq,"market_coverage":12,"active":len(b["active"]),
                            "actual_paper_sides":matched,"max_capture_ms":max_capture,"requests":tape.requests,"restores":restores,
                            "recovered_quotes":tape.recovered}),flush=True)
            except Exception as ex:
                # Preserve gaps only where the proposed frame did not commit.
                # If the frame did commit but Paper failed, report a terminal
                # verification failure without pretending the batch succeeded.
                try:
                    row=j.c.execute("SELECT COALESCE(max(seq),0) FROM frames").fetchone()
                    if row[0]==seq-1:
                        j.record_gap(seq,"public validation terminated: "+type(ex).__name__)
                except Exception:pass
                print("REBUILD_PUBLIC_TERMINAL",json.dumps({"frame":seq,"completed_frames":cycles,"max_capture_ms":max_capture,
                      "actual_paper_sides":matched,"requests":tape.requests,"restores":restores,"recovered_quotes":tape.recovered,
                      "market_coverage":12 if cycles else 0,"error":type(ex).__name__}),flush=True)
                raise
        remaining=start_mono+DURATION_FRAMES*15-time.monotonic()
        if remaining>0:time.sleep(remaining)
        result=j.recover()
        eligible_240=0
        for raw, in j.c.execute("SELECT content FROM outcomes"):
            e=json.loads(raw)["payload"]
            require(set(e.get("follow",{}))=={"1","3","5","15","30","60","120","240"},"incomplete actual Market horizon")
            if e["event_type"]!="NORMAL_CONTROL":eligible_240+=1
        paper_outcomes=p.execute("SELECT count(*) AS n FROM execution_learning_v1_outcomes").fetchone()["n"]
        terminal={"frames":cycles,"markets":12,"actual_paper_sides":matched,
                  "max_capture_ms":max_capture,"restores":restores,"complete_240m_events":eligible_240,
                  "paper_policy_outcomes":paper_outcomes,"quote_requests":tape.requests,"recovered_quotes":tape.recovered,
                  "legacy_export_verified":False,"production_writes":False,"orders":False}
        if not horizon_passes(cycles,restores,eligible_240,paper_outcomes):
            print("REBUILD_PUBLIC_TERMINAL",json.dumps({**terminal,"error":"insufficient complete actual horizon evidence"}),flush=True)
            raise Rejected("insufficient complete actual horizon evidence")
        print("REBUILD_PUBLIC_ACCEPTANCE",json.dumps(terminal),flush=True)
    finally:
        p.close();j.close()
if __name__=="__main__":run()
