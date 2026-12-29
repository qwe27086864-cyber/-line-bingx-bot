"""Production-count *approximation*, entirely synthetic, disposable localhost PostgreSQL.
Measures capture during a real V5C discovery transaction, without changing thresholds.
No production data, passwords, APIs, or order submissions.
"""
import json
import resource
import threading
import time
import unittest
from datetime import datetime, timezone
import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
import execution_learning_v5c_regime_memory as v5
from handoff_safety import atomic_discovery
from paper_handoff_v1 import CREATE_CHECKPOINT, first_poll_floor, save_completion
from test_handoff_runtime_smoke import new_schema, DSN

N=3_250_000
S=465_000
E=480_000
base=v5.base

class Scale(unittest.TestCase):
    def test_capture_concurrent_with_discovery_on_millions_of_synthetic_rows(self):
        c,schema=new_schema()
        base.init_db(c)
        v5.init_v5_tables(c)
        c.execute(CREATE_CHECKPOINT)
        c.execute("CREATE INDEX ON market_research_v8_events(updated_at DESC,created_at) WHERE NOT finalized")
        print("Populating synthetic scale fixture (no production data)",flush=True)
        t0=time.monotonic()
        c.execute("""INSERT INTO execution_learning_v1_signals(event_id,side,symbol,event_type,pattern_key,signal_at,observed_entry_price,status,policy_state)
            SELECT 'syn-s-'||i,'LONG','TEST-USDT','TEST_EVENT','TEST|UP|HIGH|LOW|TREND|MID|ASIA',
                   now()-(i%%43200)*interval '1 minute',100,'CLOSED','{}'::jsonb FROM generate_series(1,%s)i""",(S,))
        c.execute("""INSERT INTO market_research_v8_events(event_id,created_at,updated_at,symbol,event_type,payload,finalized)
            SELECT 'syn-m-'||i,now()-interval '2 days',now()-interval '2 days','TEST-USDT','TEST_EVENT','{}'::jsonb,i<=%s-5000
            FROM generate_series(1,%s)i""",(E,E))
        c.execute("""INSERT INTO execution_learning_v1_outcomes(event_id,side,policy_id,symbol,event_type,pattern_key,signal_at,net_pct,capture_delay_ms)
           SELECT 'syn-o-'||i,
                  (ARRAY['LONG','SHORT'])[(i/6)%%2+1],
                  (ARRAY['H60','H120','H240','TP3_SL2_120','TP4_SL2P5_120','TP5_SL3_240','TP6_SL3_240'])[(i/12)%%7+1],
                  'TEST-USDT','TEST'||(i%%6),
                  'TEST'||(i%%6)||'|'||
                  'T'||((i/84)%%3)||'|'||'V'||((i/252)%%2)||'|'||'S'||((i/504)%%2)||'|'||
                  'R'||((i/1008)%%4)||'|'||'A'||((i/4032)%%3)||'|'||'L'||((i/12096)%%3),
                  now()-(i%%43200)*interval '1 minute',
                  CASE WHEN (i/36288)%%2=0 THEN -0.20 ELSE 0.05 END,100
           FROM generate_series(1,%s)i""",(N,))
        for tbl in ["execution_learning_v1_signals","execution_learning_v1_outcomes","market_research_v8_events"]:
            c.execute("ANALYZE "+tbl)
        print("SCALE_FIXTURE_READY",json.dumps({"outcomes":N,"signals":S,"market_events":E,"seconds":round(time.monotonic()-t0,2)}),flush=True)
        err=[]; done=[]; started=threading.Event(); stop=threading.Event()
        def learn():
            try:
                with psycopg.connect(DSN+" options=-csearch_path="+schema,autocommit=True,row_factory=dict_row) as l:
                    l.execute("SET work_mem='16MB'")
                    def operation(db):
                        started.set()
                        return base.run_discovery(db)
                    done.append(atomic_discovery(l,operation,stop,save_completion))
            except BaseException as e:err.append(repr(e))
        worker=threading.Thread(target=learn)
        worker.start()
        delays=[]
        try:
            self.assertTrue(started.wait(10))
            for i in range(10):
                if not worker.is_alive() and i==0: self.fail("did not exercise concurrent discovery")
                now=datetime.now(timezone.utc)
                eid="scale-fresh-"+str(i)
                payload={"id":eid,"symbol":"TEST-USDT","event_type":"TEST_EVENT","pattern_key":"TEST|UP|HIGH|LOW|TREND|MID|ASIA","time":now.isoformat(),"entries":{"market":{"px":100}}}
                c.execute("INSERT INTO market_research_v8_events(event_id,created_at,symbol,event_type,payload) VALUES(%s,%s,%s,%s,%s)",(eid,now,"TEST-USDT","TEST_EVENT",Jsonb(payload)))
                tickers={"TEST-USDT":{"last":100,"bid":99.9,"ask":100.1,"spread_pct":0.2}}
                base.SERVICE_STARTED_AT=first_poll_floor(base.now_utc(),base.SIGNAL_MAX_AGE_SECONDS)
                c.execute("SET statement_timeout='5000ms'")
                t=time.monotonic()
                with c.transaction():base.scan_fresh_signals(c,tickers)
                delays.append(time.monotonic()-t)
                self.assertEqual(c.execute("SELECT count(*) AS n FROM execution_learning_v1_signals WHERE event_id=%s",(eid,)).fetchone()["n"],2)
                self.assertLess(delays[-1],base.SIGNAL_MAX_AGE_SECONDS)
                time.sleep(.5)
        finally:
            c.execute("SET statement_timeout=0")
            worker.join(900)
            c.close()
        self.assertFalse(worker.is_alive(),"scale discovery incomplete")
        self.assertFalse(err,err)
        self.assertEqual(len(done),1)
        self.assertEqual(done[0]["source_n"],N)
        peak=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss/1024
        print("SCALE_ACCEPTANCE",json.dumps({"outcomes":N,"captured_sides":20,"max_capture_seconds":round(max(delays),3),"python_peak_rss_mib":round(peak,1),"discovery_candidates":done[0].get("retained")}),flush=True)
        self.assertLess(peak,512,"Python peak RSS exceeds 512 MiB (not a total service-memory guarantee)")

if __name__=="__main__":unittest.main(verbosity=2)
