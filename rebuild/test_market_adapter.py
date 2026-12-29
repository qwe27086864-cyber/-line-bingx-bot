import copy
import time
import unittest
from datetime import datetime,timedelta,timezone
from rebuild.journal import Journal, MARKETS, Rejected, encode
from rebuild.market_adapter import MarketAdapter
from rebuild.test_journal import contract,BASE

def fixture_fetch(stamp,price=100):
    def fetch(path,p):
        if path.endswith("ticker"):
            data=[dict(symbol=s,lastPrice=price,bidPrice=price-.01,askPrice=price+.01,quoteVolume=20000000) for s in MARKETS]
        elif path.endswith("contracts"):
            data=[dict(symbol=s,status="TRADING") for s in MARKETS]
        elif path.endswith("klines"):
            sec=60 if p["interval"]=="1m" else 300
            end=int(stamp/1000//sec)*sec-sec
            data=[dict(time=(end-(p["limit"]-1-i)*sec)*1000,open=100,high=100.1,low=99.9,close=100,volume=100)
                  for i in range(p["limit"])]
            # Exercise actual pinned wick detector, not hand-injected decisions.
            if p["interval"]=="1m":
                data[-1].update(low=98,high=100.1,close=100.02,volume=350)
        elif path.endswith("depth"):
            data={"bids":[[price-.01,1000]],"asks":[[price+.01,1000]]}
        elif path.endswith("openInterest"):
            data={"openInterest":100000}
        elif path.endswith("premiumIndex"):
            data={"fundingRate":0.0001}
        else:raise ValueError("unexpected route")
        return {"code":0,"data":data},5
    return fetch

class Scanner(unittest.TestCase):
    def setup_journal(self):
        j=Journal(contract())
        self.addCleanup(j.close)
        return j
    def run_frame(self,a,seq,base=BASE):
        s=base+(seq-1)*15000
        return a.step_fixture(seq,s,s+100,s+200,fixture_fetch(s+100,100+(seq-1)*.01))
    def test_original_algorithm_restart_exact_same_input(self):
        ja,jb=self.setup_journal(),self.setup_journal()
        a,b=MarketAdapter(ja),MarketAdapter(jb)
        for seq in range(1,13):
            f,g=self.run_frame(a,seq),self.run_frame(b,seq)
            self.assertEqual(encode(f),encode(g))
            if seq==6:
                r=Journal(contract(),jb.schema);self.addCleanup(r.close)
                b=MarketAdapter(r)
        result=ja.recover()
        self.assertGreater(result["paired_intents"],0)
        self.assertGreater(sum(len(x["payload"]["follow"]) for x in result["frame"]["active"]),0)
        self.assertEqual(result["frame"]["seq"],12)
        print("REBUILD_PINNED_SCANNER_FIXTURE_OK frames=12 markets=12 events=%s paired_intents=%s restarts=1 actual_orders=false"%(result["events"],result["paired_intents"]),flush=True)
    def test_missing_fixture_quote_is_explicit_gap(self):
        j=self.setup_journal();a=MarketAdapter(j)
        fetch=fixture_fetch(BASE+100)
        def broken(path,p):
            if path.endswith("openInterest"):raise IOError("fixture quote unavailable")
            return fetch(path,p)
        with self.assertRaises(Rejected):a.step_fixture(1,BASE,BASE+100,BASE+200,broken)
        self.assertEqual(j.recover()["gap"][0],1)
        self.assertEqual(j.recover()["events"],0)
        with self.assertRaises(Rejected):MarketAdapter(j)
    def test_actual_original_paper_capture_uses_journal_events(self):
        # Real wall-clock near-now timestamps only for this disposable DB.
        # Inject observed synthetic quotes; use unchanged original Paper capture.
        import psycopg
        from psycopg import sql
        from psycopg.rows import dict_row
        from rebuild.journal import DSN
        import execution_learning_v5c_regime_memory as v5
        j=self.setup_journal();a=MarketAdapter(j)
        t=int(time.time()*1000)-500
        f=self.run_frame(a,1,t)
        expected={(eid,side) for eid,side in j.c.execute("SELECT event_id,side FROM paper_intents")}
        self.assertGreater(len(expected),0)
        c=psycopg.connect(DSN,autocommit=True,row_factory=dict_row)
        self.addCleanup(c.close)
        c.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(j.schema)))
        c.execute("""CREATE VIEW market_research_v8_events AS
            SELECT e.id AS event_id,to_timestamp((e.content::jsonb->>'decision_ms')::double precision/1000) AS created_at,
              e.content::jsonb->>'symbol' AS symbol,e.content::jsonb->>'event_type' AS event_type,
              e.content::jsonb->'payload' AS payload,(o.id IS NOT NULL) AS finalized
            FROM events e LEFT JOIN outcomes o USING(id)""")
        base=v5.base;base.init_db(c)
        prior=base.SERVICE_STARTED_AT
        base.SERVICE_STARTED_AT=datetime.now(timezone.utc)-timedelta(seconds=base.SIGNAL_MAX_AGE_SECONDS)
        ticks={s:{"last":float(q["last"]),"bid":float(q["bid"]),"ask":float(q["ask"]),"spread_pct":.02} for s,q in f["quotes"].items()}
        try:
            for _ in range(2):
                with c.transaction():base.scan_fresh_signals(c,ticks)
            rows=c.execute("SELECT event_id,side,capture_delay_ms FROM execution_learning_v1_signals").fetchall()
            self.assertEqual({(r["event_id"],r["side"]) for r in rows},expected)
            self.assertEqual(len(rows),len(expected))
            max_delay=max(r["capture_delay_ms"] for r in rows)
            self.assertLessEqual(max_delay,base.SIGNAL_MAX_AGE_SECONDS*1000)
            print("REBUILD_ORIGINAL_PAPER_FIXTURE_OK paired_captures=%s max_capture_ms=%s duplicate=0 actual_orders=false"%(len(rows),max_delay),flush=True)
        finally:base.SERVICE_STARTED_AT=prior
