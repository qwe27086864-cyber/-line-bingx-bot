"""Isolated PostgreSQL integration tests. Never reads a production DSN.
Only synthetic fixtures, no network market queries, no orders."""
import ast
import json
import os
import threading
import time
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import patch
from pathlib import Path
import psycopg
from psycopg.rows import dict_row, tuple_row
from psycopg.types.json import Jsonb
from handoff_safety import *
from recorder_handoff_v1 import candidate_source
from paper_handoff_v1 import CREATE_CHECKPOINT, first_poll_floor, save_completion, atomic_discovery
import execution_learning_v5c_regime_memory as v5

BASE = "host=127.0.0.1 port=55437 dbname=postgres"
ADMIN = "handoff_test_admin"
SCHEMA = "handoff_isolated_" + str(time.time_ns())
base = v5.base
def connect(role=ADMIN, rows=None):
    c=psycopg.connect(BASE,user=role,autocommit=True,row_factory=rows or tuple_row,connect_timeout=3,client_encoding="UTF8")
    with c.cursor(row_factory=tuple_row) as cur:
        cur.execute("SELECT host(inet_server_addr()), inet_server_port(), current_database()")
        assert cur.fetchone()==("127.0.0.1",55437,"postgres")
    c.execute("SET search_path TO " + SCHEMA)
    return c

def scalar(c,sql,args=()):
    r=c.execute(sql,args).fetchone()
    return next(iter(r.values())) if isinstance(r,dict) else r[0]

def event(eid,age=0):
    t=datetime.now(timezone.utc)-timedelta(seconds=age)
    return dict(id=eid,symbol="TEST-USDT",event_type="TEST_EVENT",pattern_key="TEST|UP|HIGH|LOW|TREND|MID|ASIA",time=t.isoformat(),_t0=t.timestamp(),_next=0,follow={},entries={"market":{"px":100,"net":1.0,"mfe":1.5,"mae":-0.5}},success=True)

class Integration(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.c=connect()
        cls.c.execute("CREATE SCHEMA " + SCHEMA)
        cls.c.execute("DO $$ BEGIN CREATE ROLE handoff_old LOGIN; EXCEPTION WHEN duplicate_object THEN NULL; END $$")
        cls.c.execute("DO $$ BEGIN CREATE ROLE handoff_new LOGIN; EXCEPTION WHEN duplicate_object THEN NULL; END $$")
        cls.c.execute("GRANT USAGE ON SCHEMA " + SCHEMA + " TO handoff_new, handoff_old")
        # Original production table declarations, extracted without starting its loop.
        original=Path("market_research_recorder_v2.py").read_text()
        for node in ast.walk(ast.parse(original)):
            if isinstance(node,ast.Constant) and isinstance(node.value,str) and node.value.startswith("create table if not exists market_research_v8_"):
                cls.c.execute(node.value)
        _,src=candidate_source()
        funcs=[n for n in ast.parse(src).body if isinstance(n,ast.FunctionDef) and n.name in ("save","finish")]
        ns=dict(DBURL=True,q=cls.c.execute,dbc=lambda:cls.c,json=json,HandoffAbort=HandoffAbort)
        exec(compile(ast.Module(body=funcs,type_ignores=[]),"<candidate SQL>","exec"),ns)
        cls.ns=ns
        cls.p=connect(rows=dict_row)
        base.init_db(cls.p)
        v5.init_v5_tables(cls.p)
        cls.p.execute(CREATE_CHECKPOINT)
    @classmethod
    def tearDownClass(cls):
        cls.p.close(); cls.c.close()
    def test_01_market_atomic_and_immutable(self):
        e=event("market-ok")
        self.ns["save"](e)
        self.ns["finish"](e)
        self.assertTrue(scalar(self.c,"SELECT finalized FROM market_research_v8_events WHERE event_id='market-ok'"))
        self.assertEqual(scalar(self.c,"SELECT count(*) FROM market_research_v8_outcomes WHERE event_id='market-ok'"),1)
        with self.assertRaises(HandoffAbort):self.ns["save"](dict(e,success=False))
        self.assertTrue(scalar(self.c,"SELECT (payload->>'success')::bool FROM market_research_v8_events WHERE event_id='market-ok'"))
    def test_02_market_duplicate_outcome_rolls_back(self):
        e=event("market-conflict")
        self.ns["save"](e)
        self.c.execute("INSERT INTO market_research_v8_outcomes(event_id,payload) VALUES (%s,%s)",(e["id"],Jsonb({"sentinel":True})))
        with self.assertRaises(HandoffAbort): self.ns["finish"](e)
        self.assertFalse(scalar(self.c,"SELECT finalized FROM market_research_v8_events WHERE event_id='market-conflict'"))
        self.assertEqual(scalar(self.c,"SELECT payload FROM market_research_v8_outcomes WHERE event_id='market-conflict'"),{"sentinel":True})
    def test_03_role_fencing_and_real_locks(self):
        with patch.dict(os.environ,{"HANDOFF_LEGACY_DRAINED":"1","HANDOFF_OLD_ROLE":"handoff_old","HANDOFF_NEW_ROLE":"handoff_new","HANDOFF_LEGACY_CLIENT_ADDRS":"127.0.0.1"}):
            with connect("handoff_old") as old, connect("handoff_new") as new:
                # Non-superuser without stats visibility must fail closed even if IP hidden.
                with self.assertRaises(HandoffAbort): legacy_guard(new)
            with connect("handoff_new") as a, connect("handoff_new") as b:
                take_writer(a,MARKET_LOCK)
                with self.assertRaises(HandoffAbort): take_writer(b,MARKET_LOCK)
                a.close()
                take_writer(b,MARKET_LOCK)
    def test_04_paper_fresh_and_expired_dedup(self):
        self.c.execute("UPDATE market_research_v8_events SET finalized=true WHERE event_id IN ('market-ok','market-conflict')")
        for eid,age in [("paper-fresh",0),("paper-expired",base.SIGNAL_MAX_AGE_SECONDS+10)]:
            e=event(eid,age)
            self.c.execute("INSERT INTO market_research_v8_events(event_id,created_at,symbol,event_type,payload) VALUES(%s,%s,%s,%s,%s)",(eid,datetime.fromisoformat(e["time"]),e["symbol"],e["event_type"],Jsonb(e)))
        base.SERVICE_STARTED_AT=first_poll_floor(base.now_utc(),base.SIGNAL_MAX_AGE_SECONDS)
        tickers={"TEST-USDT":{"last":100,"bid":99.9,"ask":100.1,"spread_pct":0.2}}
        with self.p.transaction(): self.assertEqual(base.scan_fresh_signals(self.p,tickers),2)
        with self.p.transaction(): self.assertEqual(base.scan_fresh_signals(self.p,tickers),0)
        self.assertEqual(scalar(self.p,"SELECT count(*) FROM execution_learning_v1_signals WHERE event_id='paper-expired'"),0)
        self.p.execute("UPDATE execution_learning_v1_signals SET signal_at=now()-interval '241 minutes' WHERE event_id='paper-fresh'")
        with self.p.transaction(): self.assertEqual(base.update_open_signals(self.p,tickers),2)
        self.assertEqual(scalar(self.p,"SELECT count(*) FROM execution_learning_v1_outcomes WHERE event_id='paper-fresh'"),2*len(base.POLICIES))
        with self.p.transaction(): self.assertEqual(base.update_open_signals(self.p,tickers),0)
    def test_05_discovery_atomic_real(self):
        # Synthetic cross-month outcomes with no expected real-world promotion.
        self.p.execute("""INSERT INTO execution_learning_v1_outcomes(event_id,side,policy_id,symbol,event_type,pattern_key,signal_at,net_pct,capture_delay_ms)
        SELECT 'fixture-'||i,'LONG','H60','TEST-USDT','TEST_EVENT','TEST|UP|HIGH|LOW|TREND|MID|ASIA',now()-i*interval '12 hours',CASE WHEN i%2=0 THEN 0.1 ELSE -0.2 END,100 FROM generate_series(1,80)i""")
        stop=threading.Event()
        result=atomic_discovery(self.p,base.run_discovery,stop,save_completion)
        self.assertEqual(scalar(self.p,"SELECT run_id FROM execution_handoff_discovery_checkpoint_v1"),result["run_id"])
        runs=scalar(self.p,"SELECT count(*) FROM execution_discovery_v1_runs")
        self.assertIn("v5_regime_memory",result)
        self.assertEqual(result["source_n"],94)
        self.assertEqual(result.get("live_candidates"),0)
        stop.set()
        with self.assertRaises(HandoffAbort): atomic_discovery(self.p,base.run_discovery,stop,save_completion)
        self.assertEqual(scalar(self.p,"SELECT count(*) FROM execution_discovery_v1_runs"),runs)
        self.assertEqual(scalar(self.p,"SELECT run_id FROM execution_handoff_discovery_checkpoint_v1"),result["run_id"])

    def test_06_capture_while_learning_transaction_open(self):
        ready=threading.Event(); release=threading.Event(); stop=threading.Event()
        errors=[]
        with connect(rows=dict_row) as learner:
            def op(c):
                r=base.run_discovery(c)
                ready.set()
                if not release.wait(5): raise RuntimeError("timeout")
                return r
            def work():
                try: atomic_discovery(learner,op,stop,save_completion)
                except BaseException as exc: errors.append(type(exc).__name__)
            t=threading.Thread(target=work)
            t.start()
            try:
                self.assertTrue(ready.wait(5))
                self.p.execute("SET statement_timeout='1200ms'")
                e=event("paper-during-learning")
                self.c.execute("INSERT INTO market_research_v8_events(event_id,symbol,event_type,payload) VALUES(%s,%s,%s,%s)",(e["id"],e["symbol"],e["event_type"],Jsonb(e)))
                tickers={"TEST-USDT":{"last":100,"bid":99.9,"ask":100.1,"spread_pct":0.2}}
                base.SERVICE_STARTED_AT=first_poll_floor(base.now_utc(),base.SIGNAL_MAX_AGE_SECONDS)
                with self.p.transaction(): self.assertEqual(base.scan_fresh_signals(self.p,tickers),2)
                self.assertEqual(scalar(self.p,"SELECT count(*) FROM execution_learning_v1_signals WHERE event_id='paper-during-learning'"),2)
                self.assertTrue(t.is_alive())
            finally:
                release.set()
                t.join(6)
                self.p.execute("SET statement_timeout=0")
            self.assertFalse(t.is_alive())
            self.assertFalse(errors)

if __name__=="__main__": unittest.main(verbosity=2)
