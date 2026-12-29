"""Full launcher lifecycle against disposable local PostgreSQL and synthetic quotes only."""
import ast
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import time
import unittest
import urllib.request
from datetime import datetime, timezone
import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from paper_handoff_v1 import CREATE_CHECKPOINT
import execution_learning_v5c_regime_memory as v5

DSN = "host=127.0.0.1 port=55437 dbname=postgres user=handoff_test_admin connect_timeout=3"
ROLE = "handoff_test_admin"

def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1",0))
        return s.getsockname()[1]

def new_schema():
    schema="handoff_runtime_"+str(time.time_ns())
    c=psycopg.connect(DSN,autocommit=True,row_factory=dict_row)
    assert c.execute("SELECT host(inet_server_addr()) AS host, inet_server_port() AS port, current_database() AS db").fetchone()=={"host":"127.0.0.1","port":55437,"db":"postgres"}
    c.execute(f"CREATE SCHEMA {schema}")
    c.execute(f"SET search_path TO {schema}")
    src=Path("market_research_recorder_v2.py").read_text()
    for node in ast.walk(ast.parse(src)):
        if isinstance(node,ast.Constant) and isinstance(node.value,str) and node.value.startswith("create table if not exists market_research_v8_"):
            c.execute(node.value)
    return c,schema

def launch(schema,port,code,**extra):
    env={**os.environ,"DATABASE_URL":DSN+" options=-csearch_path="+schema,"PORT":str(port),
         "HANDOFF_LEGACY_DRAINED":"1","HANDOFF_NEW_ROLE":ROLE,
         "HANDOFF_OLD_ROLE":"test_runtime_old_no_sessions","HANDOFF_LEGACY_CLIENT_ADDRS":"127.0.0.1",
         "EXEC_POLL_SECONDS":"0.25","EXEC_PRICE_POLL_SECONDS":"0.25","TICK_SEC":"3",
         **extra}
    # All outbound market-data HTTP in the child must fail if a synthetic boundary is missed.
    prefix="import urllib.request\ndef deny_network(*a,**k): raise RuntimeError('network prohibited in smoke test')\nurllib.request.urlopen=deny_network\n"
    return subprocess.Popen([sys.executable,"-u","-c",prefix+code],env=env,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True)

def wait_health(proc,port):
    until=time.monotonic()+12
    while time.monotonic()<until:
        if proc.poll() is not None:
            raise AssertionError("launcher exited: "+str(proc.stdout.read()))
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/health",timeout=1) as r:
                return json.load(r)
        except (OSError,ValueError):
            time.sleep(.15)
    raise AssertionError("launcher never became healthy")

def terminate(proc):
    if proc.poll() is None:proc.terminate()
    try:
        logs,_=proc.communicate(timeout=15)
    except subprocess.TimeoutExpired:
        proc.kill();logs,_=proc.communicate(timeout=5)
        raise AssertionError("graceful stop timed out: "+logs[-2000:])
    return proc.returncode,logs

class RuntimeSmoke(unittest.TestCase):
    def test_market_real_launcher_restore_and_sigterm(self):
        c,schema=new_schema()
        eid="market-runtime-synthetic"
        e={"id":eid,"symbol":"TEST-USDT","event_type":"TEST_EVENT","_t0":time.time(),"_next":0,"follow":{},"entries":{"market":{"px":100}}}
        c.execute("INSERT INTO market_research_v8_events(event_id,symbol,event_type,payload) VALUES(%s,%s,%s,%s)",(eid,e["symbol"],e["event_type"],Jsonb(e)))
        port=free_port()
        code="""import sys
import recorder_handoff_v1 as app
original=app.candidate_source
def fixture():
    path,src=original()
    old="tick,lat=ticker();now=time.time()"
    assert src.count(old)==1
    return path,src.replace(old,"tick,lat=({},0);now=time.time()",1)
app.candidate_source=fixture
sys.argv=["recorder_handoff_v1.py","run"]
app.main()
"""
        proc=launch(schema,port,code)
        try:
            h=wait_health(proc,port)
            self.assertEqual(h["status"],"ok")
            self.assertTrue(h["db_enabled"])
        finally:
            status,logs=terminate(proc)
            c.close()
        self.assertEqual(status,0,logs)
        self.assertIn("HANDOFF_RESTORE_AUDIT",logs)
        self.assertIn("HANDOFF_DRAIN_OK",logs)
        self.assertIn('"active_checkpointed":1',logs)
        with psycopg.connect(DSN+" options=-csearch_path="+schema) as r:
            self.assertEqual(r.execute("SELECT payload FROM market_research_v8_events WHERE event_id=%s",(eid,)).fetchone()[0],e)

    def test_paper_real_launcher_initial_capture_restart_and_dedup(self):
        c,schema=new_schema()
        base=v5.base
        base.init_db(c)
        v5.init_v5_tables(c)
        c.execute(CREATE_CHECKPOINT)
        seed="SYNTHETIC-COMPLETE"
        # Test-only verified ledger. No production rows or private API data.
        c.execute("INSERT INTO execution_discovery_v1_runs(run_id,started_at,finished_at) VALUES(%s,now(),now())",(seed,))
        c.execute("INSERT INTO execution_handoff_discovery_checkpoint_v1(run_id,completed_at) VALUES(%s,now())",(seed,))
        eid="paper-runtime-synthetic"
        now=datetime.now(timezone.utc)
        e={"id":eid,"symbol":"TEST-USDT","event_type":"TEST_EVENT","pattern_key":"TEST|UP|HIGH|LOW|TREND|MID|ASIA","time":now.isoformat(),"entries":{"market":{"px":100}}}
        c.execute("INSERT INTO market_research_v8_events(event_id,created_at,symbol,event_type,payload) VALUES(%s,%s,%s,%s,%s)",(eid,now,e["symbol"],e["event_type"],Jsonb(e)))
        code="""import execution_learning_v5c_regime_memory as v5
import paper_handoff_v1 as app
v5.base.get_all_tickers=lambda:{"TEST-USDT":{"last":100,"bid":99.9,"ask":100.1,"spread_pct":0.2}}
app.run()
"""
        try:
            for _ in range(2):
                port=free_port()
                proc=launch(schema,port,code)
                try:
                    h=wait_health(proc,port)
                    self.assertTrue(h["no_orders"])
                    self.assertEqual(c.execute("SELECT count(*) AS n FROM execution_learning_v1_signals WHERE event_id=%s",(eid,)).fetchone()["n"],2)
                finally:
                    status,logs=terminate(proc)
                self.assertEqual(status,0,logs)
                self.assertIn("PAPER_HANDOFF_CAPTURE_READY",logs)
                self.assertIn("PAPER_HANDOFF_DRAIN_OK",logs)
            self.assertEqual(c.execute("SELECT count(*) AS n FROM execution_discovery_v1_runs").fetchone()["n"],1)
            self.assertEqual(c.execute("SELECT run_id FROM execution_handoff_discovery_checkpoint_v1").fetchone()["run_id"],seed)
        finally:
            c.close()

if __name__=="__main__": unittest.main(verbosity=2)
