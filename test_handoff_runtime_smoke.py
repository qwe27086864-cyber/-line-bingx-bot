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
from collections import defaultdict, deque
from market_handoff_manifest import capture_runtime, consume_drain, seal_drain, _decode, TABLE
from handoff_safety import HandoffAbort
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
         "EXEC_POLL_SECONDS":"0.25","EXEC_PRICE_POLL_SECONDS":"0.25","TICK_SEC":"15",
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

def synthetic_ns():
    now=time.time()
    return {"ACTIVE":{},"H":defaultdict(lambda:deque(maxlen=320),{"TEST-USDT":deque([(now-5,101.25)],maxlen=320)}),
            "LAST":{"TEST-USDT":now-3},"LAST_WICK_BAR":{"TEST-USDT":123.0},
            "PAT":defaultdict(dict,{"TEST": {"n":7,"wins":3,"sum_net":1.25}}),
            "REC":deque([{"id":"recent-synthetic"}],maxlen=200),"FIN":deque(maxlen=100),"CTRL":deque(maxlen=100),
            "FOLLOW_CACHE":{("TEST-USDT",123):{"oi":12}},"CONTRACTS":["TEST-USDT"],"LAST_CONTRACT":now-5,
            "ROT":17,"lastscan":now,"last_tick":now,
            "STATE":{"ticks":8,"events":4,"controls":1,"final":2,"wick_symbols_scanned":20}}

def synthetic_seal(c,e,ns):
    # Only a fixture that owns a known complete in-memory state can seed a first seal.
    # Never infer a production seed from SQL rows.
    old=c.row_factory
    c.row_factory=psycopg.rows.tuple_row
    try:
        return seal_drain(c,{e["id"]:e},capture_runtime(ns),lambda _:None)
    finally:c.row_factory=old

def fixture_event(c):
    e={"id":"market-runtime-synthetic","symbol":"TEST-USDT","event_type":"TEST_EVENT","_t0":time.time(),"_next":0,"follow":{},"entries":{"market":{"px":100,"mfe":1.2345,"mae":-0.9876}}}
    c.execute("INSERT INTO market_research_v8_events(event_id,symbol,event_type,payload) VALUES(%s,%s,%s,%s)",(e["id"],e["symbol"],e["event_type"],Jsonb(e)))
    return e

class ManifestIntegration(unittest.TestCase):
    def case(self, mode):
        c,schema=new_schema()
        try:
            e=fixture_event(c)
            ns=synthetic_ns()
            c.row_factory=psycopg.rows.tuple_row
            if mode=="missing":
                with self.assertRaises(HandoffAbort):consume_drain(c,ns,15)
                return
            synthetic_seal(c,e,ns)
            if mode=="tamper":
                c.execute("UPDATE market_research_v8_events SET payload=jsonb_set(payload,'{entries,market,mfe}','9') WHERE event_id=%s",(e["id"],))
            elif mode=="extra":
                c.execute("INSERT INTO market_research_v8_events(event_id,payload) VALUES('unmatched','{}')")
            elif mode=="checksum":
                c.execute(f"UPDATE {TABLE} SET sha256='bad'")
            elif mode=="stale":
                with self.assertRaises(HandoffAbort):consume_drain(c,ns,15,now=time.time()+30)
                return
            elif mode=="dirty":
                self.assertEqual(consume_drain(c,ns,15),1)
                self.assertEqual(c.execute(f"SELECT phase FROM {TABLE}").fetchone()[0],"RUNNING")
            with self.assertRaises(HandoffAbort):consume_drain(c,synthetic_ns(),15)
        finally:c.close()
    def test_missing_manifest(self):self.case("missing")
    def test_tampered_event(self):self.case("tamper")
    def test_unmatched_event(self):self.case("extra")
    def test_checksum(self):self.case("checksum")
    def test_stale_quote(self):self.case("stale")
    def test_dirty_never_reused(self):self.case("dirty")
    def test_representative_active_set_and_history_capacity(self):
        from recorder_handoff_v1 import candidate_source
        c,schema=new_schema()
        try:
            c.row_factory=psycopg.rows.tuple_row
            c.execute("CREATE INDEX ON market_research_v8_events(updated_at DESC) WHERE NOT finalized")
            _,src=candidate_source()
            save_node=next(n for n in ast.parse(src).body if isinstance(n,ast.FunctionDef) and n.name=="save")
            funcs=dict(DBURL=True,q=c.execute,json=json,HandoffAbort=HandoffAbort)
            exec(compile(ast.Module(body=[save_node],type_ignores=[]),"<synthetic-save>","exec"),funcs)
            active={};now=time.time()
            for i in range(2500):
                eid=f"synthetic-volume-{i}"
                active[eid]={"id":eid,"symbol":"TEST-USDT","event_type":"SYNTHETIC","_t0":now,"_next":0,
                             "follow":{},"entries":{"market":{"px":100+i/100,"mfe":1.25,"mae":-.875},
                             **{f"synthetic-entry-{j}":{"px":100,"mfe":1.2,"mae":-.9} for j in range(7)}}}
            with c.transaction():
                for e in active.values():funcs["save"](e)
                c.execute("INSERT INTO market_research_v8_events(event_id,payload,finalized) VALUES('historical',%s,true)",(Jsonb({"immutable":True}),))
            ns=synthetic_ns()
            for j in range(600):
                ns["H"][f"SYN-{j}"].extend((now-15*(319-k),100+j/10+k/1000) for k in range(320))
            ns["last_tick"]=time.time()
            t0=time.monotonic()
            self.assertEqual(seal_drain(c,active,capture_runtime(ns),funcs["save"]),1)
            elapsed=time.monotonic()-t0
            restored=synthetic_ns()
            self.assertEqual(consume_drain(c,restored,15),1)
            self.assertEqual(restored["ACTIVE"],active)
            self.assertEqual(restored["H"],ns["H"])
            self.assertEqual(c.execute("SELECT payload FROM market_research_v8_events WHERE event_id='historical'").fetchone()[0],{"immutable":True})
            print("MARKET_MANIFEST_SCALE",json.dumps({"active_events":len(active),"history_points":600*320,
                    "seal_seconds":round(elapsed,3),"seal_and_restore_seconds":round(time.monotonic()-t0,3)}),flush=True)
            self.assertLess(time.monotonic()-t0,15)
        finally:c.close()
    def test_restore_keeps_shared_active_ring_fields(self):
        c,schema=new_schema()
        try:
            e=fixture_event(c);ns=synthetic_ns()
            ns["REC"].append({k:v for k,v in e.items() if not k.startswith("_")})
            c.row_factory=psycopg.rows.tuple_row
            synthetic_seal(c,e,ns)
            resumed=synthetic_ns();consume_drain(c,resumed,15)
            resumed["ACTIVE"][e["id"]]["entries"]["market"]["mfe"]=9.5
            self.assertEqual(resumed["REC"][-1]["entries"]["market"]["mfe"],9.5)
        finally:c.close()
    def test_active_processing_order_and_follow_cache(self):
        # Real PG may return a different row order after checkpointing. Force
        # that legal ordering to reproduce the old manifest bug, then execute
        # the actual deployed follow_ctx with simultaneous synthetic horizons.
        from unittest.mock import patch
        import market_handoff_manifest as manifest
        from recorder_handoff_v1 import candidate_source
        c,schema=new_schema()
        try:
            c.row_factory=psycopg.rows.tuple_row
            _,src=candidate_source()
            save_node=next(n for n in ast.parse(src).body if isinstance(n,ast.FunctionDef) and n.name=="save")
            ns=dict(DBURL=True,q=c.execute,json=json,HandoffAbort=HandoffAbort)
            exec(compile(ast.Module(body=[save_node],type_ignores=[]),"<order-save>","exec"),ns)
            now=time.time();active={}
            for eid,symbol in (("z-event","Z-USDT"),("a-event","A-USDT"),("m-event","M-USDT")):
                e={"id":eid,"symbol":symbol,"event_type":"SYNTHETIC","_t0":now-60,
                   "_next":0,"follow":{},"entries":{"market":{"px":100}}}
                active[eid]=e;ns["save"](e)
            old=synthetic_ns();old["ACTIVE"]=active
            seal_drain(c,active,capture_runtime(old),ns["save"])
            resumed=synthetic_ns()
            real_rows=manifest._rows
            def reordered(conn,ids):
                found=real_rows(conn,ids)
                return dict(sorted(found.items()))
            with patch.object(manifest,"_rows",side_effect=reordered):
                consume_drain(c,resumed,15)
            self.assertEqual(list(resumed["ACTIVE"]),list(active))
            self.assertEqual(resumed["ACTIVE"],active)
            from recorder_v2_clean_launcher import load_and_patch
            _,raw=load_and_patch()
            ctx_node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name=="follow_ctx")
            def run_ctx(events):
                import statistics
                quotes=[]
                def kl(sym,*args):
                    quotes.append(sym)
                    return [[0,1,1,1,1,10] for _ in range(25)],3
                ctx={"time":type("Clock",(),{"time":lambda self:now})(),"statistics":statistics,
                     "iso":lambda:"fixture","FOLLOW_CACHE":{},"kl":kl,
                     "depth":lambda s:({"imbalance_10":0.2,"spread_pct":0.01},2),
                     "oi_fun":lambda s:(100,0.01,2,2)}
                exec(compile(ast.Module(body=[ctx_node],type_ignores=[]),"<deployed-follow-ctx>","exec"),ctx)
                for e in events.values():ctx["follow_ctx"](e["symbol"])
                return quotes,ctx["FOLLOW_CACHE"]
            expected=run_ctx(active)
            self.assertNotEqual(run_ctx(dict(sorted(active.items()))),expected)
            self.assertEqual(run_ctx(resumed["ACTIVE"]),expected)
            print("MARKET_ACTIVE_ORDER_REGRESSION_OK events=3 reordered_db_rows=true same_follow_cache=true",flush=True)
        finally:c.close()
    def test_invalid_or_missing_processing_order_blocks_resume(self):
        from market_handoff_manifest import _encode
        c,schema=new_schema()
        try:
            e=fixture_event(c);c.row_factory=psycopg.rows.tuple_row
            ns=synthetic_ns();synthetic_seal(c,e,ns)
            row=c.execute(f"SELECT content,sha256 FROM {TABLE}").fetchone()
            body=_decode(*row)
            for mode in ("missing","duplicate","extra","v2"):
                bad=json.loads(json.dumps(body))
                if mode=="missing":bad.pop("active_order")
                if mode=="duplicate":bad["active_order"]=[e["id"],e["id"]]
                if mode=="extra":bad["active_order"]=["not-existing"]
                if mode=="v2":bad["version"]=2
                content,sha=_encode(bad)
                c.execute(f"UPDATE {TABLE} SET content=%s,sha256=%s",(content,sha))
                with self.assertRaises(HandoffAbort):consume_drain(c,synthetic_ns(),15)
                self.assertEqual(c.execute(f"SELECT phase FROM {TABLE}").fetchone()[0],"DRAINED")
        finally:c.close()
    def test_atomic_seal_rollback(self):
        c,schema=new_schema()
        try:
            e=fixture_event(c);ns=synthetic_ns()
            c.row_factory=psycopg.rows.tuple_row
            synthetic_seal(c,e,ns);consume_drain(c,ns,15)
            def bad_save(event):
                c.execute("UPDATE market_research_v8_events SET payload='{}' WHERE event_id=%s",(event["id"],))
            with self.assertRaises(HandoffAbort):seal_drain(c,{e["id"]:e},capture_runtime(ns),bad_save)
            self.assertEqual(c.execute("SELECT payload FROM market_research_v8_events WHERE event_id=%s",(e["id"],)).fetchone()[0],e)
            self.assertEqual(c.execute(f"SELECT phase FROM {TABLE}").fetchone()[0],"RUNNING")
        finally:c.close()

class RuntimeSmoke(unittest.TestCase):
    def test_market_real_launcher_restore_and_sigterm(self):
        c,schema=new_schema()
        e=fixture_event(c);eid=e["id"]
        ns=synthetic_ns()
        synthetic_seal(c,e,ns)
        code="""import sys
import recorder_handoff_v1 as app
original=app.candidate_source
def fixture():
    path,src=original()
    old="tick,lat=ticker();now=time.time()"
    assert src.count(old)==1
    return path,src.replace(old,'tick,lat=({"OTHER-USDT":{"p":99,"qv":100}},0);now=time.time()',1)
app.candidate_source=fixture
sys.argv=["recorder_handoff_v1.py","run"]
app.main()
"""
        try:
            for generation in (1,2):
                port=free_port()
                proc=launch(schema,port,code)
                try:
                    h=wait_health(proc,port)
                    self.assertEqual(h["status"],"ok")
                    self.assertTrue(h["db_enabled"])
                    self.assertGreaterEqual(h["state"]["ticks"],8+generation)
                    self.assertEqual(c.execute(f"SELECT phase FROM {TABLE}").fetchone()["phase"],"RUNNING")
                finally:
                    status,logs=terminate(proc)
                self.assertEqual(status,0,logs)
                self.assertIn("HANDOFF_RESTORE_AUDIT",logs)
                self.assertIn("HANDOFF_DRAIN_OK",logs)
                self.assertIn('"active_checkpointed":1',logs)
                row=c.execute(f"SELECT phase,generation,content,sha256 FROM {TABLE}").fetchone()
                self.assertEqual((row["phase"],row["generation"]),("DRAINED",generation+1))
                state=_decode(row["content"],row["sha256"])["runtime"]
                self.assertEqual(state["LAST"],ns["LAST"])
                self.assertEqual(state["LAST_WICK_BAR"],ns["LAST_WICK_BAR"])
                self.assertEqual(state["ROT"],17)
                self.assertEqual(state["PAT"],ns["PAT"])
                self.assertEqual(state["REC"],list(ns["REC"]))
                self.assertEqual(state["H"]["TEST-USDT"],[list(t) for t in ns["H"]["TEST-USDT"]])
                self.assertEqual(c.execute("SELECT payload FROM market_research_v8_events WHERE event_id=%s",(eid,)).fetchone()["payload"],e)
        finally:c.close()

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
