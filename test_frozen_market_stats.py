"""Pinned deployed clean launcher and candidate audit-table preservation.

Only a disposable loopback test PostgreSQL with synthetic rows is permitted.
No production role, schema, DB URL, endpoint, or order API is used.
"""
import ast
import hashlib
import json
import time
import unittest
from collections import defaultdict,deque
from datetime import datetime,timezone
from pathlib import Path

import psycopg
from psycopg import sql
from psycopg.errors import InsufficientPrivilege

from recorder_v2_clean_launcher import load_and_patch
from recorder_handoff_frozen_stats import AUDIT_TABLES, assert_frozen_stats, frozen_source
from market_handoff_manifest import capture_runtime, seal_drain, consume_drain
from handoff_safety import HandoffAbort

DSN="host=127.0.0.1 port=55437 dbname=postgres connect_timeout=3"
ADMIN="handoff_test_admin"
PINNED=Path(".frozen-market-deployed")
BASE_FILES=("market_research_recorder_v2.py","recorder_v2_clean_launcher.py","linear_notional_v2_launcher.py")
RAW_TABLES=("market_research_v8_events","market_research_v8_outcomes","market_research_v8_heartbeat")

def connect(user=ADMIN,schema=None):
    c=psycopg.connect(DSN,user=user,autocommit=True)
    if c.execute("SELECT host(inet_server_addr()),inet_server_port(),current_database()").fetchone()!=("127.0.0.1",55437,"postgres"):
        c.close();raise RuntimeError("not the disposable fixture")
    if schema:
        c.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(schema)))
    return c

def snapshot(c,schema):
    # Tiny test fixtures only. Do not run a full historical table hash on a
    # busy production DB without a separately reviewed snapshot/IO plan.
    result={}
    for name in AUDIT_TABLES:
        oid=c.execute("SELECT to_regclass(%s)::oid",(schema+"."+name,)).fetchone()[0]
        rows=c.execute(sql.SQL("SELECT to_jsonb(t)::text FROM {}.{} t ORDER BY to_jsonb(t)::text")
                       .format(sql.Identifier(schema),sql.Identifier(name))).fetchall()
        result[name]=(oid,len(rows),hashlib.sha256(json.dumps(rows).encode()).hexdigest())
    return result

def sample(eid):
    now=datetime.now(timezone.utc)
    return {"id":eid,"symbol":"TEST-USDT","event_type":"TEST_EVENT","pattern_key":"TEST|UP|VH|SPL|MIXED|ATRM|ASIA",
            "_t0":now.timestamp(),"_next":0,"decision_time":now.isoformat(),
            "success":True,"entries":{"market":{"px":100,"net":1.0,"mfe":1.5,"mae":-0.5}}}

def namespace(conn,src,schema=None):
    # Execute original functions only; no module top-level loop or network.
    wanted={"dbinit","coarse_tables","save","finish"}
    f=[n for n in ast.parse(src).body if isinstance(n,ast.FunctionDef) and n.name in wanted]
    now=time.time()
    ns={"DBURL":True,"dbc":lambda:conn,"q":conn.execute,"json":json,"time":time,
        "log":lambda *args:None,"HandoffAbort":HandoffAbort,"consume_drain":consume_drain,
        "assert_frozen_stats":assert_frozen_stats,"HANDOFF_LEGACY_STATS_SCHEMA":schema,
        "PAT":defaultdict(lambda:{"n":0,"wins":0,"sum_net":0.0,"sum_mfe":0.0,"sum_mae":0.0}),
        "ACTIVE":{},"COARSE":{"main":{},"mods":{},"loaded":0},"TICK":15,
        "H":defaultdict(lambda:deque(maxlen=320)), "LAST":{},"LAST_WICK_BAR":{},
        "REC":deque(maxlen=200),"FIN":deque(maxlen=100),"CTRL":deque(maxlen=100),
        "FOLLOW_CACHE":{},"CONTRACTS":["TEST-USDT"],"LAST_CONTRACT":now,"ROT":0,
        "lastscan":now,"last_tick":now,
        "STATE":{"ticks":0,"events":0,"controls":0,"final":0,"wick_symbols_scanned":0,"service":"test"}}
    exec(compile(ast.Module(body=f,type_ignores=[]),"<fixture functions>","exec"),ns,ns)
    return ns

class Freeze(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        for path in BASE_FILES:
            if Path(path).read_bytes()!=(PINNED/path).read_bytes():
                raise AssertionError("candidate baseline differs from exact deployed SHA: "+path)
        _,cls.old_src=load_and_patch()
        _,cls.new_src=frozen_source()
        cls.schema="frozen_stats_"+str(time.time_ns())
        cls.role="frozen_writer_"+str(time.time_ns())
        cls.admin=connect()
        cls.admin.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(cls.schema)))
        cls.admin.execute(sql.SQL("CREATE ROLE {} LOGIN").format(sql.Identifier(cls.role)))
        cls.admin.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(cls.schema)))
        original=Path("market_research_recorder_v2.py").read_text()
        defs=[n.value for n in ast.walk(ast.parse(original)) if isinstance(n,ast.Constant)
              and isinstance(n.value,str) and n.value.startswith("create table if not exists market_research_")]
        assert len(defs)==7
        for d in defs:cls.admin.execute(d)
        a=cls.admin
        a.execute("INSERT INTO market_research_v8_pattern_stats VALUES('TEST|UP|VH|SPL|MIXED|ATRM|ASIA',120,70,22.1,44.0,-18.0,now())")
        a.execute("INSERT INTO market_research_coarse_stats VALUES('TEST_EVENT',120,70,58.33,.184,22.1,now())")
        a.execute("INSERT INTO market_research_coarse_modifiers VALUES('TEST_EVENT','trend','UP',75,42,56.0,.2,.184,.016,now())")
        a.execute("INSERT INTO market_research_coarse_meta VALUES('learning_state',%s::jsonb,now())",
                  (json.dumps({"preserve":"original frozen audit","mode":"prior_learning","extra":{"id":"synthetic"}}),))
        a.execute(sql.SQL("GRANT USAGE,CREATE ON SCHEMA {} TO {}").format(sql.Identifier(cls.schema),sql.Identifier(cls.role)))
        for table in AUDIT_TABLES:
            a.execute(sql.SQL("GRANT SELECT ON {} TO {}").format(sql.Identifier(table),sql.Identifier(cls.role)))
        for table in RAW_TABLES:
            a.execute(sql.SQL("GRANT SELECT,INSERT,UPDATE ON {} TO {}").format(sql.Identifier(table),sql.Identifier(cls.role)))
        cls.baseline=snapshot(a,cls.schema)

    @classmethod
    def tearDownClass(cls):
        cls.admin.close()

    def test_pinned_legacy_actual_runtime_and_hardened_candidate(self):
        a=self.admin
        # Old actual start command uses the clean wrapper, not raw recorder.
        old=namespace(a,self.old_src)
        old["dbinit"]()
        e=sample("legacy-settled");old["save"](e);old["finish"](e)
        self.assertEqual(snapshot(a,self.schema),self.baseline)
        self.assertEqual(a.execute("SELECT count(*) FROM market_research_v8_outcomes WHERE event_id='legacy-settled'").fetchone()[0],1)
        with connect(self.role,self.schema) as new:
            self.assertTrue(assert_frozen_stats(new,self.schema))
            ns=namespace(new,self.new_src,self.schema)
            # A fixture-owned empty runtime is known exactly; not a reconstructed
            # old production process, and not authorization to seed such a process.
            seal_drain(new,{},capture_runtime(ns),ns["save"])
            ns["dbinit"]()
            self.assertEqual(new.execute("SELECT phase FROM market_handoff_checkpoint_v2").fetchone()[0],"RUNNING")
            e=sample("candidate-settled");ns["save"](e);ns["finish"](e)
            self.assertTrue(new.execute("SELECT finalized FROM market_research_v8_events WHERE event_id='candidate-settled'").fetchone()[0])
            self.assertEqual(new.execute("SELECT count(*) FROM market_research_v8_outcomes WHERE event_id='candidate-settled'").fetchone()[0],1)
            # Repeated finalization is rejected, with original outcome intact.
            with self.assertRaises(HandoffAbort):ns["finish"](e)
            for table in AUDIT_TABLES:
                with self.assertRaises(InsufficientPrivilege):
                    new.execute(sql.SQL("DELETE FROM {} WHERE false").format(sql.Identifier(table)))
            self.assertEqual(snapshot(a,self.schema),self.baseline)
        print("FROZEN_STATS_ACCEPTANCE pinned_deployed_clean_launcher=true four_table_oids_and_hashes_unchanged=true old_actual_settle=1 candidate_settle=1 duplicate_rejected=true four_deletes_denied=true production_writes=false",flush=True)

    def test_inherited_column_and_table_grants_fail_closed(self):
        a=self.admin
        table=AUDIT_TABLES[0]
        for privilege in ("UPDATE (n)","DELETE"):
            a.execute(sql.SQL("GRANT "+privilege+" ON {} TO {}").format(sql.Identifier(table),sql.Identifier(self.role)))
            try:
                with connect(self.role,self.schema) as c:
                    with self.assertRaises(HandoffAbort):assert_frozen_stats(c,self.schema)
            finally:
                a.execute(sql.SQL("REVOKE "+privilege+" ON {} FROM {}").format(sql.Identifier(table),sql.Identifier(self.role)))
        group="frozen_group_"+str(time.time_ns())
        a.execute(sql.SQL("CREATE ROLE {}").format(sql.Identifier(group)))
        a.execute(sql.SQL("GRANT {} TO {}").format(sql.Identifier(group),sql.Identifier(self.role)))
        a.execute(sql.SQL("GRANT TRUNCATE ON {} TO {}").format(sql.Identifier(table),sql.Identifier(group)))
        try:
            with connect(self.role,self.schema) as c:
                with self.assertRaises(HandoffAbort):assert_frozen_stats(c,self.schema)
        finally:
            a.execute(sql.SQL("REVOKE {} FROM {}").format(sql.Identifier(group),sql.Identifier(self.role)))
        # Administrative ownership cannot masquerade as the restricted login.
        with self.assertRaises(HandoffAbort):assert_frozen_stats(a,self.schema)
        print("FROZEN_STATS_PRIVILEGE_GUARD column_write_denied=true table_write_denied=true inherited_write_denied=true privileged_login_rejected=true",flush=True)

    def test_missing_or_shadowed_table_fails_closed(self):
        a=self.admin
        table=AUDIT_TABLES[-1]
        # Committed fixture-only rename; always restore the exact table.
        a.execute(sql.SQL("ALTER TABLE {} RENAME TO temporary_missing").format(sql.Identifier(table)))
        try:
            with connect(self.role,self.schema) as c:
                with self.assertRaises(HandoffAbort):assert_frozen_stats(c,self.schema)
        finally:
            a.execute(sql.SQL("ALTER TABLE temporary_missing RENAME TO {}").format(sql.Identifier(table)))
        with connect(self.role,self.schema) as c:
            self.assertTrue(assert_frozen_stats(c,self.schema))
            c.execute("CREATE TEMP TABLE market_research_coarse_meta(key text)")
            with self.assertRaises(HandoffAbort):assert_frozen_stats(c,self.schema)

if __name__=="__main__":unittest.main(verbosity=2)
