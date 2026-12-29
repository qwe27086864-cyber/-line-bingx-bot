"""Read-only query contract rehearsal against pinned deployed sources.

This is a locally isolated TEST, not a production migration. No live service
module (including VST) is imported or executed, and no private API is called.
Only extracted SELECT statements and a synthetic old aggregate update run
against the loopback PostgreSQL fixture.
"""
import ast
import re
import time
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

import psycopg
from psycopg import sql
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

DSN = "host=127.0.0.1 port=55437 dbname=postgres user=handoff_test_admin connect_timeout=3"
ROOT = Path(".contract-sources")
TABLES = ("market_research_v8_events", "market_research_v8_outcomes")
MARKET = ROOT / "market" / "market_research_recorder_v2.py"
PAPER = ROOT / "paper"
CORE = ROOT / "core"
FLAT = ROOT / "flat"

def literals(path):
    return [n.value for n in ast.walk(ast.parse(path.read_text()))
            if isinstance(n, ast.Constant) and isinstance(n.value, str)]

def query(path, marker):
    matches = [s for s in literals(path) if marker.lower() in s.lower()
               and s.lstrip().lower().startswith("select")]
    # Never route a broad or ambiguous query.
    if len(matches) != 1:
        raise AssertionError((str(path), marker, len(matches)))
    return matches[0]

def routed_select(statement, reader):
    # Test-only, fixed SQL from pinned source. Only a single SELECT may run.
    if not statement.strip().lower().startswith("select") or ";" in statement:
        raise AssertionError("not a single SELECT")
    changed = re.sub(
        r'(?i)\b(FROM|JOIN)\s+(?:public\.)?(market_research_v8_(?:events|outcomes))\b',
        lambda m: m.group(1) + ' "' + reader + '"."' + m.group(2).lower() + '"',
        statement)
    if changed == statement:
        raise AssertionError("no routed table")
    return changed

def schema(c):
    names = ["contract_" + k + str(time.time_ns()) for k in ("old", "next", "reader")]
    old,new,reader = names
    defs = [s for s in literals(MARKET) if s.startswith("create table if not exists market_research_v8_")]
    assert len(defs) == 4
    for ns in names:
        c.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(ns)))
    for ns in (old,new):
        c.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(ns)))
        for s in defs:
            c.execute(s)
    c.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(old)))
    cut = datetime.now(timezone.utc) - timedelta(seconds=5)
    c.execute(sql.SQL("""CREATE VIEW {}.market_research_v8_events AS
        SELECT * FROM {}.market_research_v8_events
        WHERE (payload->>'decision_time')::timestamptz < {}
        UNION ALL SELECT * FROM {}.market_research_v8_events
        WHERE (payload->>'decision_time')::timestamptz >= {}
        AND event_id LIKE 'E2:%'
        """).format(sql.Identifier(reader),sql.Identifier(old),sql.Literal(cut),sql.Identifier(new),sql.Literal(cut)))
    # Full real table shapes; link outcomes by routed event identity, not time
    # of settlement. The synthetic fixture has no unresolved identities.
    c.execute(sql.SQL("""CREATE VIEW {}.market_research_v8_outcomes AS
        SELECT o.* FROM {}.market_research_v8_outcomes o
        JOIN {}.market_research_v8_events e USING(event_id)
        UNION ALL SELECT o.* FROM {}.market_research_v8_outcomes o
        JOIN {}.market_research_v8_events e USING(event_id)
        """).format(sql.Identifier(reader),sql.Identifier(old),sql.Identifier(reader),sql.Identifier(new),sql.Identifier(reader)))
    return names,cut

def event(c, ns, eid, dt, finalized=False):
    p={"id":eid,"decision_time":dt.isoformat(),"event_type":"TEST_EVENT",
       "pattern_key":"TEST_EVENT|UP|VH|SPL|MIXED|ATRM|ASIA"}
    c.execute(sql.SQL("""INSERT INTO {}.market_research_v8_events
       (event_id,symbol,event_type,payload,finalized) VALUES(%s,'TEST-USDT','TEST_EVENT',%s,%s)""").format(sql.Identifier(ns)),
       (eid,Jsonb(p),finalized))
    if finalized:
        c.execute(sql.SQL("""INSERT INTO {}.market_research_v8_outcomes
         (event_id,symbol,event_type,pattern_key,success,net_pct,payload)
         VALUES(%s,'TEST-USDT','TEST_EVENT',%s,true,1,%s)""").format(sql.Identifier(ns)),(eid,p["pattern_key"],Jsonb(p)))

def ids(rows):
    return {r["event_id"] for r in rows}

class Contract(unittest.TestCase):
    def test_exact_deployed_read_sql_and_derived_contamination(self):
        with psycopg.connect(DSN,autocommit=True,row_factory=dict_row) as c:
            conn=c.execute("SELECT host(inet_server_addr()) h,inet_server_port() p,current_database() d").fetchone()
            self.assertEqual(conn,{"h":"127.0.0.1","p":55437,"d":"postgres"})
            (old,new,reader),cut=schema(c)
            before=cut-timedelta(seconds=1); after=cut+timedelta(seconds=1)
            for ns,eid,dt in [(old,"old-live",before),(old,"old-future",after),(new,"E2:shadow",before),(new,"E2:new-live",after)]:
                event(c,ns,eid,dt)
            paper=query(PAPER/"execution_learning_v1.py","FROM market_research_v8_events")
            vst=query(CORE/"execution_vst_isolated_draft.py","FROM market_research_v8_events")
            pargs=(45,cut-timedelta(seconds=30))
            vargs=("TEST_EVENT",45)
            expected={"old-live","E2:new-live"}
            # Existing, unmodified SQL is demonstrably unsafe on the old schema.
            self.assertEqual(ids(c.execute(paper,pargs)),{"old-live","old-future"})
            self.assertEqual(ids(c.execute(vst,vargs)),{"old-live","old-future"})
            with c.transaction():
                c.execute("SET TRANSACTION READ ONLY")
                self.assertEqual(ids(c.execute(routed_select(paper,reader),pargs)),expected)
                self.assertEqual(ids(c.execute(routed_select(vst,reader),vargs)),expected)
            self.assertEqual(c.execute("SELECT current_schema() s").fetchone()["s"],old)
            # Simulate late natural settlement and a quarantined old-future
            # settlement. Real old outcome and pattern schemas are used.
            for ns,eid,dt in [(old,"old-outcome",before),(old,"old-future-outcome",after),(new,"E2:outcome",after)]:
                event(c,ns,eid,dt,True)
            core=query(CORE/"core_discovery_v2_hardened_launcher.py","from market_research_v8_outcomes")
            context=query(PAPER/"execution_learning_v5c_regime_memory.py","FROM market_research_v8_outcomes")
            self.assertEqual(c.execute(core).fetchone()["count"],2)
            self.assertEqual(c.execute(routed_select(core,reader)).fetchone()["count"],2)
            self.assertEqual(ids(c.execute(sql.SQL("SELECT event_id FROM {}.market_research_v8_outcomes").format(sql.Identifier(reader)))),{"old-outcome","E2:outcome"})
            self.assertEqual(c.execute(routed_select(context,reader)).fetchone()["n6"],2)
            # Actual legacy finish() includes the aggregate upsert independently
            # of the event routing. Simulate it with a known original snapshot.
            pattern = "TEST_EVENT|UP|VH|SPL|MIXED|ATRM|ASIA"
            upsert = [s for s in literals(MARKET)
                      if s.lower().startswith("insert into market_research_v8_pattern_stats")]
            self.assertEqual(len(upsert),1)
            c.execute(upsert[0],(pattern,10,5,1.0,1.0,-1.0))
            original=c.execute("SELECT n,wins,sum_net FROM market_research_v8_pattern_stats").fetchone()
            c.execute(upsert[0],(pattern,11,6,2.0,2.0,-1.0))
            observed=c.execute("SELECT n,wins,sum_net FROM market_research_v8_pattern_stats").fetchone()
            self.assertNotEqual(original,observed)
            # This is a NEGATIVE acceptance case: explicit read routing does
            # not fence legacy aggregate writers. A new formal epoch cannot
            # proceed until all such derived tables and consumers are handled.
            print("FORMAL_CONSUMER_REHEARSAL paper_select_ids=2 vst_select_ids=2 core_outcome_ids=2 paper_context_rows=2 search_path_unchanged=true legacy_aggregate_contamination_detected=true production_cutover_allowed=false",flush=True)

    def test_inventory_indirect_and_cached_consumers(self):
        # Core rebuild guard and Flat share derived data; only changing direct
        # Market query strings is insufficient.
        core=(CORE/"core_discovery_v2_hardened_launcher.py").read_text()
        learn=(CORE/"core_discovery_v2_learning_launcher.py").read_text()
        flat=(FLAT/"flat_research_isolated_v1.py").read_text()
        src=MARKET.read_text()
        for name in ["market_research_v8_pattern_stats","market_research_coarse_stats","market_research_coarse_modifiers","market_research_coarse_meta"]:
            self.assertIn(name,src)
        self.assertIn("truncate core_discovery_v2_flat",core)
        self.assertIn("delete from core_discovery_v2_flat",learn)
        self.assertIn("public.core_discovery_v2_flat",flat)
        print("FORMAL_DEPENDENCY_GUARD old_market_derived_writes=4 core_cache_rebuild_possible=true flat_reads_core_cache=true",flush=True)

if __name__=="__main__":
    unittest.main(verbosity=2)
