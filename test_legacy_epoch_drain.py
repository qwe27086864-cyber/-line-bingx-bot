"""Isolated prototype of a first migration without exporting legacy memory.

Old writer keeps settling pre-cutover event identities. A new, isolated writer
owns future events. Routes are additive reader views: no rename, update or
delete of historical source rows. This is NOT a production deployment/migration.
All inputs are synthetic, fixed loopback-only PostgreSQL, and no order APIs.
"""
from datetime import datetime, timedelta, timezone
import time
import unittest
import psycopg
from psycopg import sql
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from test_handoff_runtime_smoke import DSN
import execution_learning_v5c_regime_memory as v5

def setup():
    c=psycopg.connect(DSN,autocommit=True,row_factory=dict_row)
    assert c.execute("SELECT host(inet_server_addr()) AS h, inet_server_port() AS p,current_database() AS d").fetchone()=={"h":"127.0.0.1","p":55437,"d":"postgres"}
    suffix=str(time.time_ns())
    # Schema identifiers are generated locally, never supplied from production.
    old,new,reader=["test_epoch_"+x+suffix for x in ("old","new","reader")]
    for s in (old,new,reader):
        c.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(s)))
    for s in (old,new):
        q=sql.SQL("CREATE TABLE {}.market_research_v8_events(event_id text PRIMARY KEY, created_at timestamptz NOT NULL, updated_at timestamptz NOT NULL, symbol text NOT NULL,event_type text NOT NULL,payload jsonb NOT NULL,finalized boolean NOT NULL DEFAULT false)").format(sql.Identifier(s))
        c.execute(q)
        c.execute(sql.SQL("CREATE TABLE {}.market_research_v8_outcomes(event_id text PRIMARY KEY,finalized_at timestamptz NOT NULL,payload jsonb NOT NULL)").format(sql.Identifier(s)))
    cutoff=datetime.now(timezone.utc)-timedelta(seconds=5)
    c.execute(sql.SQL("CREATE TABLE {}.handoff_epoch(singleton boolean PRIMARY KEY CHECK(singleton), cutoff timestamptz NOT NULL)").format(sql.Identifier(reader)))
    c.execute(sql.SQL("INSERT INTO {}.handoff_epoch VALUES(true,%s)").format(sql.Identifier(reader)),(cutoff,))
    # The exact historical source rows are not rewritten. A known finalized
    # historical row without a decision timestamp retains its earlier created_at.
    # Missing/invalid active timestamps are separately a hard gate, never silently
    # interpreted as a successful drain.
    c.execute(sql.SQL("""CREATE VIEW {}.market_research_v8_events AS
       SELECT e.*, 'legacy'::text AS epoch_owner
       FROM {}.market_research_v8_events e CROSS JOIN {}.handoff_epoch h
       WHERE COALESCE((e.payload->>'decision_time')::timestamptz,
         CASE WHEN e.finalized AND e.created_at<h.cutoff-interval '5 hours' THEN e.created_at END)<h.cutoff
       UNION ALL
       SELECT e.*, 'new'::text AS epoch_owner
       FROM {}.market_research_v8_events e CROSS JOIN {}.handoff_epoch h
       WHERE e.event_id LIKE 'E2:%' AND (e.payload->>'decision_time')::timestamptz>=h.cutoff
    """).format(sql.Identifier(reader),sql.Identifier(old),sql.Identifier(reader),sql.Identifier(new),sql.Identifier(reader)))
    # Late settlement is routed by event identity, NOT by finalized_at.
    c.execute(sql.SQL("""CREATE VIEW {}.market_research_v8_outcomes AS
       SELECT o.*, 'legacy'::text AS epoch_owner FROM {}.market_research_v8_outcomes o JOIN {}.market_research_v8_events e ON e.event_id=o.event_id AND e.epoch_owner='legacy'
       UNION ALL SELECT o.*, 'new'::text AS epoch_owner FROM {}.market_research_v8_outcomes o JOIN {}.market_research_v8_events e ON e.event_id=o.event_id AND e.epoch_owner='new'
    """).format(sql.Identifier(reader),sql.Identifier(old),sql.Identifier(reader),sql.Identifier(new),sql.Identifier(reader)))
    return c,old,new,reader,cutoff

def insert_event(c,s,eid,decision,created,finalized=False):
    p={"id":eid,"symbol":"TEST-USDT","event_type":"TEST_EVENT","pattern_key":"TEST|UP|HIGH|LOW|TREND|MID|ASIA","entries":{"market":{"px":100}}}
    if decision is not None:p["decision_time"]=decision.isoformat()
    c.execute(sql.SQL("INSERT INTO {}.market_research_v8_events VALUES(%s,%s,%s,'TEST-USDT','TEST_EVENT',%s,%s)").format(sql.Identifier(s)),(eid,created,created,Jsonb(p),finalized))

def eligible_routes(c,reader):
    return {r["event_id"]:r["epoch_owner"] for r in c.execute(sql.SQL("SELECT event_id,epoch_owner FROM {}.market_research_v8_events").format(sql.Identifier(reader)))}

def active_legacy(c,reader):
    return {r["event_id"] for r in c.execute(sql.SQL("SELECT event_id FROM {}.market_research_v8_events WHERE epoch_owner='legacy' AND NOT finalized").format(sql.Identifier(reader)))}

def assert_preflight(c,old,new,reader):
    # Proof is deliberately narrow: a real application would also require
    # the exact source timestamp format, maximum ingest delay, all reader
    # inventory, complete warmup, and production writer ownership.
    missing=c.execute(sql.SQL("""SELECT count(*) AS n FROM {}.market_research_v8_events e CROSS JOIN {}.handoff_epoch h
        WHERE e.payload->>'decision_time' IS NULL AND NOT(e.finalized AND e.created_at<h.cutoff-interval '5 hours')""").format(sql.Identifier(old),sql.Identifier(reader))).fetchone()["n"]
    invalid=c.execute(sql.SQL("""SELECT count(*) AS n FROM {}.market_research_v8_events
       WHERE event_id NOT LIKE 'E2:%' OR payload->>'id' IS DISTINCT FROM event_id OR payload->>'decision_time' IS NULL""").format(sql.Identifier(new))).fetchone()["n"]
    collisions=c.execute(sql.SQL("SELECT count(*) AS n FROM {}.market_research_v8_events a JOIN {}.market_research_v8_events b USING(event_id)").format(sql.Identifier(old),sql.Identifier(new))).fetchone()["n"]
    if missing or invalid or collisions:raise ValueError("unresolved identity, timestamp, or epoch collision")
    # Exercise timestamp casts before allowing a reader to proceed; malformed
    # timestamps cause SQL failure and the cutover is rejected.
    c.execute(sql.SQL("SELECT count(*) FROM {}.market_research_v8_events").format(sql.Identifier(reader))).fetchone()

class EpochTests(unittest.TestCase):
    def test_old_settles_while_new_captures_future(self):
        c,old,new,reader,cutoff=setup()
        try:
            pre=cutoff-timedelta(seconds=2);post=cutoff+timedelta(seconds=1)
            historical=cutoff-timedelta(days=1)
            insert_event(c,old,"historical",None,historical,True)
            insert_event(c,old,"legacy-old-live",pre,pre)
            # Legacy event decided before cutover but committed afterwards.
            insert_event(c,old,"legacy-late-commit",pre,post)
            # Legacy process continues; later events don't enter new formal lane.
            insert_event(c,old,"legacy-after-boundary",cutoff,post)
            insert_event(c,new,"E2:shadow-before",pre,pre)
            insert_event(c,new,"E2:future-at-boundary",cutoff,post)
            insert_event(c,new,"E2:future-after",post,post)
            assert_preflight(c,old,new,reader)
            historical_before=c.execute(sql.SQL("SELECT * FROM {}.market_research_v8_events WHERE event_id='historical'").format(sql.Identifier(old))).fetchone()
            self.assertEqual(eligible_routes(c,reader),{"historical":"legacy","legacy-old-live":"legacy","legacy-late-commit":"legacy",
                                                         "E2:future-at-boundary":"new","E2:future-after":"new"})
            self.assertEqual(active_legacy(c,reader),{"legacy-old-live","legacy-late-commit"})
            c.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(reader)))
            # Run original Paper capture code with unchanged TTL, side identity
            # and dedup logic against the isolated reader view.
            base=v5.base;base.init_db(c)
            base.SERVICE_STARTED_AT=datetime.now(timezone.utc)-timedelta(seconds=base.SIGNAL_MAX_AGE_SECONDS)
            tickers={"TEST-USDT":{"last":100,"bid":99.99,"ask":100.01,"spread_pct":.02}}
            for _ in range(2):
                with c.transaction():base.scan_fresh_signals(c,tickers)
            actual={(r["event_id"],r["side"]) for r in c.execute("SELECT event_id,side FROM execution_learning_v1_signals")}
            wanted={("legacy-old-live",x) for x in ("LONG","SHORT")}|{("legacy-late-commit",x) for x in ("LONG","SHORT")}|{("E2:future-at-boundary",x) for x in ("LONG","SHORT")}|{("E2:future-after",x) for x in ("LONG","SHORT")}
            self.assertEqual(actual,wanted)
            max_delay=c.execute("SELECT max(capture_delay_ms) AS n FROM execution_learning_v1_signals").fetchone()["n"]
            self.assertLessEqual(max_delay,base.SIGNAL_MAX_AGE_SECONDS*1000)
            # Simulate the existing old recorder settling naturally in its own
            # namespace after cutover; old future events remain quarantined.
            for eid in ("legacy-old-live","legacy-late-commit","legacy-after-boundary"):
                c.execute(sql.SQL("UPDATE {}.market_research_v8_events SET finalized=true WHERE event_id=%s").format(sql.Identifier(old)),(eid,))
                c.execute(sql.SQL("INSERT INTO {}.market_research_v8_outcomes VALUES(%s,now(),%s)").format(sql.Identifier(old)),(eid,Jsonb({"id":eid,"test_only":True})))
            self.assertEqual(active_legacy(c,reader),set())
            self.assertEqual({r["event_id"] for r in c.execute("SELECT event_id FROM market_research_v8_outcomes")},{"legacy-old-live","legacy-late-commit"})
            self.assertEqual(c.execute(sql.SQL("SELECT * FROM {}.market_research_v8_events WHERE event_id='historical'").format(sql.Identifier(old))).fetchone(),historical_before)
            self.assertEqual(c.execute(sql.SQL("SELECT count(*) AS n FROM {}.market_research_v8_events").format(sql.Identifier(old))).fetchone()["n"],4)
            print("LEGACY_EPOCH_REHEARSAL_OK routed_paper_sides=8 duplicate_captures=0 historical_rows_unchanged=true late_legacy_outcomes=2 quarantined_legacy_future=1 production_writes=false",flush=True)
        finally:c.close()

    def test_missing_timestamp_and_unapproved_ids_block_route(self):
        c,old,new,reader,cutoff=setup()
        try:
            insert_event(c,old,"unresolved",None,cutoff-timedelta(seconds=1))
            with self.assertRaises(ValueError):assert_preflight(c,old,new,reader)
            # Only in this disposable fixture remove the deliberately bad row.
            c.execute(sql.SQL("DELETE FROM {}.market_research_v8_events WHERE event_id='unresolved'").format(sql.Identifier(old)))
            insert_event(c,new,"not-namespaced",cutoff,cutoff)
            with self.assertRaises(ValueError):assert_preflight(c,old,new,reader)
        finally:c.close()

    def test_collision_fails_before_reader(self):
        c,old,new,reader,cutoff=setup()
        try:
            insert_event(c,old,"E2:collision",cutoff-timedelta(seconds=1),cutoff)
            insert_event(c,new,"E2:collision",cutoff,cutoff)
            with self.assertRaises(ValueError):assert_preflight(c,old,new,reader)
        finally:c.close()

if __name__=="__main__": unittest.main(verbosity=2)
