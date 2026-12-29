import copy
import hashlib
import json
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from rebuild.journal import Contract, Journal, MARKETS, Rejected, encode, transition
from test_accounting_split_v3 import fixture

# Strategies remain the original pinned candidate source. This fingerprint is
# loaded from actual source bytes, not a fabricated production identity.
SOURCE_FILES=("core_discovery_engine.py","market_research_recorder_v2.py","recorder_v2_clean_launcher.py",
              "linear_notional_v2_launcher.py","execution_learning_v1.py",
              "execution_learning_v4c_live_ready.py","execution_learning_v5c_regime_memory.py",
              "vst_ack_native_id.py","accounting_split_fill_v3.py")
def source_digest():
    return hashlib.sha256(encode({p:hashlib.sha256(Path(p).read_bytes()).hexdigest() for p in SOURCE_FILES}).encode()).hexdigest()

def contract():
    return Contract("shadow-rebuild-test",source_digest(),45000)

BASE=1798600000000
def frame(seq,active=(),new=(),done=()):
    scheduled=BASE+(seq-1)*15000
    return dict(seq=seq,scheduled_ms=scheduled,observed_ms=scheduled+100,
                capture_ms=scheduled+200,
                quotes={m:dict(last="100.0",bid="99.9",ask="100.1",observed_ms=scheduled+100) for m in MARKETS},
                active=copy.deepcopy(list(active)),new_events=copy.deepcopy(list(new)),finalized=copy.deepcopy(list(done)),
                runtime={"ordered_cursor":seq,"cache":{"x":[seq]},"rng_state":[1,2,3]})

def event(seq=1,symbol=MARKETS[0],eid="new-1",typ="BREAKOUT"):
    return dict(id=eid,symbol=symbol,event_type=typ,decision_ms=BASE+(seq-1)*15000+100,
                pattern_key="a|b|c|d|e|f|g",_next=0,follow={})

class Domain(unittest.TestCase):
    def test_new_pair_and_control(self):
        e=event();c=event(eid="control",typ="NORMAL_CONTROL")
        self.assertEqual(transition(contract(),None,frame(1,[e,c],[e,c])),
                         [("new-1","LONG",100),("new-1","SHORT",100)])
    def test_missing_market_stale_quote_and_cross(self):
        f=frame(1);del f["quotes"][MARKETS[0]]
        with self.assertRaises(Rejected):transition(contract(),None,f)
        f=frame(1);f["quotes"][MARKETS[0]]["observed_ms"]-=200
        with self.assertRaises(Rejected):transition(contract(),None,f)
        f=frame(1);f["quotes"][MARKETS[0]]["bid"]="101"
        with self.assertRaises(Rejected):transition(contract(),None,f)
    def test_wrong_frame_and_capture_boundary(self):
        p=frame(1);f=frame(3)
        with self.assertRaises(Rejected):transition(contract(),p,f)
        f=frame(2);f["capture_ms"]=f["scheduled_ms"]+15000
        with self.assertRaises(Rejected):transition(contract(),p,f)
    def test_missing_old_event_and_identity(self):
        e=event();p=frame(1,[e],[e])
        with self.assertRaises(Rejected):transition(contract(),p,frame(2))
        f=frame(2,[dict(e,symbol=MARKETS[1])])
        with self.assertRaises(Rejected):transition(contract(),p,f)
        self.assertEqual(transition(contract(),p,frame(2,done=[e])),[])
    def test_duplicate_and_retroactive_new_event(self):
        e=event()
        with self.assertRaises(Rejected):transition(contract(),None,frame(1,[e,e],[e,e]))
        with self.assertRaises(Rejected):transition(contract(),frame(1),frame(2,[e],[e]))
    def test_config_and_nonfinite(self):
        with self.assertRaises(Rejected):Contract("shadow-rebuild-test","a"*64,45001)
        with self.assertRaises(Rejected):Contract("production","a"*64,45000)
        f=frame(1);f["quotes"][MARKETS[0]]["ask"]="NaN"
        with self.assertRaises(Rejected):transition(contract(),None,f)
    def test_active_order_remains_exact(self):
        a,b=event(eid="a"),event(eid="b")
        f=frame(1,[b,a],[a,b])
        transition(contract(),None,f)
        self.assertEqual([x["id"] for x in json.loads(encode(f))["active"]],["b","a"])
    def test_strict_configured_ttl(self):
        c=Contract("shadow-short-ttl","a"*64,50)
        e=event()
        with self.assertRaisesRegex(Rejected,"expired"):transition(c,None,frame(1,[e],[e]))

class PostgreSQL(unittest.TestCase):
    def setUp(self):
        self.j=Journal(contract())
        self.addCleanup(self.j.close)
    def test_commit_retry_reopen_and_immutable_identity(self):
        e=event();f=frame(1,[e],[e]);h=self.j.commit_frame(f)
        self.assertEqual(self.j.commit_frame(f),h)
        j2=Journal(contract(),self.j.schema);self.addCleanup(j2.close)
        self.assertEqual(j2.recover()["frame"],f)
        self.assertEqual(j2.recover()["paired_intents"],2)
        changed=copy.deepcopy(f);changed["runtime"]["ordered_cursor"]=99
        with self.assertRaises(Rejected):j2.commit_frame(changed)
        self.assertFalse(j2.recover()["production_ready"])
    def test_rollback_after_partial_frame_write(self):
        e=event();self.j.commit_frame(frame(1,[e],[e]))
        self.j.commit_frame(frame(2,done=[e]))
        # Deliberate invalid reuse causes a unique constraint failure after
        # frame insertion; entire transaction must roll back.
        import psycopg
        reused=event(3,eid=e["id"])
        with self.assertRaises(psycopg.errors.UniqueViolation):self.j.commit_frame(frame(3,[reused],[reused]))
        self.assertEqual(self.j.recover()["frame"]["seq"],2)
        self.assertEqual(self.j.recover()["paired_intents"],2)
        self.j.commit_frame(frame(3))
        self.assertEqual(self.j.recover()["frame"]["seq"],3)
    def test_concurrent_identical_frame_retries(self):
        e=event();f=frame(1,[e],[e])
        def writer():
            j=Journal(contract(),self.j.schema)
            try:return j.commit_frame(f)
            finally:j.close()
        with ThreadPoolExecutor(2) as executor:
            hashes=list(executor.map(lambda _:writer(),range(2)))
        self.assertEqual(len(set(hashes)),1)
        self.assertEqual(self.j.recover()["paired_intents"],2)
    def test_gap_seals_epoch_no_stale_replay(self):
        self.j.commit_frame(frame(1))
        self.j.record_gap(2,"public quote unavailable")
        self.j.record_gap(2,"public quote unavailable")
        with self.assertRaises(Rejected):self.j.commit_frame(frame(2))
        with self.assertRaises(Rejected):self.j.record_gap(2,"different reason")
        self.assertEqual(self.j.recover()["gap"],(2,"public quote unavailable"))
    def test_projection_tamper_detected(self):
        e=event();self.j.commit_frame(frame(1,[e],[e]))
        # Fault injection exclusively in the disposable test schema.
        self.j.c.execute("DELETE FROM paper_intents WHERE side='SHORT'")
        with self.assertRaisesRegex(Rejected,"pair projection"):self.j.recover()
    def test_runtime_hash_tamper_detected(self):
        self.j.commit_frame(frame(1))
        self.j.c.execute("UPDATE frames SET content='{}' WHERE seq=1")
        with self.assertRaisesRegex(Rejected,"hash chain"):self.j.recover()
    def test_batch_only_from_settled_events_and_no_conflicting_retry(self):
        e=event();self.j.commit_frame(frame(1,[e],[e]))
        with self.assertRaises(Rejected):self.j.record_learning_batch("batch",["new-1"],{"n":1})
        self.j.commit_frame(frame(2,done=[e]))
        self.j.record_learning_batch("batch",["new-1"],{"n":1})
        self.j.record_learning_batch("batch",["new-1"],{"n":1})
        with self.assertRaises(Rejected):self.j.record_learning_batch("batch",["new-1"],{"n":2})
        self.assertEqual(self.j.c.execute("SELECT count(*) FROM evidence").fetchone()[0],1)
        self.assertFalse(json.loads(self.j.c.execute("SELECT content FROM evidence").fetchone()[0])["publish"])
    def test_vst_shadow_intent_identity_and_ack(self):
        e=event();self.j.commit_frame(frame(1,[e],[e]))
        args=("core-signal","new-1","LONG","core-1","a"*64,"client-123",BASE+250)
        self.j.record_vst_intent(*args);self.j.record_vst_intent(*args)
        with self.assertRaises(Rejected):self.j.record_vst_intent("other-signal",*args[1:])
        with self.assertRaises(Rejected):self.j.record_vst_intent("late","new-1","SHORT","core-1","a"*64,"late-client",BASE+46000)
        p={"clientOrderId":"client-123","symbol":MARKETS[0],"side":"BUY","positionSide":"LONG","quantity":"1"}
        ack={"clientOrderId":"client-123","orderId":"987"}
        self.j.record_native_ack("core-signal",p,ack);self.j.record_native_ack("core-signal",p,ack)
        with self.assertRaises(Rejected):self.j.record_native_ack("core-signal",p,dict(ack,orderId="988"))
        self.assertEqual(self.j.c.execute("SELECT count(*) FROM shadow_vst_intents").fetchone()[0],1)
        evidence=json.loads(self.j.c.execute("SELECT content FROM evidence WHERE kind='shadow_native_ack'").fetchone()[0])
        self.assertFalse(evidence["fill_verified"])
    def test_split_evidence_only(self):
        t,h,legs=fixture()
        out=self.j.record_accounting("fixture",t,h,legs)
        self.assertEqual(out["net_pnl"],h["netProfit"])
        self.j.record_accounting("fixture",t,h,legs)
        with self.assertRaises(ValueError):self.j.record_accounting("fixture",t,dict(h,netProfit="100"),legs)
        self.assertEqual(self.j.c.execute("SELECT count(*) FROM evidence").fetchone()[0],1)
    def test_240_minute_simulated_12_market_restart(self):
        # Virtual fixture clock, NOT a real 240-minute public-quote run.
        events=[event(eid="event-"+s,symbol=s) for s in MARKETS]
        self.j.commit_frame(frame(1,events,events))
        for seq in range(2,961):
            self.j.commit_frame(frame(seq,events))
            if seq==480:
                restarted=Journal(contract(),self.j.schema)
                try:self.assertEqual(restarted.recover()["frame"]["seq"],480)
                finally:restarted.close()
        self.j.commit_frame(frame(961,done=events))
        result=self.j.recover()
        self.assertEqual((result["events"],result["outcomes"],result["paired_intents"]),(12,12,24))
        self.assertEqual(result["frame"]["scheduled_ms"]-BASE,240*60*1000)
        print("REBUILD_SYNTHETIC_240M frames=961 markets=12 event_outcomes=12 paper_intents=24 max_capture_ms=100 virtual_clock=true production_writes=false actual_orders=false",flush=True)
