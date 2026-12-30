import copy
import unittest
from datetime import datetime, timezone
from rebuild.journal import Rejected, sha, encode
from rebuild.test_journal import BASE, contract, frame
from rebuild.test_vst_routing_batch import CORE, ROUTER, data
from rebuild.three_layer_lineage import baseline, manifest, fence, evidence, ThreeLayerJournal
from rebuild.vst_routing_batch import validate
from test_accounting_split_v3 import fixture

POLICY={"core-a":"paper-a","core-b":"paper-b"}
LEGACY=[dict(event_id="old-event",side="LONG",core_id="core-a",signal_id="old-signal",
             client_id="old-client",eligible_ms=BASE-1000,status="CLOSED")]

def m():return manifest("fixture-three-layer",BASE,LEGACY,POLICY)

def proof_input():
    f,d,rs=data()
    r=validate(contract(),None,f,CORE,d,rs)[0]
    t,h,legs=fixture()
    start=BASE//1000+1
    delta=start-t["opened_at"]
    t.update(id=r["signal_id"],event_id=r["event_id"],core_id=r["core_id"],client_id=r["client_id"],
             symbol=r["symbol"],opened_at=t["opened_at"]+delta,closed_at=t["closed_at"]+delta)
    h.update(symbol=r["symbol"],openTime=h["openTime"]+delta*1000,updateTime=h["updateTime"]+delta*1000)
    for row in legs[0]+legs[1]:
        row["symbol"]=r["symbol"]
        row["filledTime"]=datetime.fromtimestamp(datetime.fromisoformat(row["filledTime"]).timestamp()+delta,timezone.utc).isoformat()
    paper=dict(event_id=r["event_id"],side=r["side"],policy_id=POLICY[r["core_id"]],
               status="SETTLED",outcome_digest=sha(encode(f["new_events"][0])),net="1.00")
    return f,d,rs,r,paper,t,h,legs

class Domain(unittest.TestCase):
    def test_original_sources(self):
        b=baseline()
        self.assertEqual(sum(len(x["blobs"]) for x in b["sources"].values()),7)
        self.assertFalse(b["historical_data_boundary_verified"])
    def test_pending_and_duplicate_old_identity(self):
        for rows in ([dict(LEGACY[0],status="ENTRY_ACK_PENDING")],LEGACY+LEGACY):
            with self.assertRaises(Rejected):manifest("fixture-three-layer",BASE,rows,POLICY)
    def test_no_live_generation_or_reused_signal(self):
        with self.assertRaises(Rejected):manifest("production",BASE,LEGACY,POLICY)
        f,d,rs=data();fence(m(),f,rs)
        for field in ("signal_id","client_id","event_id"):
            with self.assertRaises(Rejected):fence(m(),f,[dict(rs[0],**{field:LEGACY[0][field]})])
    def test_no_retroactive_frame_or_event(self):
        f,d,rs=data()
        with self.assertRaises(Rejected):fence(m(),dict(f,scheduled_ms=BASE-15000),rs)
        f["new_events"][0]["decision_ms"]=BASE-1
        with self.assertRaises(Rejected):fence(m(),f,rs)
    def test_exact_feedback_and_legacy_unchanged(self):
        *_,r,p,t,h,legs=proof_input();before=copy.deepcopy(LEGACY)
        x=evidence(m(),r,p,t,h,legs)
        self.assertEqual(x["status"],"FIXTURE_MATCHED_PROVISIONAL")
        self.assertFalse(x["actual_execution_verified"]);self.assertFalse(x["publish"])
        self.assertEqual(LEGACY,before)
    def test_reject_wrong_policy_or_trade_or_unsettled(self):
        *_,r,p,t,h,legs=proof_input()
        for bad in (dict(p,policy_id="wrong"),dict(p,status="PENDING"),dict(p,side="SHORT")):
            with self.assertRaises(Rejected):evidence(m(),r,bad,t,h,legs)
        with self.assertRaises(Rejected):evidence(m(),r,p,dict(t,id="old-signal"),h,legs)
        with self.assertRaises(ValueError):evidence(m(),r,p,t,dict(h,netProfit="999"),legs)

class PostgreSQL(unittest.TestCase):
    def make(self,schema=None,legacy=LEGACY):
        j=ThreeLayerJournal(contract(),CORE,ROUTER,"fixture-three-layer",BASE,legacy,POLICY,schema)
        self.addCleanup(j.close);return j
    def test_feedback_atomic_idempotent_and_recovered(self):
        j=self.make();f,d,rs,r,p,t,h,legs=proof_input()
        j.commit_routed_frame(f,d,rs)
        with self.assertRaises(Rejected):j.record_fixture_feedback(r["signal_id"],t,h,legs)
        j.commit_routed_frame(frame(2,done=f["new_events"]),[],[])
        j.record_paper_result(p)
        x=j.record_fixture_feedback(r["signal_id"],t,h,legs)
        self.assertEqual(x,j.record_fixture_feedback(r["signal_id"],t,h,legs))
        self.assertEqual(self.make(j.schema).recover()["fixture_feedback_count"],1)
        with self.assertRaises(Rejected):self.make(j.schema,[])
        print("REBUILD_THREE_LAYER_LINEAGE_OK fixture_feedback=1 original_algorithms=7 publish=false live_boundary_verified=false",flush=True)
    def test_mutated_proof_and_deleted_owner_detected(self):
        j=self.make();f,d,rs,r,p,t,h,legs=proof_input()
        j.commit_routed_frame(f,d,rs);j.commit_routed_frame(frame(2,done=f["new_events"]),[],[])
        j.record_paper_result(p)
        with self.assertRaises(ValueError):j.record_fixture_feedback(r["signal_id"],t,dict(h,netProfit="999"),legs)
        self.assertEqual(j.recover()["fixture_feedback_count"],0)
        j.record_fixture_feedback(r["signal_id"],t,h,legs)
        j.c.execute("DELETE FROM fixture_owned_identifiers WHERE kind='order'")
        with self.assertRaisesRegex(Rejected,"native identity projection"):j.recover()
