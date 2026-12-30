import json
import sqlite3
import tempfile
import unittest
from decimal import Decimal
from pathlib import Path

from rebuild.feedback_cycle import Cycle, file_hash
from rebuild.historical_archive import build_bundle, fingerprint
from rebuild.test_historical_archive import C, M, P, V, make, current


class Domain(unittest.TestCase):
    def setUp(self):
        t=tempfile.TemporaryDirectory();self.addCleanup(t.cleanup)
        self.p=Path(t.name)
        self.c=Cycle(self.p/"cycle.sqlite",create=True);self.addCleanup(self.c.close)
    def record(self,l,key,row,issue=None):
        return self.c.record_fixture(l,key,row,fingerprint(row),as_of=500,cohort="fixture-cycle",issue=issue)
    def bridge(self,cutoff=300):
        a=self.p/"old.sqlite"; b=self.p/"bundle.sqlite"
        make(a);build_bundle(a,b,[C],current(),as_of=500,cutoff=cutoff)
        return b
    def test_three_sources_are_distinct_but_feedback_reaches_all(self):
        self.record("market","m",M);self.record("paper","p",P);self.record("vst","v",V)
        x=self.c.summary()
        self.assertEqual(x["unique_by_source"],{"market":1,"paper":1,"vst":1})
        self.assertEqual(x["routes_by_destination"],{"market":3,"paper":3,"vst":2})
        self.assertFalse(x["orders"]);self.assertFalse(x["publish"])
    def test_paper_loss_returns_to_market(self):
        self.record("paper","p",dict(P,net="-2"))
        self.assertEqual(self.c.db.execute("SELECT destination,reason FROM routes ORDER BY destination").fetchall(),
                         [(x,"NEGATIVE_OUTCOME_RESEARCH") for x in ("market","paper")])
        self.assertEqual(self.c.db.execute("SELECT source,net FROM stats WHERE destination='market'").fetchone(),("paper","-2"))
    def test_negative_market_and_flat_paper_do_not_move_downstream(self):
        self.record("market","m",dict(M,net="-1"));self.record("paper","p",dict(P,net="0"))
        self.assertEqual(self.c.summary()["routes_by_destination"],{"market":2,"paper":1})
        self.assertEqual(self.c.db.execute("SELECT destination FROM routes WHERE layer='market'").fetchall(),[("market",)])
    def test_vst_loss_with_profitable_paper_is_separate_execution_review(self):
        self.record("vst","v",dict(V,net="-1"))
        self.assertEqual(self.c.summary()["execution_gap_reviews"],1)
        self.assertEqual(self.c.db.execute("SELECT DISTINCT source FROM stats").fetchall(),[("vst",)])
        self.assertEqual(self.c.db.execute("SELECT DISTINCT reason FROM routes").fetchall(),[("EXECUTION_GAP_REVIEW",)])
    def test_faults_never_enter_rollups(self):
        for i,reason in enumerate(("EXPIRED","ACK_PENDING","ACCOUNTING_REVIEW","UNMATCHED","INCOMPLETE")):
            self.record("vst",str(i),V,reason)
        self.assertEqual(self.c.summary()["quarantined"],5)
        self.assertEqual(self.c.summary()["unique_by_source"],{})
        with self.assertRaises(ValueError):self.record("vst","0",V)
    def test_exact_retry_and_changed_evidence(self):
        self.assertTrue(self.record("vst","v",V))
        self.assertFalse(self.record("vst","v",V))
        with self.assertRaises(ValueError):self.record("vst","v",dict(V,net="0"))
        self.assertEqual(self.c.summary()["unique_by_source"],{"vst":1})
    def test_immutable_quarantine_does_not_retract_valid_outcome(self):
        self.record("vst","v",V)
        with self.assertRaises(ValueError):self.record("vst","v",V,"ACK_PENDING")
        self.assertEqual(self.c.summary()["quarantined"],0)
    def test_exact_decimal_no_negative_value_or_cross_layer_mix(self):
        a="0.123456789012345678901234567890"
        self.record("vst","a",dict(V,net=a));self.record("vst","b",dict(V,net="-"+a))
        row=self.c.db.execute("SELECT n,wins,losses,gain,loss,net FROM stats WHERE destination='vst'").fetchone()
        self.assertEqual(row[:3],(2,1,1));self.assertEqual(row[3:5],(a,a));self.assertEqual(Decimal(row[5]),0)
    def test_transaction_rolls_back_after_partial_route(self):
        self.c.db.execute("CREATE TRIGGER fail_stats BEFORE INSERT ON stats WHEN NEW.destination='vst' BEGIN SELECT RAISE(ABORT,'fixture abort'); END")
        with self.assertRaises(sqlite3.IntegrityError):self.record("vst","v",V)
        self.assertEqual(self.c.summary()["unique_by_source"],{})
        self.assertEqual(self.c.summary()["routes_by_destination"],{})
        self.c.db.execute("DROP TRIGGER fail_stats")
        self.record("vst","v",V)
        self.assertEqual(self.c.summary()["routes_by_destination"],{"market":1,"paper":1,"vst":1})
    def test_legacy_import_immutable_and_idempotent(self):
        b=self.bridge(); h=file_hash(b)
        x=self.c.import_legacy(b,h);self.assertEqual(x["source_rows"],3);self.assertEqual(x["added"],3)
        self.assertEqual(self.c.import_legacy(b,h),x);self.assertEqual(file_hash(b),h)
        self.assertEqual(self.c.summary()["routes_by_destination"],{"market":3,"paper":3,"vst":2})
    def test_late_legacy_not_admitted_and_hash_guard(self):
        b=self.bridge(225)
        with self.assertRaises(ValueError):self.c.import_legacy(b,"0"*64)
        self.assertEqual(self.c.summary()["unique_by_source"],{})
        self.c.import_legacy(b,file_hash(b))
        self.assertEqual(self.c.summary()["unique_by_source"],{"market":1,"paper":1})
        self.assertEqual(self.c.summary()["quarantined"],1)
    def test_bridge_tamper_with_rehashed_file_rolls_back(self):
        b=self.bridge()
        with sqlite3.connect(b) as a:a.execute("UPDATE historical_evidence SET body=? WHERE layer='vst'",(json.dumps(dict(V,net="999")),))
        with self.assertRaises(ValueError):self.c.import_legacy(b,file_hash(b))
        self.assertEqual(self.c.summary()["unique_by_source"],{})
    def test_six_hour_immutable_review_and_no_promotion(self):
        self.record("vst","v",V)
        a=self.c.evaluate(21601);self.assertEqual(a["inputs"],{"vst":1})
        self.record("vst","v2",V)
        self.assertEqual(self.c.evaluate(21602),a)
        b=self.c.evaluate(43201);self.assertEqual(b["inputs"],{"vst":2})
        self.assertEqual(b["production_eligible"],0);self.assertFalse(b["publish"])
        with self.assertRaises(ValueError):self.c.evaluate(0) # invalid boundary
        print("REBUILD_FEEDBACK_CYCLE_OK fixture_only=true learn_per_evidence=true no_publish=true",flush=True)
    def test_reopen_and_reject_nonfixture_api(self):
        self.record("paper","p",P)
        with Cycle(self.p/"cycle.sqlite") as d:
            self.assertEqual(d.summary(),self.c.summary())
            with self.assertRaises(ValueError):d.record_fixture("paper","q",P,fingerprint(P),as_of=500,cohort="production")
        with self.assertRaises(FileExistsError):Cycle(self.p/"cycle.sqlite",create=True)
    def test_reject_nonfinite_and_false_vst_match(self):
        for row in (dict(V,net="NaN"),dict(V,status="ACCOUNTING_REVIEW")):
            with self.assertRaises(ValueError):self.record("vst","v",row)
        self.assertEqual(self.c.summary()["unique_by_source"],{})

class PostgreSQL(unittest.TestCase):
    def test_recovered_three_layer_fixture_and_idempotent_feedback(self):
        from rebuild.test_three_layer_lineage import proof_input, POLICY, LEGACY
        from rebuild.test_journal import BASE, contract, frame
        from rebuild.test_vst_routing_batch import CORE, ROUTER
        from rebuild.three_layer_lineage import ThreeLayerJournal
        from rebuild.journal import encode, sha
        t=tempfile.TemporaryDirectory();self.addCleanup(t.cleanup)
        j=ThreeLayerJournal(contract(),CORE,ROUTER,"fixture-cycle-integration",BASE,LEGACY,POLICY)
        self.addCleanup(j.close)
        f,d,rs,r,p,trade,h,legs=proof_input()
        j.commit_routed_frame(f,d,rs)
        # Virtual 240 minutes, exact frame continuity; explicitly fixture only.
        e=f["new_events"][0]
        for seq in range(2,961):
            j.commit_routed_frame(frame(seq,active=[e]),[],[])
        done=dict(e,payload={"follow":{str(i):{} for i in (1,3,5,15,30,60,120,240)},
                             "entries":{"market":{"filled":True,"side":"LONG","net":"-1"},
                                        "opposite":{"filled":True,"side":"SHORT","net":"2"}}})
        j.commit_routed_frame(frame(961,done=[done]),[],[])
        p["outcome_digest"]=sha(encode(done))
        j.record_paper_result(p)
        j.record_fixture_feedback(r["signal_id"],trade,h,legs)
        with Cycle(Path(t.name)/"cycle.sqlite",create=True) as c:
            x=c.sync_fixture_journal(j,as_of=BASE/1000+14500)
            self.assertEqual(x["new_feedback"],4)
            self.assertEqual(c.sync_fixture_journal(j,as_of=BASE/1000+14500)["new_feedback"],0)
            self.assertEqual(c.summary()["unique_by_source"],{"market":2,"paper":1,"vst":1})
            self.assertFalse(c.summary()["publish"])
        print("REBUILD_FEEDBACK_JOURNAL_OK virtual_240m=true fixture_only=true new_feedback=4",flush=True)
