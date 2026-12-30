import json
import sqlite3
import tempfile
import unittest
from pathlib import Path
from rebuild.historical_archive import (Archive,build_bundle,ident,normalized,fingerprint,
                                        vst_proof,source_key)

C=dict(candidate_id="C1",family_key="LONG|UP",event_type="UP",entry="market",horizon_min=240,
       rule={"side":"LONG"},first_seen=50)
M=dict(event_id="e1",event_type="UP",pattern_key="UP|U|V|S|R|A|X",kind="market",side="LONG",
       signal_at=100,available_at=200,net="1",expected_rows=1)
P=dict(candidate_id="C1",event_id="e1",pattern_key=M["pattern_key"],signal_at=100,available_at=200,net="2")
V=dict(id="v1",candidate_id="C1",event_id="e1",pattern_key=M["pattern_key"],signal_at=100,
       available_at=250,closed_at=240,net="1",paper_net="2",side="LONG",policy_id="CORE:market:H240",
       status="MATCHED_PROVISIONAL",learning_source="VST_DEMO_PROVISIONAL",baseline_source="CORE_RECORDER")
def make(path):
    with sqlite3.connect(path) as d:
        d.execute("CREATE TABLE evidence(layer TEXT,k TEXT,proof TEXT,body TEXT,blocked INTEGER DEFAULT 0,PRIMARY KEY(layer,k))")
        d.execute("CREATE TABLE identities(k TEXT PRIMARY KEY,proof TEXT NOT NULL)")
        d.execute("CREATE TABLE conflicts(layer TEXT,k TEXT,proof TEXT,body TEXT,PRIMARY KEY(layer,k,proof))")
        d.execute("INSERT INTO identities VALUES(?,?)",("C1",ident(C)))
        rows=[("market",source_key(["e1","market"]),fingerprint([normalized(M,500),M["pattern_key"],M["side"],M["event_type"]]),json.dumps(M),0),
              ("paper",source_key(["C1","e1"]),fingerprint([normalized(P,500),P["pattern_key"],ident(C)]),json.dumps(P),0),
              ("vst",source_key("v1"),vst_proof(V,C,500),json.dumps(V),0)]
        d.executemany("INSERT INTO evidence VALUES(?,?,?,?,?)",rows)
def current(**kwargs):
    return [dict(V,candidate=C,expected_rows=1,**kwargs)]
class Domain(unittest.TestCase):
    def setUp(self):
        t=tempfile.TemporaryDirectory();self.addCleanup(t.cleanup)
        self.src=Path(t.name)/"old.sqlite";self.dest=Path(t.name)/"new.sqlite";make(self.src)
    def build(self,rows=None,candidates=None,cutoff=300):
        return build_bundle(self.src,self.dest,[C] if candidates is None else candidates,
                            current() if rows is None else rows,as_of=500,cutoff=cutoff)
    def test_complete_legacy_bundle_preserves_source_bytes(self):
        before=self.src.read_bytes()
        r=self.build()
        self.assertEqual(r["counts"],{"market":{"LEGACY_SETTLED_MARKET":1},"paper":{"LEGACY_SETTLED_PAPER":1},"vst":{"LEGACY_SETTLED_VST":1}})
        self.assertEqual(r["current_matched_missing_archive"],0)
        self.assertEqual(self.src.read_bytes(),before)
        self.assertFalse(r["publish"]);self.assertFalse(r["production_ready"])
        with sqlite3.connect(self.dest) as d:
            self.assertEqual(d.execute("SELECT count(*) FROM historical_evidence").fetchone()[0],3)
        with self.assertRaises(ValueError):self.build()
    def test_late_legacy_is_preserved_not_admitted(self):
        r=self.build(cutoff=225)
        self.assertEqual(r["counts"]["vst"],{"LATE_LEGACY_REVIEW":1})
        self.assertEqual(r["historical_evidence_rows"],3)
    def test_block_and_changed_body_are_not_eligible(self):
        with sqlite3.connect(self.src) as d:
            d.execute("UPDATE evidence SET blocked=1 WHERE layer='paper'")
            d.execute("UPDATE evidence SET body=? WHERE layer='market'",(json.dumps(dict(M,net="999")),))
        r=self.build()
        self.assertEqual(r["counts"]["paper"],{"QUARANTINED_ARCHIVE_CONFLICT":1})
        self.assertEqual(r["counts"]["market"],{"INVALID_EVIDENCE":1})
        self.assertEqual(r["historical_evidence_rows"],3)
    def test_vst_current_revisions_and_missing_archive(self):
        rows=[dict(V,net="99",candidate=C,expected_rows=2),dict(V,id="v2",candidate=C,expected_rows=2)]
        r=self.build(rows)
        self.assertEqual(r["counts"]["vst"],{"REVISED_CURRENT_VST":1})
        self.assertEqual(r["current_matched_missing_archive"],1)
    def test_incomplete_duplicates_and_identity_change_reject_whole_snapshot(self):
        for rows in ([dict(V,expected_rows=2)], [dict(V,expected_rows=2)]*2,
                     [dict(V,candidate=dict(C,first_seen=51),expected_rows=1)]):
            with self.assertRaises(ValueError):self.build(rows)
            self.assertFalse(self.dest.exists())
    def test_nonmatched_is_not_admitted(self):
        rows=[dict(V,status="ACCOUNTING_REVIEW",candidate=C,expected_rows=1)]
        r=self.build(rows)
        self.assertEqual(r["counts"]["vst"],{"UNVERIFIED_CURRENT_VST":1})
    def test_read_only_source(self):
        with Archive(self.src) as a:
            with self.assertRaises(sqlite3.OperationalError):a.db.execute("DELETE FROM evidence")
    def test_unknown_retired_candidate_preserved(self):
        rows=[dict(V,expected_rows=1)]
        r=self.build(rows,candidates=[])
        self.assertEqual(r["counts"]["paper"],{"UNVERIFIED_CANDIDATE":1})
        self.assertEqual(r["counts"]["vst"],{"UNVERIFIED_CANDIDATE":1})
        print("REBUILD_LEGACY_ARCHIVE_BRIDGE_OK source_rows=3 preserved=3 fixture_only=true publish=false",flush=True)

    def test_late_or_missing_source_never_turns_into_new_trade(self):
        v=dict(V,id="other",expected_rows=1,candidate=C)
        r=self.build([v])
        self.assertEqual(r["counts"]["vst"],{"UNVERIFIED_CURRENT_VST":1})
        self.assertEqual(r["current_matched_missing_archive"],1)
        self.assertFalse(r["new_vst_cohort"]);self.assertFalse(r["orders"])
    def test_large_bundle_hash_stable(self):
        with sqlite3.connect(self.src) as d:
            for i in range(2500):
                r=dict(M,event_id=f"m-{i}")
                d.execute("INSERT INTO evidence VALUES(?,?,?,?,?)",
                          ("market",source_key([r["event_id"],r["kind"]]),fingerprint([normalized(r,500),r["pattern_key"],r["side"],r["event_type"]]),json.dumps(r),0))
        a=self.build()
        other=self.dest.with_name("second.sqlite")
        b=build_bundle(self.src,other,[C],current(),as_of=500,cutoff=300)
        self.assertEqual(a,b);self.assertEqual(a["historical_evidence_rows"],2503)
        self.assertEqual(a["counts"]["market"]["LEGACY_SETTLED_MARKET"],2501)
        print("REBUILD_ARCHIVE_STREAM_OK rows=2503 stable_digest=true fixture_only=true",flush=True)
