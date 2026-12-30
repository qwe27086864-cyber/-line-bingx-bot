"""Contract fixtures: no venue trades or production evidence."""
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path
from rebuild.vst_readonly_intake import audit, load_snapshot, ro

C={"candidate_id":"C1","family_key":"LONG|UP","event_type":"UP","entry":"market","horizon_min":240,"rule":{"side":"LONG"},"first_seen":50}
K="UP|U|V|S|R|A|X"
V={"id":"old","candidate_id":"C1","event_id":"old-event","side":"LONG","policy_id":"CORE:market:H240","symbol":"BTC-USDT","available_at":250,"status":"MATCHED_PROVISIONAL","reason":None,"blocked_by":None,"pattern_key":K,"signal_at":100,"closed_at":240,"net":"1","paper_net":"2","baseline_source":"CORE_RECORDER","learning_source":"VST_DEMO_PROVISIONAL","execution_status":"CLOSED","due":None,"candidate":C,"expected_rows":1}

class Domain(unittest.TestCase):
    def setUp(self):
        temp=tempfile.TemporaryDirectory();self.addCleanup(temp.cleanup);d=Path(temp.name)
        self.old=d/'old.json';self.current=d/'current.json';self.m=d/'market.sqlite';self.p=d/'paper.sqlite'
        self.snapshot(self.old,[V]);self.n=dict(V,id='new',event_id='new-event',signal_at=310,closed_at=490,available_at=500)
        with sqlite3.connect(self.m) as c:
            c.executescript('CREATE TABLE meta(version,config); CREATE TABLE frames(seq INTEGER PRIMARY KEY,frame_hash); CREATE TABLE gaps(seq,reason); CREATE TABLE events(id PRIMARY KEY,seq,body); CREATE TABLE intents(id,side,PRIMARY KEY(id,side));')
            c.execute('INSERT INTO meta VALUES(?,?)',('PUBLIC_MARKET_INTAKE_SQLITE_V1',json.dumps({'epoch':'shadow-public-live-fixture','ttl_ms':45000})))
            c.executemany('INSERT INTO frames VALUES(?,?)',[(1,'a'*64),(2,'b'*64)])
            c.execute('INSERT INTO events VALUES(?,?,?)',('new-event',2,json.dumps({'symbol':'BTC-USDT','pattern_key':K,'decision_ms':310000})))
            c.execute('INSERT INTO intents VALUES(?,?)',('new-event','LONG'))
        with sqlite3.connect(self.p) as c:
            c.executescript('CREATE TABLE meta(version,source_epoch,start_seq,start_hash,started_at); CREATE TABLE receipts(seq INTEGER PRIMARY KEY,frame_hash); CREATE TABLE stopped(seq,reason); CREATE TABLE execution_learning_v1_signals(event_id,side,symbol,pattern_key,capture_delay_ms,PRIMARY KEY(event_id,side)); CREATE TABLE execution_learning_v1_outcomes(event_id,side,policy_id,source,PRIMARY KEY(event_id,side,policy_id));')
            c.execute('INSERT INTO meta VALUES(?,?,?,?,?)',('LIVE_PAPER_INTAKE_SQLITE_V1','shadow-public-live-fixture',1,'a'*64,'1970-01-01T00:05:00+00:00'))
            c.execute('INSERT INTO receipts VALUES(?,?)',(2,'b'*64));c.execute('INSERT INTO execution_learning_v1_signals VALUES(?,?,?,?,?)',('new-event','LONG','BTC-USDT',K,200))
    def snapshot(self,path,rows):
        path.write_text(json.dumps([dict(x,expected_rows=len(rows)) for x in rows]))
    def run_audit(self,rows=None):
        if rows is not None:self.snapshot(self.current,rows)
        return audit(self.old,self.m,self.p,current=self.current if rows is not None else None,as_of=600)
    def test_old_snapshot_is_not_new_source(self):
        raw=[x.read_bytes() for x in [self.old,self.m,self.p]]
        r=self.run_audit();self.assertEqual(r['state'],'WAIT_NEW_VST_SOURCE');self.assertEqual(r['old_unchanged'],1)
        self.assertEqual(r['eligible_new_vst'],0);self.assertFalse(r['separate_current_snapshot_supplied'])
        self.assertEqual(raw,[x.read_bytes() for x in [self.old,self.m,self.p]])
    def test_new_summary_not_core_result(self):
        r=self.run_audit([V,self.n]);self.assertEqual(r['new_source_block_reasons'],{'NO_EXACT_CORE_POLICY_OUTCOME':1});self.assertEqual(r['eligible_new_vst'],0)
    def test_generic_outcome_with_core_name_still_rejected(self):
        with sqlite3.connect(self.p) as c:c.execute('INSERT INTO execution_learning_v1_outcomes VALUES(?,?,?,?)',('new-event','LONG',V['policy_id'],'GENERIC_LIVE_SHADOW'))
        r=self.run_audit([V,self.n]);self.assertEqual(r['new_source_block_reasons'],{'GENERIC_PAPER_IS_NOT_CORE':1})
    def test_even_claimed_core_requires_native(self):
        with sqlite3.connect(self.p) as c:c.execute('INSERT INTO execution_learning_v1_outcomes VALUES(?,?,?,?)',('new-event','LONG',V['policy_id'],'CORE_RECORDER'))
        r=self.run_audit([V,self.n]);self.assertEqual(r['new_source_block_reasons'],{'WAIT_INDEPENDENT_CORE_AND_NATIVE_LEDGER':1});self.assertEqual(r['eligible_new_vst'],0);self.assertFalse(r['orders']);self.assertFalse(r['publish'])
    def test_old_revision_and_late_new_id_quarantined(self):
        r=self.run_audit([dict(V,net='99'),dict(self.n,signal_at=100)])
        self.assertEqual(r['old_revised_review_only'],1);self.assertEqual(r['new_source_block_reasons'],{'PRE_BOUNDARY_OR_LATE_LEGACY':1});self.assertEqual(r['eligible_new_vst'],0)
    def test_nonmatched_and_unknown_identity(self):
        r=self.run_audit([V,dict(self.n,status='ACCOUNTING_REVIEW'),dict(self.n,id='another',event_id='not-current')]);self.assertEqual(r['new_source_block_reasons'],{'SOURCE_NOT_ELIGIBLE':1,'NO_PROSPECTIVE_MARKET_EVENT':1})
    def test_missing_and_duplicate_source_rejected(self):
        for rows in ([self.n],[V,V]):
            with self.assertRaises(ValueError):self.run_audit(rows)
        self.current.write_text(json.dumps([dict(V,expected_rows=2)]))
        with self.assertRaises(ValueError):load_snapshot(self.current)
    def test_epoch_gap_and_receipt_mismatch(self):
        with sqlite3.connect(self.p) as c:c.execute("UPDATE receipts SET frame_hash='wrong'")
        with self.assertRaises(ValueError):self.run_audit()
        with sqlite3.connect(self.p) as c:c.execute('UPDATE receipts SET frame_hash=?',('b'*64,))
        with sqlite3.connect(self.m) as c:c.execute("INSERT INTO gaps VALUES(3,'fixture')")
        with self.assertRaises(ValueError):self.run_audit()
    def test_sources_readonly(self):
        c=ro(self.m);self.addCleanup(c.close)
        with self.assertRaises(sqlite3.OperationalError):c.execute('DELETE FROM events')
        print('VST_PROSPECTIVE_READONLY_INTAKE_OK fixture_only=true orders=false ledger_written=false')
