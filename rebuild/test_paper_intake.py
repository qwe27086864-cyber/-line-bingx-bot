import copy
from datetime import timedelta
from pathlib import Path
import tempfile
import unittest
from rebuild.journal import Rejected, ZERO, encode, sha
from rebuild.test_journal import BASE,frame,event
from rebuild.paper_intake import PaperJournal, functions, instant, ticks

def make_event():
    e=event()
    e["payload"]={"pattern_key":e["pattern_key"],"decision_time":instant(e["decision_ms"]).isoformat(),
                  "side":"LONG","entries":{"market":{"px":100.0}}}
    return e

class Domain(unittest.TestCase):
    def setUp(self):
        t=tempfile.TemporaryDirectory();self.addCleanup(t.cleanup)
        self.now=instant(BASE+200)
        self.j=PaperJournal(Path(t.name)/"paper.sqlite","shadow-public-live-test",0,ZERO,
                            instant(BASE),lambda:self.now)
        self.addCleanup(self.j.close)
    def apply(self,f,expected):
        self.now=instant(f["observed_ms"]+100)
        prev=self.j.last()[1]
        return self.j.apply(f,prev,sha(prev+":"+encode(f)),expected)
    def test_original_pair_and_tp_sl(self):
        e=make_event()
        f=frame(1,[e],[e]);r=self.apply(f,[("new-1","LONG"),("new-1","SHORT")])
        self.assertEqual(r["captures"],2)
        self.assertEqual(r["policy_results"],0)
        q=frame(2,[e])
        q["quotes"][e["symbol"]].update(last="107",bid="106.9",ask="107.1")
        r=self.apply(q,[])
        self.assertEqual(r["policy_results"],8)
        legs=self.j.db.execute("SELECT side,exit_reason,count(*) FROM execution_learning_v1_outcomes GROUP BY side,exit_reason").fetchall()
        self.assertEqual([tuple(x) for x in legs],[("LONG","TP",4),("SHORT","SL",4)])
        self.assertLessEqual(r["max_delay_ms"],45000)
    def test_original_virtual_full_240m_no_early_timeout(self):
        e=make_event()
        self.apply(frame(1,[e],[e]),[("new-1","LONG"),("new-1","SHORT")])
        for seq in range(2,962):
            f=frame(seq,[e])
            r=self.apply(f,[])
            if seq==240:
                self.assertEqual(r["policy_results"],0)
        self.assertEqual(r["policy_results"],14)
        self.assertEqual(self.j.db.execute("SELECT count(*) FROM execution_learning_v1_signals WHERE status='CLOSED'").fetchone()[0],2)
        self.assertEqual(self.j.db.execute("SELECT count(*) FROM execution_learning_v1_outcomes WHERE exit_reason='TIMEOUT_240'").fetchone()[0],6)
        print("PAPER_INTAKE_VIRTUAL_240M_OK fixture_only=true outcomes=14")
    def test_exact_source_and_clock(self):
        ns,sql=functions(instant(BASE))
        self.assertEqual(ns["SIGNAL_MAX_AGE_SECONDS"],45)
        self.assertEqual(len(ns["POLICIES"]),7)
        self.assertEqual(len(sql),6)
    def test_no_partial_pairs_on_inconsistent_source(self):
        e=make_event()
        with self.assertRaises(Rejected):self.apply(frame(1,[e],[e]),[("new-1","LONG")])
        self.assertEqual(self.j.db.execute("SELECT count(*) FROM execution_learning_v1_signals").fetchone()[0],0)
        self.assertEqual(self.j.last(),(0,ZERO))
    def test_late_input_and_hash_rejected(self):
        f=frame(1)
        self.now=instant(f["observed_ms"]+15000)
        with self.assertRaises(Rejected):self.j.apply(f,ZERO,sha(ZERO+":"+encode(f)),[])
        self.now=instant(f["observed_ms"]+100)
        with self.assertRaises(Rejected):self.j.apply(f,ZERO,"a"*64,[])
        self.assertEqual(self.j.last(),(0,ZERO))
    def test_gap_and_clock_regression(self):
        self.apply(frame(1),[])
        with self.assertRaises(Rejected):self.apply(frame(3),[])
        f=frame(2);f["scheduled_ms"]+=15000;f["observed_ms"]+=15000
        with self.assertRaises(Rejected):self.apply(f,[])
        self.assertEqual(self.j.last()[0],1)
    def test_stop_seals_epoch(self):
        self.apply(frame(1),[])
        self.j.stop("synthetic failure")
        with self.assertRaises(Rejected):self.apply(frame(2),[])
    def test_no_replay_before_prospective_boundary(self):
        e=make_event();f=frame(1,[e],[])
        self.apply(f,[])
        self.assertEqual(self.j.db.execute("SELECT count(*) FROM execution_learning_v1_signals").fetchone()[0],0)
        print("PAPER_INTAKE_PROSPECTIVE_OK fixture_only=true orders=false")

class PostgreSQL(unittest.TestCase):
    def test_same_original_source_same_evidence(self):
        import psycopg
        from psycopg import sql
        from psycopg.rows import dict_row
        import execution_learning_v1 as base
        from rebuild.journal import Journal,DSN
        from rebuild.test_journal import contract
        from rebuild.public_shadow import paper_connection
        from datetime import datetime,timezone
        import time
        # Actual disposable PostgreSQL, exact original functions and same input.
        j=Journal(contract());self.addCleanup(j.close)
        pg=paper_connection(j);self.addCleanup(pg.close)
        t=tempfile.TemporaryDirectory();self.addCleanup(t.cleanup)
        stamp=int(time.time()*1000)-500
        e=make_event();e["decision_ms"]=stamp+100
        e["payload"]["decision_time"]=instant(e["decision_ms"]).isoformat()
        f=frame(1,[e],[e])
        for k in ("scheduled_ms","observed_ms","capture_ms"):f[k]+=stamp-BASE
        for q in f["quotes"].values():q["observed_ms"]=f["observed_ms"]
        actual=instant(stamp+200)
        old_start=base.SERVICE_STARTED_AT;old_clock=base.now_utc
        start=instant(stamp)
        base.SERVICE_STARTED_AT=start;base.now_utc=lambda:actual
        self.addCleanup(setattr,base,"SERVICE_STARTED_AT",old_start)
        self.addCleanup(setattr,base,"now_utc",old_clock)
        p=PaperJournal(Path(t.name)/"p.sqlite","shadow-public-live-test",0,ZERO,start,lambda:actual);self.addCleanup(p.close)
        j.commit_frame(f)
        # PostgreSQL server wall time is actual current, signal is intentionally fresh.
        with pg.transaction():
            base.scan_fresh_signals(pg,ticks(f));base.update_open_signals(pg,ticks(f))
        p.apply(f,ZERO,sha(ZERO+":"+encode(f)),[("new-1","LONG"),("new-1","SHORT")])
        a=pg.execute("SELECT event_id,side,policy_state,observed_entry_price FROM execution_learning_v1_signals ORDER BY event_id,side").fetchall()
        b=p.db.execute("SELECT event_id,side,policy_state,observed_entry_price FROM execution_learning_v1_signals ORDER BY event_id,side").fetchall()
        import json
        self.assertEqual([(x["event_id"],x["side"],x["policy_state"],x["observed_entry_price"]) for x in a],
                         [(x["event_id"],x["side"],json.loads(x["policy_state"]),x["observed_entry_price"]) for x in b])
        self.assertEqual(len(a),2)
        q=frame(2,[e])
        for k in ("scheduled_ms","observed_ms","capture_ms"):q[k]+=stamp-BASE
        for quote in q["quotes"].values():quote["observed_ms"]=q["observed_ms"]
        q["quotes"][e["symbol"]].update(last="107",bid="106.9",ask="107.1")
        actual=instant(q["observed_ms"]+100)
        j.commit_frame(q)
        with pg.transaction():base.update_open_signals(pg,ticks(q))
        p.apply(q,sha(ZERO+":"+encode(f)),sha(sha(ZERO+":"+encode(f))+":"+encode(q)),[])
        cols="event_id,side,policy_id,exit_reason,gross_return_pct,net_pct,mfe_pct,mae_pct,observed_minutes"
        a=pg.execute("SELECT "+cols+" FROM execution_learning_v1_outcomes ORDER BY event_id,side,policy_id").fetchall()
        b=p.db.execute("SELECT "+cols+" FROM execution_learning_v1_outcomes ORDER BY event_id,side,policy_id").fetchall()
        self.assertEqual([tuple(x.values()) for x in a],[tuple(x) for x in b])
        self.assertEqual(len(a),8)
        print("PAPER_INTAKE_ORIGINAL_POSTGRES_PARITY_OK pairs=2 outcomes=8 fixture_only=true orders=false")

if __name__=="__main__":unittest.main()
