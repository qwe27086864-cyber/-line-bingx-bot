import ast
import contextlib
import copy
import datetime as dt
import os
import threading
import unittest
from unittest.mock import patch
from handoff_safety import *
from recorder_handoff_v1 import candidate_source
from paper_handoff_v1 import first_poll_floor,poll_once

class Cursor:
    def __init__(self,row):self.row=row
    def fetchone(self):return self.row

class FakeConn:
    def __init__(self, role="new", old_count=0, lock=True, dictrow=False):
        self.role=role;self.old_count=old_count;self.lock=lock;self.dictrow=dictrow
        self.closed=False;self.committed=[];self.pending=[];self.in_tx=False
    def execute(self,sql,args=()):
        if sql=="SELECT session_user":v=self.role
        elif "pg_stat_activity" in sql:v=self.old_count
        elif "pg_try_advisory_lock" in sql:v=self.lock
        else:
            (self.pending if self.in_tx else self.committed).append((sql,args))
            v=True
        return Cursor({"v":v} if self.dictrow else (v,))
    @contextlib.contextmanager
    def transaction(self):
        self.in_tx=True
        try:
            yield
        except BaseException:
            self.pending=[]
            raise
        else:
            self.committed.extend(self.pending);self.pending=[]
        finally:self.in_tx=False

NOW=1_800_000_000
def event(age=65,follow=(1,),cursor=0):
    return {"id":"e1","symbol":"BTC-USDT","_t0":NOW-age,
            "_next":cursor,"entries":{"market":{"filled":True,"net":1}},
            "follow":{str(m):{"entries":{"market":{"net":m}}} for m in follow}}
class RestoreTests(unittest.TestCase):
    def test_legacy_cursor_repair_no_mutation(self):
        original=event();saved=copy.deepcopy(original)
        e=restore_checkpoint("e1",original,NOW,15)
        self.assertEqual(e["_next"],1)
        self.assertEqual(e["follow"],saved["follow"])
        self.assertEqual(original,saved)
    def test_false_advanced_cursor_repair(self):
        self.assertEqual(restore_checkpoint("e1",event(cursor=6),NOW,15)["_next"],1)
    def test_identity_mismatch(self):
        with self.assertRaises(RestoreRejected):restore_checkpoint("e2",event(),NOW,15)
    def test_no_invented_horizon(self):
        with self.assertRaisesRegex(RestoreRejected,"missed_observation"):
            restore_checkpoint("e1",event(age=200),NOW,15)
    def test_gap(self):
        with self.assertRaisesRegex(RestoreRejected,"noncontiguous"):
            restore_checkpoint("e1",event(age=200,follow=(3,)),NOW,15)
    def test_stale(self):
        with self.assertRaisesRegex(RestoreRejected,"outside"):
            restore_checkpoint("e1",event(age=6*3600),NOW,15)
    def test_empty_valid(self):
        self.assertEqual(restore_checkpoint("e1",event(age=30,follow=()),NOW,15)["_next"],0)
    def test_future_invalid(self):
        with self.assertRaises(RestoreRejected):restore_checkpoint("e1",event(age=-1),NOW,15)
    def test_final_checkpoint_unchanged(self):
        e=event(age=14400,follow=FOLLOW,cursor=7)
        self.assertEqual(restore_checkpoint("e1",e,NOW,15)["_next"],8)
class GuardTests(unittest.TestCase):
    env={"HANDOFF_LEGACY_DRAINED":"1","HANDOFF_OLD_ROLE":"old","HANDOFF_NEW_ROLE":"new","HANDOFF_LEGACY_CLIENT_ADDRS":"10.1.2.3"}
    def test_unapproved_legacy_fails(self):
        with patch.dict(os.environ,{},clear=True):
            with self.assertRaises(HandoffAbort):take_writer(FakeConn(),MARKET_LOCK)
    def test_legacy_connection_fails(self):
        with patch.dict(os.environ,self.env,clear=True):
            with self.assertRaises(HandoffAbort):take_writer(FakeConn(old_count=1),MARKET_LOCK)
    def test_wrong_auth_fails(self):
        with patch.dict(os.environ,self.env,clear=True):
            with self.assertRaises(HandoffAbort):take_writer(FakeConn(role="old"),MARKET_LOCK)
    def test_lease_collision_fails(self):
        with patch.dict(os.environ,self.env,clear=True):
            with self.assertRaises(HandoffAbort):take_writer(FakeConn(lock=False),MARKET_LOCK)
    def test_tuple_and_dict(self):
        with patch.dict(os.environ,self.env,clear=True):
            for d in (False,True):
                c=FakeConn(dictrow=d)
                self.assertIs(take_writer(c,MARKET_LOCK),c)
    def test_disconnected_no_reconnect(self):
        c=FakeConn();c.closed=True
        with self.assertRaises(HandoffAbort):require_writer(c)
class DiscoveryTests(unittest.TestCase):
    def test_commit_together(self):
        c=FakeConn();stop=threading.Event()
        def work(c):
            c.execute("learning");return {"run_id":"r1","errors":[],"v5_regime_memory":{}}
        atomic_discovery(c,work,stop,lambda x,r:x.execute("checkpoint",(r,)))
        self.assertEqual([x[0] for x in c.committed],["SET TRANSACTION ISOLATION LEVEL REPEATABLE READ","learning","checkpoint"])
    def test_rollback_if_error(self):
        c=FakeConn();stop=threading.Event()
        def work(c):
            c.execute("learning");return {"run_id":"r1","errors":["failed"],"v5_regime_memory":{}}
        with self.assertRaises(HandoffAbort):atomic_discovery(c,work,stop,lambda *_:None)
        self.assertEqual(c.committed,[])
    def test_rollback_if_interrupted(self):
        c=FakeConn();stop=threading.Event()
        def work(c):
            c.execute("learning");stop.set();return {"run_id":"r1","v5_regime_memory":{}}
        with self.assertRaises(HandoffAbort):atomic_discovery(c,work,stop,lambda *_:None)
        self.assertEqual(c.committed,[])
    def test_v5_unfinished_rollback(self):
        c=FakeConn()
        with self.assertRaises(HandoffAbort):atomic_discovery(c,lambda c:{"run_id":"r1"},threading.Event(),lambda *_:None)
        self.assertEqual(c.committed,[])
    def test_capture_not_waiting_for_discovery_mock(self):
        c=FakeConn();d=FakeConn();started=threading.Event();release=threading.Event()
        class Base:
            PRICE_POLL_SECONDS=10
            def get_all_tickers(self):return {"BTC":1}
            def scan_fresh_signals(self,c,t):c.execute("capture")
            def update_open_signals(self,c,t):c.execute("settle")
            def refresh_counts(self,c):pass
        def work(c):
            started.set();release.wait(3);return {"run_id":"r","v5_regime_memory":{}}
        t=threading.Thread(target=atomic_discovery,args=(d,work,threading.Event(),lambda *_:None));t.start()
        try:
            self.assertTrue(started.wait(1))
            poll_once(Base(),c,0,100)
            self.assertEqual([p[0] for p in c.committed],["capture","settle"])
            self.assertTrue(t.is_alive())
        finally:
            release.set();t.join()
    def test_freshness_not_extended(self):
        now=dt.datetime.now(dt.timezone.utc)
        self.assertEqual(first_poll_floor(now,45),now-dt.timedelta(seconds=45))
class ActualSourceTests(unittest.TestCase):
    def test_exact_recorder_patch_compiles_and_guards(self):
        p,s=candidate_source();ast.parse(s)
        self.assertIn('e["_next"]+=1;save(e)',s)
        self.assertIn("WHERE NOT market_research_v8_events.finalized RETURNING event_id",s)
        self.assertIn('with dbc().transaction():\n        save(e,True)',s)
        self.assertIn("HANDOFF_DRAIN_OK",s)
        self.assertEqual(s.count(');save(e);ACTIVE[e["id"]]=e;'),3)
        self.assertIn("active_restored",s)
        self.assertIn("V2_CORE_ONLY",s)
    def test_finish_function_rolls_back_conflict(self):
        _,src=candidate_source()
        node=next(x for x in ast.parse(src).body if isinstance(x,ast.FunctionDef) and x.name=="finish")
        mod=ast.Module(body=[node],type_ignores=[]);c=FakeConn()
        # Use actual patched finish AST; simulated DB returns outcome conflict.
        def saver(e,final):c.execute("event_finalized")
        def q(sql,args):c.execute("outcome");return Cursor(None)
        ns={"dbc":lambda:c,"save":saver,"q":q,"HandoffAbort":HandoffAbort,"json":__import__("json")}
        exec(compile(mod,"<actual-finish>","exec"),ns)
        e={"id":"id","symbol":"S","event_type":"X","pattern_key":"p","success":True,"entries":{"market":{"net":1,"mfe":1,"mae":0}}}
        with self.assertRaises(HandoffAbort):ns["finish"](e)
        self.assertEqual(c.committed,[])
if __name__=="__main__":unittest.main(verbosity=2)
