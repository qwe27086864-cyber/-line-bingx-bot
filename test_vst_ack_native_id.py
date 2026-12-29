"""Pure offline tests. No requests, credentials, external database or orders."""
import copy
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path
from vst_ack_native_id import KEY, capture, locator, persist_locator, verify_native
from prepare_vst_ack_native import one, prepare

P = {"clientOrderId":"v5"+"a"*32,"symbol":"TEST-USDT","side":"SELL",
     "positionSide":"SHORT","quantity":"10.0"}
OID = "1234567890123456789"
R = {"orderId":OID,"clientOrderId":P["clientOrderId"],"symbol":P["symbol"],
     "side":P["side"],"positionSide":P["positionSide"],"origQty":"10","status":"FILLED",
     "executedQty":"10","avgPrice":"1"}

class SQLiteStore:
    def __init__(self, filename):
        self.db=sqlite3.connect(filename)
        self.db.execute("CREATE TABLE IF NOT EXISTS intents(id TEXT PRIMARY KEY,state TEXT,data TEXT)")
        self.db.execute("CREATE TABLE IF NOT EXISTS audit(event TEXT,data TEXT)")
        self.db.execute("CREATE TABLE IF NOT EXISTS learning(id TEXT PRIMARY KEY,data TEXT)")
    def save(self,t,state,event):
        with self.db:
            self.db.execute("INSERT INTO intents VALUES(?,?,?) ON CONFLICT(id) DO UPDATE SET state=excluded.state,data=excluded.data",(t["id"],state,json.dumps(t)))
            self.db.execute("INSERT INTO audit VALUES(?,?)",(event,json.dumps(t)))
    def load(self,i):
        s,t=self.db.execute("SELECT state,data FROM intents WHERE id=?",(i,)).fetchone()
        return s,json.loads(t)
    def active_all(self):
        return [(s,json.loads(t)) for s,t in self.db.execute("SELECT state,data FROM intents WHERE state NOT IN ('CLOSED','NO_FILL')")]
    def close(self):
        self.db.close()

class NativeAckTests(unittest.TestCase):
    def test_full_and_partial_response_locator_only(self):
        self.assertEqual(capture(P,{"order":R})["orderId"],OID)
        self.assertEqual(capture(P,{"orderID":int(OID),"clientOrderID":P["clientOrderId"]})["orderId"],OID)
        self.assertIsNone(capture(P,{"orderId":OID}))
    def test_inconsistent_aliases_and_types_rejected(self):
        for change in ({"orderID":"999"},{"clientOrderID":"other"},{"orderId":False},
                       {"orderId":"1.5"},{"orderId":0},{"orderId":"1e5"}):
            self.assertIsNone(capture(P,{**R,**change}))
    def test_wrong_request_identity_rejected(self):
        for change in ({"symbol":"OTHER"},{"side":"BUY"},{"positionSide":"LONG"},
                       {"origQty":"10.0000000000000000000000000001"},{"origQty":"NaN"},
                       {"quantity":"11"},{"clientOrderId":"other"}):
            self.assertIsNone(capture(P,{**R,**change}))
    def test_exit_exact_position_and_distinct_leg(self):
        p={**P,"clientOrderId":"v5"+"b"*32,"side":"BUY","positionId":"23"}
        r={**R,"clientOrderId":p["clientOrderId"],"side":"BUY","positionId":"23","orderId":"987"}
        self.assertIsNone(capture(p,{**r,"positionId":"24"}))
        t={"id":"intent",KEY:{P["clientOrderId"]:capture(P,R),p["clientOrderId"]:capture(p,r)}}
        self.assertEqual(locator(t,p),"987")
        self.assertEqual(locator(t,P),OID)
        self.assertIsNone(locator(t,{**p,"positionId":"24"}))
    def test_restart_after_durable_pending_ack(self):
        with tempfile.TemporaryDirectory() as tmp:
            file=Path(tmp)/"test.db";s=SQLiteStore(file)
            original={"id":"intent","qty":"10","learning_batch":"historic"}
            s.save(original,"ENTRY_PENDING","BEFORE_POST")
            with s.db:s.db.execute("INSERT INTO learning VALUES('prior','untouched')")
            self.assertTrue(persist_locator(s,original,"ENTRY_PENDING",P,{"order":R}))
            s.close();s=SQLiteStore(file)
            state,restored=s.load("intent")
            self.assertEqual(state,"ENTRY_PENDING")
            self.assertEqual(locator(restored,P),OID)
            self.assertEqual(restored["learning_batch"],"historic")
            self.assertEqual(s.db.execute("SELECT * FROM learning").fetchall(),[("prior","untouched")])
            self.assertEqual(s.db.execute("SELECT event FROM audit").fetchall(),[("BEFORE_POST",),("ACK_NATIVE_ID_RECORDED",)])
            s.close()
    def test_save_failure_leaves_pending_without_in_memory_evidence(self):
        class Broken:
            def save(self,*args):raise OSError("simulated disk failure")
        t={"id":"intent"}
        with self.assertRaises(OSError):persist_locator(Broken(),t,"ENTRY_PENDING",P,R)
        self.assertNotIn(KEY,t)
    def test_malformed_old_ledger_falls_back_and_conflict_rejects(self):
        for t in ({},{"id":"intent",KEY:None},{KEY:{P["clientOrderId"]:{"orderId":OID}}}):
            self.assertIsNone(locator(t,P))
        with tempfile.TemporaryDirectory() as tmp:
            s=SQLiteStore(Path(tmp)/"test.db");t={"id":"intent"}
            persist_locator(s,t,"ENTRY_PENDING",P,R)
            before=copy.deepcopy(t)
            with self.assertRaises(ValueError):persist_locator(s,t,"ENTRY_PENDING",P,{**R,"orderId":"987"})
            self.assertEqual(t,before);s.close()
    def test_reject_other_native_order_even_after_verifier(self):
        result=(OID,"FILLED",10,1)
        self.assertEqual(verify_native(result,OID,R,P),result)
        with self.assertRaises(ValueError):verify_native(result,"987",R,P)
        with self.assertRaises(ValueError):verify_native(result,OID,{**R,"orderID":"987"},P)
        self.assertEqual(verify_native(result,None,R,P),result)
    def test_no_fill_inferred_from_sparse_post(self):
        with tempfile.TemporaryDirectory() as tmp:
            s=SQLiteStore(Path(tmp)/"test.db");t={"id":"intent"}
            self.assertTrue(persist_locator(s,t,"EXIT_PENDING",P,{"orderId":OID,"clientOrderId":P["clientOrderId"]}))
            state,stored=s.load("intent")
            self.assertEqual(state,"EXIT_PENDING")
            self.assertNotIn("exit_order",stored);self.assertNotIn("entry_order",stored)
            s.close()
    def test_source_patcher_rejects_unreviewed_and_existing_path(self):
        with tempfile.TemporaryDirectory() as tmp:
            src=Path(tmp)/"source";src.mkdir()
            (src/"multi_core.py").write_text("unreviewed")
            dest=Path(tmp)/"out"
            with self.assertRaisesRegex(ValueError,"UNREVIEWED_SOURCE"):prepare(src,dest)
            self.assertFalse(dest.exists());dest.mkdir()
            with self.assertRaisesRegex(ValueError,"OUTPUT_MUST_NOT_EXIST"):prepare(src,dest)
            with self.assertRaises(ValueError):one("a a","a","b")
    def test_ack_write_keeps_unrelated_prior_intents_and_learning(self):
        with tempfile.TemporaryDirectory() as tmp:
            s=SQLiteStore(Path(tmp)/"test.db")
            s.save({"id":"prior","historical":True},"CLOSED","historic")
            s.save({"id":"active","qty":"10"},"ENTRY_PENDING","BEFORE_POST")
            t=s.load("active")[1];persist_locator(s,t,"ENTRY_PENDING",P,R)
            self.assertEqual(s.load("prior"),("CLOSED",{"id":"prior","historical":True}))
            s.close()

if __name__=="__main__":unittest.main(verbosity=2)
