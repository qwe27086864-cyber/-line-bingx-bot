"""Exact-byte reviewed copy integration with real Store, request and feedback.
Only local source copies, temp SQLite, fake order responses. Does not attest
the running process or access its filesystem. Never imports production modules.
"""
import argparse
import ast
import copy
import hashlib
import json
from decimal import Decimal as D
from pathlib import Path
import sqlite3
import tempfile
import time
from types import SimpleNamespace
import unittest

from prepare_vst_ack_native import verify_source_bundle
from vst_ack_native_id import KEY, persist_locator, locator
from test_vst_ack_source_integration import extract

SOURCE = None
class CopyContract(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        contents=verify_source_bundle(SOURCE)
        # Only defined code fragments; no top-level calls or module imports.
        core=SimpleNamespace(is_core=lambda _:True)
        v={"sqlite3":sqlite3,"json":json,"time":time,"hashlib":hashlib,"core":core,"D":D}
        extract(SOURCE/"vst5.py",{"cid","request"},v)
        extract(SOURCE/"vst5.py",{"__init__","save","finish","seen"},v,klass="Store")
        cls.store=v["Store"]; cls.request=staticmethod(v["request"]);cls.cid=staticmethod(v["cid"])
        a={"v":SimpleNamespace(request=v["request"]),"SEPARATE":"SEPARATE_ISOLATED"}
        extract(SOURCE/"multi_core.py",{"req"},a)
        cls.req=staticmethod(a["req"])
        tree=ast.parse(contents["feedback_sync.py"])
        fields=next(n for n in tree.body if isinstance(n,ast.Assign) and any(isinstance(x,ast.Name) and x.id=="FIELDS" for x in n.targets))
        f={"D":D,"core":core}
        exec(compile(ast.Module(body=[fields],type_ignores=[]),"<fields>","exec"),f)
        extract(SOURCE/"feedback_sync.py",{"num","pair"},f)
        cls.pair=staticmethod(f["pair"]);cls.fields=f["FIELDS"]
        cls.fingerprint_nodes=[]
        for node in ast.walk(tree):
            if isinstance(node,ast.For) and isinstance(node.target,ast.Name) and node.target.id=="t":
                for stmt in node.body:
                    if isinstance(stmt,ast.Assign) and isinstance(stmt.targets[0],ast.Name) and stmt.targets[0].id=="fingerprint_fields":
                        idx=node.body.index(stmt);cls.fingerprint_nodes=node.body[idx:idx+4];break
                if cls.fingerprint_nodes:break
        if not cls.fingerprint_nodes:raise AssertionError("fingerprint procedure absent")
    def sample(self,side="SHORT"):
        t={"candidate_id":"fixture-candidate","event_id":"fixture-event","symbol":"TEST-USDT",
           "policy_id":"fixture-core","side":side,"qty":"10.0","margin_mode":"SEPARATE_ISOLATED",
           "position_id":"42","entry":"1","exit":"1.1","reason":"TIMEOUT","net_pnl":"0.8",
           "feedback_status":"EXCHANGE_REPORTED_PROVISIONAL","prior_learning":"original"}
        t["id"]=self.cid(t["candidate_id"],t["event_id"],"entry")
        return t
    def response(self,p,oid):
        return {"order":{"orderId":oid,"clientOrderId":p["clientOrderId"],"symbol":p["symbol"],
                         "side":p["side"],"positionSide":p["positionSide"],"origQty":p["quantity"]}}
    def fingerprint(self,t):
        ns={"t":t,"FIELDS":self.fields,"json":json,"hashlib":hashlib}
        exec(compile(ast.Module(body=self.fingerprint_nodes,type_ignores=[]),"<actual fingerprint>","exec"),ns)
        return ns["fingerprint"]
    def test_actual_request_distinct_long_and_short_entry_exit_ids(self):
        for side,entry,exit in (("LONG","BUY","SELL"),("SHORT","SELL","BUY")):
            t=self.sample(side);a=self.req(t,True);b=self.req(t,False)
            self.assertEqual((a["side"],b["side"]),(entry,exit))
            self.assertNotEqual(a["clientOrderId"],b["clientOrderId"])
            self.assertNotIn("positionId",a);self.assertEqual(b["positionId"],"42")
    def test_actual_sqlite_store_restart_and_atomic_audit(self):
        with tempfile.TemporaryDirectory() as directory:
            p=Path(directory)/"copy-test.sqlite"
            store=self.store(p);t=self.sample()
            historical={"id":"historical","feedback_status":"EXCHANGE_REPORTED_PROVISIONAL","net_pnl":"7.1"}
            store.save(historical,"OPEN","old-open");store.finish(historical)
            before=tuple(store.db.execute("SELECT id,data FROM feedback WHERE id='historical'").fetchone())
            store.save(t,"ENTRY_PENDING","BEFORE_POST");req=self.req(t,True)
            self.assertTrue(persist_locator(store,t,"ENTRY_PENDING",req,self.response(req,"112233")))
            store.db.close();store=self.store(p)
            row=store.db.execute("SELECT state,data FROM intents WHERE id=?",(t["id"],)).fetchone()
            self.assertEqual(row["state"],"ENTRY_PENDING");after=json.loads(row["data"])
            self.assertEqual(locator(after,req),"112233")
            self.assertEqual(after["prior_learning"],"original")
            self.assertEqual(tuple(store.db.execute("SELECT id,data FROM feedback WHERE id='historical'").fetchone()),before)
            self.assertEqual(store.db.execute("SELECT count(*) FROM audit WHERE event='ACK_NATIVE_ID_RECORDED'").fetchone()[0],1)
            self.assertEqual(store.db.execute("PRAGMA synchronous").fetchone()[0],2)
            store.db.close()
    def test_actual_feedback_pair_and_cache_fingerprint_ignore_new_ack_field(self):
        t=self.sample();original=copy.deepcopy(t);req=self.req(t,True)
        with tempfile.TemporaryDirectory() as directory:
            store=self.store(Path(directory)/"test.sqlite")
            store.save(t,"ENTRY_PENDING","BEFORE_POST")
            persist_locator(store,t,"ENTRY_PENDING",req,self.response(req,"112233"))
            self.assertIn(KEY,t)
            self.assertEqual(self.pair(t,[]),self.pair(original,[]))
            self.assertEqual(self.fingerprint(t),self.fingerprint(original))
            # Complete synthetic result through the existing feedback code.
            store.finish(t)
            persisted=json.loads(store.db.execute("SELECT data FROM feedback WHERE id=?",(t["id"],)).fetchone()[0])
            self.assertEqual(self.pair(persisted,[]),self.pair(original,[]))
            self.assertEqual(self.fingerprint(persisted),self.fingerprint(original))
            store.db.close()
    def test_actual_accounting_review_fingerprint_and_identity_preserved(self):
        t=self.sample()
        t.update(feedback_status="EXCHANGE_REPORTED_PRICE_MISMATCH_REVIEW",
                 exchange_reported_realized_pnl="2",price_pnl_gap_usdt="1",net_arithmetic_gap_usdt="0",
                 accounting_review_required=True,accounting_proof={"synthetic":True})
        original=copy.deepcopy(t)
        with tempfile.TemporaryDirectory() as directory:
            store=self.store(Path(directory)/"test.sqlite")
            p=self.req(t,True);store.save(t,"ENTRY_PENDING","BEFORE_POST")
            persist_locator(store,t,"ENTRY_PENDING",p,self.response(p,"112233"))
            self.assertEqual(self.pair(t,[]),self.pair(original,[]))
            self.assertEqual(self.fingerprint(t),self.fingerprint(original))
            self.assertEqual(self.pair(t,[])["pair_status"],"ACCOUNTING_REVIEW")
            store.db.close()

if __name__=="__main__":
    parser=argparse.ArgumentParser();parser.add_argument("--reviewed-source",required=True)
    args=parser.parse_args();SOURCE=Path(args.reviewed_source)
    unittest.main(argv=[__file__],verbosity=2)
