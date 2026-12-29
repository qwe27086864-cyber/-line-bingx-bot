"""Integration test against exact reviewed source copies, using fake exchange.

The reviewed copies are deliberately external to the repository. Run only with
explicit --reviewed-source; this test does not fetch or execute a deployed app.
AST-extract relevant classes/functions from verified patched source. No module
top-level loop, no real API object, no HTTP, no production ledger.
"""
import argparse
import ast
from decimal import Decimal as D
import json
from pathlib import Path
import tempfile
import time
from types import SimpleNamespace
import unittest
from prepare_vst_ack_native import prepare
import vst_ack_native_id as ack_native
from test_vst_ack_native_id import SQLiteStore, P, OID, R

SOURCE = None

def extract(path, names, ns, klass=None):
    tree = ast.parse(path.read_text())
    body = []
    if klass:
        cls = next(x for x in tree.body if isinstance(x,ast.ClassDef) and x.name==klass)
        body=[ast.ClassDef(name=klass,bases=[],keywords=[],decorator_list=[],
                 body=[x for x in cls.body if isinstance(x,ast.FunctionDef) and x.name in names],type_params=[])]
    else:
        body=[x for x in tree.body if isinstance(x,(ast.ClassDef,ast.FunctionDef)) and x.name in names]
    exec(compile(ast.fix_missing_locations(ast.Module(body=body,type_ignores=[])),str(path),"exec"),ns)
    return ns

class FakeExchange:
    def __init__(self, transport):
        self.transport=transport
        self.posts=[];self.gets=[];self.history_next={};self.order_lookup_quarantine={}
        self.ps=[];self.post_error=None;self.direct_error=None;self.hist_error=None
        self.direct_override=None;self.history_override=None;self.post_override=None
        self.order=None;self.armed=False;self.expected=None;self.core_horizon=False
    def post(self,p):
        assert self.armed and self.expected==p
        self.posts.append(dict(p))
        self.order={**R,"clientOrderId":p["clientOrderId"],"symbol":p["symbol"],
                    "side":p["side"],"positionSide":p["positionSide"],"origQty":p["quantity"],
                    "executedQty":p["quantity"],"orderId":str(int(OID)+len(self.posts)-1)}
        # Simulate exchange accepting the order even when response is lost.
        if self.post_error:raise self.post_error
        if self.post_override is not None:return self.post_override
        return {"order":self.order}
    def get(self,path,p=None):
        self.gets.append((path,dict(p or {})))
        if path=="POS":return self.ps
        if path=="ORDER":
            if self.direct_error:raise self.direct_error
            if "clientOrderId" in p:raise self.transport.APIError("109421","synthetic client lookup unavailability")
            if self.direct_override is not None:return self.direct_override
            assert p["orderId"]==self.order["orderId"]
            return {"order":self.order}
        if path=="ALLORDERS":
            if self.hist_error:raise self.hist_error
            return {"orders":self.history_override if self.history_override is not None else []}
        raise AssertionError("unexpected GET")

def make_request(t,opening):
    return {**P,"clientOrderId":t["id"] if opening else "v5"+"b"*32,
            "side":("SELL" if opening else "BUY"),"quantity":t["qty"]}

class SourceIntegration(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.directory=tempfile.TemporaryDirectory()
        out=Path(cls.directory.name)/"candidate"
        prepare(SOURCE,out)
        import re
        tns={"D":D,"re":re,"time":time,"ORDER":"ORDER","ALLORDERS":"ALLORDERS","POS":"POS",
             "SYMBOL":P["symbol"],"verify_native":ack_native.verify_native}
        extract(out/"transport.py",{"Halt","APIError","ReadCooldown","need","dec","positive","fmt","array",
                                    "positions","_verified_order","query"},tns)
        cls.transport=SimpleNamespace(**{k:v for k,v in tns.items() if k!="__builtins__"})
        cls.mirrorpath=out/"multi_core.py"
    @classmethod
    def tearDownClass(cls):cls.directory.cleanup()
    def setUp(self):
        self.dir=tempfile.TemporaryDirectory();self.dbfile=Path(self.dir.name)/"ledger.db"
        self.s=SQLiteStore(self.dbfile);self.fake=FakeExchange(self.transport);self.logs=[];self.pauses=[]
        v=SimpleNamespace(sym=lambda s:None,request=make_request,entries_paused=lambda:False,sync_healthy=lambda:True)
        ns={"a":self.transport,"v":v,"time":time,"D":D,"SEPARATE":"SEPARATE_ISOLATED",
            "TERMINAL":{"FILLED","CANCELLED","CANCELED","FAILED","REJECTED","EXPIRED"},
            "ack_native":ack_native,"log":lambda event,**kw:self.logs.append((event,kw))}
        extract(self.mirrorpath,{"req","same","positions"},ns)
        extract(self.mirrorpath,{"__init__","submit","advance_pending","entry_blocker"},ns,klass="Mirror")
        self.Mirror=ns["Mirror"];self.m=self.make_mirror()
        self.t={"id":P["clientOrderId"],"symbol":P["symbol"],"side":"SHORT","qty":"10.0","expected":"1",
                "policy_id":"test","before_ids":[],"margin_mode":"SEPARATE_ISOLATED","prior_learning":"do not alter"}
    def make_mirror(self):
        m=self.Mirror(self.fake,self.s);m.prove=lambda:None;m.pause=lambda reason:self.pauses.append(reason)
        return m
    def tearDown(self):self.s.close();self.dir.cleanup()
    def pos(self,pid="55",q="10"):
        return {"positionId":pid,"symbol":P["symbol"],"positionSide":"SHORT","currency":"VST","positionAmt":q}
    def restart(self):
        self.s.close();self.s=SQLiteStore(self.dbfile);self.m=self.make_mirror()
        return self.s.load(self.t["id"])
    def open_trade(self):
        self.m.submit(self.t,True);self.fake.ps=[self.pos()]
        st,t=self.restart();self.assertEqual(st,"ENTRY_PENDING")
        self.m.advance_pending(st,t);st,t=self.s.load(self.t["id"])
        self.assertEqual(st,"OPEN");self.assertEqual(t["entry_order"],OID)
        self.assertEqual(len(self.fake.posts),1)
        return t
    def test_entry_native_lookup_recovers_without_client_lookup_or_repost(self):
        t=self.open_trade()
        self.assertEqual(t["position_id"],"55")
        self.assertEqual(self.fake.gets,[("ORDER",{"symbol":P["symbol"],"orderId":OID}),("POS",{})])
        self.assertIsNone(self.m.entry_blocker())
        self.assertEqual(t["prior_learning"],"do not alter")
    def test_exit_native_lookup_requires_flat_exact_position(self):
        t=self.open_trade();self.m.submit(t,False);st,t=self.restart()
        self.assertEqual(st,"EXIT_PENDING");self.m.advance_pending(st,t)
        self.assertEqual(self.s.load(t["id"])[0],"EXIT_PENDING") # still open
        self.fake.ps=[];self.m.advance_pending(*self.s.load(t["id"]))
        self.assertEqual(self.s.load(t["id"])[0],"CLOSED_PENDING_HISTORY")
        self.assertEqual(self.s.load(t["id"])[1]["exit_order"],str(int(OID)+1))
        self.assertEqual(len(self.fake.posts),2)
    def test_wrong_native_order_cannot_confirm_even_with_matching_position(self):
        self.m.submit(self.t,True);self.fake.ps=[self.pos()]
        self.fake.direct_override={"order":{**self.fake.order,"orderId":"99"}}
        self.m.advance_pending(*self.s.load(self.t["id"]))
        self.assertEqual(self.s.load(self.t["id"])[0],"ENTRY_PENDING")
        self.assertEqual(self.m.entry_blocker(),"ENTRY_ACK_PENDING")
        self.assertEqual(len(self.fake.posts),1)
    def test_wrong_qty_and_duplicate_position_remain_pending(self):
        self.m.submit(self.t,True);self.fake.ps=[self.pos("55"),self.pos("56")]
        self.m.advance_pending(*self.s.load(self.t["id"]))
        self.assertEqual(self.s.load(self.t["id"])[0],"ENTRY_PENDING")
        self.fake.ps=[self.pos(q="9")]
        self.m.advance_pending(*self.s.load(self.t["id"]))
        self.assertEqual(self.s.load(self.t["id"])[0],"ENTRY_PENDING")
        self.assertEqual(len(self.fake.posts),1)
    def test_lost_post_response_preserves_original_exact_history_fallback(self):
        self.fake.post_error=TimeoutError("synthetic lost response")
        self.m.submit(self.t,True);self.fake.ps=[self.pos()]
        self.fake.history_override=[self.fake.order]
        self.m.advance_pending(*self.s.load(self.t["id"]))
        self.assertEqual(self.s.load(self.t["id"])[0],"OPEN")
        self.assertEqual(self.fake.gets[0],("ORDER",{"symbol":P["symbol"],"clientOrderId":P["clientOrderId"]}))
        self.assertEqual(self.fake.gets[1][0],"ALLORDERS")
        self.assertEqual(len(self.fake.posts),1)
    def test_native_lookup_failure_history_throttle_and_no_resend(self):
        self.m.submit(self.t,True);self.fake.ps=[self.pos()]
        self.fake.direct_error=self.transport.APIError("109421","synthetic")
        self.fake.hist_error=self.transport.ReadCooldown("READ_COOLDOWN")
        for _ in range(3):self.m.advance_pending(*self.s.load(self.t["id"]))
        self.assertEqual(len(self.fake.posts),1)
        self.assertEqual([x[0] for x in self.fake.gets],["ORDER","ALLORDERS"])
        self.assertEqual(self.s.load(self.t["id"])[0],"ENTRY_PENDING")
        self.assertEqual(self.m.entry_blocker(),"ENTRY_ACK_PENDING")
    def test_ambiguous_history_not_no_fill(self):
        self.fake.post_error=TimeoutError("lost")
        self.m.submit(self.t,True);self.fake.history_override=[self.fake.order,self.fake.order]
        self.m.advance_pending(*self.s.load(self.t["id"]))
        self.assertEqual(self.s.load(self.t["id"])[0],"ENTRY_PENDING")
        self.assertEqual(len(self.fake.posts),1)
    def test_native_history_rejects_alternate_native_id(self):
        self.m.submit(self.t,True);self.fake.ps=[self.pos()]
        self.fake.direct_error=self.transport.APIError("109421","synthetic")
        self.fake.history_override=[{**self.fake.order,"orderId":"999"}]
        self.m.advance_pending(*self.s.load(self.t["id"]))
        self.assertEqual(self.s.load(self.t["id"])[0],"ENTRY_PENDING")
        self.assertEqual(len(self.fake.posts),1)
    def test_exit_ack_old_gate_remains(self):
        t=self.open_trade();self.m.submit(t,False)
        st,t=self.s.load(t["id"]);t["submitted_at"]=time.time()-61;self.s.save(t,st,"fixture_clock")
        self.assertEqual(self.m.entry_blocker(),"EXIT_ACK_PENDING")
        self.assertEqual(len(self.fake.posts),2)
    def test_legacy_no_native_record_keeps_old_path(self):
        self.m.submit(self.t,True)
        st,t=self.s.load(self.t["id"]);t.pop(ack_native.KEY);self.s.save(t,st,"fixture_legacy")
        self.fake.ps=[self.pos()];self.fake.history_override=[self.fake.order]
        self.m.advance_pending(*self.s.load(self.t["id"]))
        self.assertEqual(self.s.load(t["id"])[0],"OPEN")
        self.assertEqual(len(self.fake.posts),1)

if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("--reviewed-source",required=True)
    args=parser.parse_args();SOURCE=Path(args.reviewed_source)
    unittest.main(argv=[__file__],verbosity=2)
