"""Local-only integration against exact authorized reviewed source copies.

No live imports; AST extracted methods, FakeExchange and temp SQLite only.
The reviewed copies are not stored in the repository.
"""
import argparse
import re
import tempfile
import time
import unittest
from decimal import Decimal as D
from pathlib import Path
from types import SimpleNamespace
from test_vst_ack_source_integration import SourceIntegration, extract, P
import vst_ack_native_id as ack_native
from rebuild.prepare_vst_ack_history import prepare
from rebuild.vst_ack_history_window import history_params, history_match, enforce_echo

SOURCE=None

class ExactCopy(SourceIntegration):
    @classmethod
    def setUpClass(cls):
        cls.directory=tempfile.TemporaryDirectory()
        out=Path(cls.directory.name)/"candidate"
        prepare(SOURCE,out)
        ns={"D":D,"re":re,"time":time,"ORDER":"ORDER","ALLORDERS":"ALLORDERS","POS":"POS",
            "SYMBOL":P["symbol"],"verify_native":ack_native.verify_native,
            "history_params":history_params,"history_match":history_match,"enforce_echo":enforce_echo}
        extract(out/"transport.py",{"Halt","APIError","ReadCooldown","need","dec","positive","fmt",
                                     "array","positions","_verified_order","query"},ns)
        cls.transport=SimpleNamespace(**{k:v for k,v in ns.items() if k!="__builtins__"})
        cls.mirrorpath=out/"multi_core.py"
    def install_history_timeline(self,sent,buried=True):
        exact={**self.fake.order,"time":int(sent*1000)}
        rows=[exact]+[{**exact,"time":int((sent+1200 if buried else sent+1)*1000),
                       "clientOrderId":"other-"+str(i),"orderId":str(700000+i)}
                       for i in range(150)]
        old_get=self.fake.get
        def get(path,p=None):
            if path!="ALLORDERS":
                return old_get(path,p)
            self.fake.gets.append((path,dict(p)))
            # Model the documented time-range filter and existing result cap.
            matched=[r for r in rows if p.get("startTime",0)<=r["time"]<=p.get("endTime",2**63-1)]
            return {"orders":matched[-p["limit"]:]}
        self.fake.get=get
        self.assertNotIn(exact,rows[-100:])
    def older_pending(self,st,t):
        sent=time.time()-3600
        t["submitted_at"]=sent
        self.s.save(t,st,"fixture_original_sent_time")
        return sent
    def test_existing_ack_older_than_latest_page_recovers_after_restart(self):
        self.fake.post_error=TimeoutError("fixture lost response")
        self.m.submit(self.t,True);self.fake.ps=[self.pos()]
        st,t=self.restart();sent=self.older_pending(st,t)
        st,t=self.restart()
        self.install_history_timeline(sent)
        self.m.advance_pending(st,t)
        self.assertEqual(self.s.load(t["id"])[0],"OPEN")
        self.assertEqual(len(self.fake.posts),1)
        self.assertEqual([x[0] for x in self.fake.gets],["ORDER","ALLORDERS","POS"])
        self.assertIsNone(self.m.entry_blocker())
    def test_same_time_saturated_history_remains_pending(self):
        self.fake.post_error=TimeoutError("fixture lost response")
        self.m.submit(self.t,True);self.fake.ps=[self.pos()]
        st,t=self.restart();sent=self.older_pending(st,t)
        self.install_history_timeline(sent,buried=False)
        self.m.advance_pending(*self.s.load(t["id"]))
        self.assertEqual(self.s.load(t["id"])[0],"ENTRY_PENDING")
        self.assertEqual(len(self.fake.posts),1)
    def test_exit_exact_native_order_from_own_submit_window(self):
        t=self.open_trade();self.m.submit(t,False)
        st,t=self.restart();sent=self.older_pending(st,t)
        self.fake.direct_error=self.transport.APIError("109421","fixture")
        self.fake.ps=[];self.install_history_timeline(sent)
        self.m.advance_pending(*self.s.load(t["id"]))
        self.assertEqual(self.s.load(t["id"])[0],"CLOSED_PENDING_HISTORY")
        self.assertEqual(len(self.fake.posts),2)
    def test_legacy_direct_alias_conflict_never_confirms(self):
        self.m.submit(self.t,True);self.fake.ps=[self.pos()]
        self.fake.direct_override={"order":{**self.fake.order,"orderID":"99"}}
        self.m.advance_pending(*self.s.load(self.t["id"]))
        self.assertEqual(self.s.load(self.t["id"])[0],"ENTRY_PENDING")
        self.assertEqual(len(self.fake.posts),1)

if __name__=="__main__":
    ap=argparse.ArgumentParser();ap.add_argument("--reviewed-source",required=True)
    SOURCE=Path(ap.parse_args().reviewed_source)
    unittest.main(argv=[__file__,"ExactCopy"],verbosity=2)
