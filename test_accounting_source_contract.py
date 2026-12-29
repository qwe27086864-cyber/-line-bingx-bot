"""Reviewed source + fake histories only; never access current VST files/API."""
import argparse,ast,copy,hashlib,importlib.util,json,sys,tempfile,unittest
from pathlib import Path
from decimal import Decimal as D
from types import SimpleNamespace
from prepare_accounting_split_v3 import prepare
from test_accounting_split_v3 import fixture
from accounting_split_fill_v3 import VERSION
SOURCE=None

class SourceContract(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if hashlib.sha256((SOURCE/"vst5.py").read_bytes()).hexdigest()!="b9252612150d0433854b1bfe58a488a49d717a4a3e405a9dfdd329d70f1ed0bf":
            raise ValueError("unreviewed main source")
        cls.dir=tempfile.TemporaryDirectory()
        cls.dst=Path(cls.dir.name)/"new";prepare(SOURCE,cls.dst)
        spec=importlib.util.spec_from_file_location("reviewed_accounting_candidate",cls.dst/"accounting_reconcile_v2.py")
        cls.ar=importlib.util.module_from_spec(spec);spec.loader.exec_module(cls.ar)
    @classmethod
    def tearDownClass(cls):cls.dir.cleanup()
    def evidence(self,root,t,h,legs):
        path=Path(root)/"accounting-audit-v1.json"
        path.write_text(json.dumps({"complete":True,"orders_enabled":False,"source_writes":False,
            "items":[{"id":t["id"],"local":t,"history":h,"entry_order_fills":legs[0],"exit_order_fills":legs[1]}]}))
        return path
    def test_prior_actual_single_fill_evidence_remains_verified(self):
        self.ar.test(SOURCE/"accounting-audit-v1.json")  # old test's seven verified, one rejected
    def test_split_exact_evidence_and_history_gate(self):
        t,h,legs=fixture();t["entry"]=h["avgPrice"]="1.01"
        # Naive displayed-price gross differs from actual notional gross by .04.
        self.assertGreater(abs(D(h["realizedProfit"])-(D(h["avgClosePrice"])-D(t["entry"]))*D(t["qty"])),D(".001"))
        with tempfile.TemporaryDirectory() as root:
            self.evidence(root,t,h,legs)
            tree=ast.parse((SOURCE/"vst5.py").read_text())
            f=next(x for x in tree.body if isinstance(x,ast.FunctionDef) and x.name=="history")
            def need(v,s):
                if not v:raise ValueError(s)
            api=SimpleNamespace(HISTORY2="history",array=lambda x:x,need=need,dec=lambda x:D(str(x)),positive=lambda x:D(str(x)),fmt=str)
            ns={"api":api,"D":D,"HOME":Path(root),"accounting":self.ar}
            exec(compile(ast.Module(body=[f],type_ignores=[]),"<reviewed history>","exec"),ns)
            fake=SimpleNamespace(get=lambda path,p:[h])
            t["id"]="fixture"
            # The proof is used via the actual original history() logic; no new API calls.
            z=ns["history"](fake,t,t["closed_at"]+1)
            self.assertEqual(z["accounting_proof"]["version"],VERSION)
            self.assertEqual(z["net_pnl"],h["netProfit"])
            self.assertEqual(z["feedback_status"],"EXCHANGE_REPORTED_PROVISIONAL")
            # Changed net history and missing original evidence remain blocked.
            with self.assertRaisesRegex(ValueError,"HISTORY_ACCOUNTING_MISMATCH"):
                ns["history"](SimpleNamespace(get=lambda *x:[{**h,"netProfit":"999"}]),t,t["closed_at"]+1)
    def test_historical_review_overlay_unchanged(self):
        t,h,legs=fixture();t.update(feedback_status="EXCHANGE_REPORTED_PRICE_MISMATCH_REVIEW",
           net_pnl=h["netProfit"],fee=h["positionCommission"],funding=h["totalFunding"],
           exchange_reported_realized_pnl=h["realizedProfit"])
        with tempfile.TemporaryDirectory() as root:
            p=self.evidence(root,t,h,legs);before=copy.deepcopy(t)
            self.assertEqual(self.ar.audited(t,h,p)["accounting_proof"]["version"],VERSION)
            self.assertEqual(self.ar.recover_review(t,p),before)
            self.assertEqual(t,before)
    def test_worker_evidence_serializes_all_fills_no_truncation(self):
        t,h,legs=fixture();proof=self.ar.prove(t,h,legs,self.ar.HOST,"VST")
        tree=ast.parse((self.dst/"accounting_worker_v2.py").read_text())
        fn=next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=="main")
        statements=[]
        for n in ast.walk(fn):
            if isinstance(n,ast.Assign) and any(isinstance(a,ast.Tuple) and [x.id for x in a.elts]==["entry_fills","exit_fills"] for a in n.targets):
                statements.append(n)
            if isinstance(n,ast.Assign) and any(isinstance(a,ast.Name) and a.id=="evidence" for a in n.targets):
                statements.append(n)
        statements.sort(key=lambda x:x.lineno)
        import accounting_split_fill_v3 as split_v3
        ns={"proof":proof,"split_v3":split_v3,"t":t,"h":h,"now":t["closed_at"],"i":t["id"]}
        exec(compile(ast.Module(body=statements,type_ignores=[]),"<evidence serializer>","exec"),ns)
        result=ns["evidence"]
        self.assertEqual(result["items"][0]["entry_order_fills"],legs[0])
        self.assertEqual(result["items"][0]["exit_order_fills"],legs[1])
        self.assertFalse(result["source_writes"]);self.assertFalse(result["orders_enabled"])
if __name__=="__main__":
    p=argparse.ArgumentParser();p.add_argument("--reviewed-source",required=True);a=p.parse_args();SOURCE=Path(a.reviewed_source)
    unittest.main(argv=[__file__],verbosity=2)
