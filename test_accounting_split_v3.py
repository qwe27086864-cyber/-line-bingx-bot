import copy,unittest
from decimal import Decimal as D
from datetime import datetime,timezone
from accounting_split_fill_v3 import prove_split,evidence_legs,allow_historical_overlay,VERSION,HOST

def fixture(side="LONG"):
    e=1798500000;z=e+14400
    t={"id":"fixture","symbol":"TEST-USDT","side":side,"qty":"10","entry":"1.006","position_id":"99",
       "entry_order":"123","exit_order":"456","opened_at":e,"closed_at":z,"reason":"TIMEOUT"}
    gross=D("1.04")*(1 if side=="LONG" else -1)
    h={"positionId":"99","symbol":t["symbol"],"positionSide":side,"currency":"VST","closeAllPositions":True,
       "closePositionAmt":"10","avgPrice":"1.006","avgClosePrice":"1.110","realizedProfit":str(gross),
       "positionCommission":"-0.020","totalFunding":"0.001","netProfit":str(gross-D(".019")),
       "openTime":e*1000,"updateTime":z*1000}
    def row(q,p,amount,fee,time,id,bs):
        return {"filledTime":datetime.fromtimestamp(time,timezone.utc).isoformat(),"symbol":t["symbol"],
                "orderId":id,"side":bs,"positionSide":side,"volume":q,"price":p,"amount":amount,
                "commission":fee,"currency":"USDT"}
    a,b=("BUY","SELL") if side=="LONG" else ("SELL","BUY")
    legs=[[row("4","1.00","4.00","-.004",e,"123",a),row("6","1.01","6.06","-.006",e+.5,"123",a)],
          [row("5","1.10","5.50","-.005",z,"456",b),row("5","1.12","5.60","-.005",z+.5,"456",b)]]
    return t,h,legs

class SplitProof(unittest.TestCase):
    def proof(self,t,h,legs):return prove_split(t,h,legs,HOST,"VST")
    def test_exact_long_and_short_split_verified(self):
        for s in ("LONG","SHORT"):
            t,h,legs=fixture(s);before=copy.deepcopy((t,h,legs));out=self.proof(t,h,legs)
            self.assertEqual(out["accounting_proof"]["version"],VERSION)
            self.assertEqual(D(out["gross_price_pnl_vst"]),D(h["realizedProfit"]))
            self.assertEqual(D(out["net_pnl"]),D(h["netProfit"]))
            self.assertEqual((t,h,legs),before)
            self.assertEqual(evidence_legs(out),(legs[0],legs[1]))
            self.assertFalse(allow_historical_overlay(out))
    def test_one_split_leg_one_complete_single(self):
        t,h,legs=fixture();row=copy.deepcopy(legs[1][0]);row.update(volume="10",price="1.110",amount="11.10",commission="-.010")
        self.assertEqual(self.proof(t,h,[legs[0],[row]])["accounting_proof"]["exit_fills"],[row])
    def test_missing_extra_and_ambiguous_duplicate_rejected(self):
        t,h,legs=fixture()
        for bad in ([legs[0][:-1],legs[1]], [legs[0]+[legs[0][0]],legs[1]], [legs[0],[legs[1][0],legs[1][0]]]):
            with self.assertRaises(ValueError):self.proof(t,h,bad)
    def test_distinct_fill_ids_checked_if_available(self):
        t,h,legs=fixture();legs[0][0]["tradeId"]="888";legs[0][1]["tradeId"]="888"
        with self.assertRaises(ValueError):self.proof(t,h,legs)
        legs[0][1]["tradeId"]="889";self.proof(t,h,legs)
    def test_wrong_order_symbol_side_position_and_currency(self):
        for k,v in (("orderId","999"),("symbol","OTHER-USDT"),("side","SELL"),("positionSide","LONG"),("currency","OTHER")):
            t,h,legs=fixture()
            if k=="positionSide":v="SHORT"
            legs[0][0][k]=v
            with self.assertRaises(ValueError):self.proof(t,h,legs)
    def test_strict_net_fee_gross_unchanged(self):
        for k in ("netProfit","realizedProfit","positionCommission"):
            t,h,legs=fixture();h[k]=str(D(h[k])+D(".0002"))
            with self.assertRaises(ValueError):self.proof(t,h,legs)
    def test_price_precision_only_not_arithmetic_relaxation(self):
        t,h,legs=fixture();legs[0][0]["amount"]="4.05"
        with self.assertRaises(ValueError):self.proof(t,h,legs)
        t,h,legs=fixture();h["avgClosePrice"]="1.090"
        with self.assertRaises(ValueError):self.proof(t,h,legs)
    def test_noncomparable_and_unproven_demo_rejected(self):
        t,h,legs=fixture()
        for bad in (dict(t,reason="NATIVE_OR_EXTERNAL"),dict(t,entry_partial=True),dict(t,exit_order=t["entry_order"])):
            with self.assertRaises(ValueError):self.proof(bad,h,legs)
        for host,asset in (("open-api.bingx.com","VST"),(HOST,"USDT")):
            with self.assertRaises(ValueError):prove_split(t,h,legs,host,asset)
    def test_timestamp_and_position_identity(self):
        t,h,legs=fixture();legs[0][0]["filledTime"]="2026-01-01T00:00:00Z"
        with self.assertRaises(ValueError):self.proof(t,h,legs)
        t,h,legs=fixture();h["positionId"]="12"
        with self.assertRaises(ValueError):self.proof(t,h,legs)
    def test_v2_evidence_shape_and_historical_rule_unchanged(self):
        old={"accounting_proof":{"version":"VST_EXACT_QUOTE_AMOUNT_V2","fills":[{"old":1},{"old":2}]}}
        self.assertEqual(evidence_legs(old),([{"old":1}],[{"old":2}]))
        self.assertTrue(allow_historical_overlay(old))
    def test_unreviewed_source_is_rejected(self):
        import tempfile
        from pathlib import Path
        from prepare_accounting_split_v3 import prepare
        with tempfile.TemporaryDirectory() as root:
            root=Path(root);(root/"accounting_reconcile_v2.py").write_text("not reviewed")
            with self.assertRaisesRegex(ValueError,"unreviewed source"):prepare(root,root/"new")
            self.assertFalse((root/"new").exists())
if __name__=="__main__":unittest.main(verbosity=2)
