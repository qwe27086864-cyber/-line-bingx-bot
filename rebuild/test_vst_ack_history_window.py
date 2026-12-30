"""Offline domain tests. No private API, order or production storage."""
import unittest
from rebuild.vst_ack_history_window import history_params, history_match, enforce_echo, LIMIT
from test_vst_ack_native_id import P, R, OID

SENT=1798590000
def row(**changes):
    return {**R,**changes}

class Domain(unittest.TestCase):
    def test_durable_submit_time_limits_history(self):
        self.assertEqual(history_params(P,SENT,SENT+30),
            dict(symbol=P["symbol"],limit=100,startTime=SENT*1000-120000,endTime=(SENT+30)*1000))
        self.assertEqual(history_params(P,SENT,SENT+7200)["endTime"],(SENT+600)*1000)
    def test_invalid_clock_rejected(self):
        for n in (None,False,0,[], "NaN","Infinity",SENT+100, "1e999"):
            with self.subTest(n=n),self.assertRaises(ValueError):
                history_params(P,n,SENT)
    def test_same_exact_identity_required(self):
        self.assertEqual(history_match([row()],P,OID),[row()])
        self.assertEqual(history_match([row(clientOrderId="other",orderId="999")],P,OID),[])
        for changed in (dict(clientOrderId="other"),dict(orderId="999"),
                        dict(clientOrderID="other"),dict(orderID="999")):
            with self.subTest(changed=changed),self.assertRaises(ValueError):
                history_match([row(**changed)],P,OID)
    def test_empty_or_full_page_unresolved(self):
        self.assertEqual(history_match([],P,OID),[])
        self.assertEqual(history_match([row()]+[row(clientOrderId=f"other-{i}",orderId=str(100+i)) for i in range(LIMIT-1)],P,OID),[])
    def test_duplicates_are_not_unique(self):
        self.assertEqual(len(history_match([row(),row()],P,OID)),2)
    def test_contradictory_legacy_alias_and_position_rejected(self):
        for changes in (dict(orderID="999"),dict(clientOrderID="other")):
            with self.assertRaises(ValueError):enforce_echo(row(**changes),P)
        with self.assertRaises(ValueError):enforce_echo(row(positionId="999"),dict(P,positionId="123"),OID)
    def test_multiple_aliases_must_agree(self):
        r=row(clientOrderID=P["clientOrderId"],orderID=OID)
        self.assertEqual(enforce_echo(r,P,OID),r)
