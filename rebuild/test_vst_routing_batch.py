import unittest
from rebuild.journal import Journal, Rejected
from rebuild.test_journal import BASE, contract, event, frame
from rebuild.vst_routing_batch import RoutedJournal, validate

CORE={"core-a":"a"*64,"core-b":"b"*64}
ROUTER="c"*64

def data(seq=1):
    e=event(seq,eid=f"event-{seq}")
    f=frame(seq,[e],[e])
    ds=[dict(event_id=e["id"],side=side,core_id=c,core_revision=rev,
             eligible=(side=="LONG" and c=="core-a"),decision_evidence="d"*64)
        for side in ("LONG","SHORT") for c,rev in CORE.items()]
    rs=[{k:v for k,v in d.items() if k not in ("eligible","decision_evidence")} |
        {"signal_id":f"signal-{seq}","client_id":f"client-{seq}","eligible_ms":f["capture_ms"]+10}
        for d in ds if d["eligible"]]
    return f,ds,rs

class Domain(unittest.TestCase):
    def test_complete_and_control(self):
        f,d,r=data()
        p=validate(contract(),None,f,CORE,d,r)
        self.assertEqual(len(p),1)
        self.assertFalse(p[0]["orders"])
        self.assertEqual(validate(contract(),None,frame(1),CORE,[],[]),[])
    def test_missing_negative_decision_rejected(self):
        f,d,r=data()
        with self.assertRaisesRegex(Rejected,"missing Paper/core"):
            validate(contract(),None,f,CORE,d[:-1],r)
    def test_missing_eligible_reservation_rejected(self):
        f,d,r=data()
        with self.assertRaisesRegex(Rejected,"missing eligible"):
            validate(contract(),None,f,CORE,d,[])
    def test_duplicate_and_wrong_revision(self):
        f,d,r=data()
        for dd,rr in [(d+[d[0]],r),(d,r+r),(d,[dict(r[0],core_revision="e"*64)])]:
            with self.assertRaises(Rejected):validate(contract(),None,f,CORE,dd,rr)
    def test_expired_and_early_never_replayed(self):
        f,d,r=data()
        for ts in (BASE+45001,BASE+15000,BASE+50):
            with self.assertRaisesRegex(Rejected,"expired or out-of-frame"):
                validate(contract(),None,f,CORE,d,[dict(r[0],eligible_ms=ts)])
    def test_disallowed_side_and_unknown_core(self):
        f,d,r=data()
        for rr in (dict(r[0],side="SHORT"),dict(r[0],core_id="foreign")):
            with self.assertRaises(Rejected):validate(contract(),None,f,CORE,d,[rr])

class PostgreSQL(unittest.TestCase):
    def setUp(self):
        self.j=RoutedJournal(contract(),CORE,ROUTER)
        self.addCleanup(self.j.close)
    def test_atomic_restart_exact_retry_and_no_unsealed_path(self):
        f,d,r=data()
        h=self.j.commit_routed_frame(f,d,r)
        self.assertEqual(self.j.commit_routed_frame(f,d,r),h)
        self.j.commit_routed_frame(frame(2,active=f["active"]),[],[])
        self.assertEqual(self.j.commit_routed_frame(f,d,r),h)
        j=RoutedJournal(contract(),CORE,ROUTER,self.j.schema)
        self.addCleanup(j.close)
        out=j.recover()
        self.assertEqual((out["paired_intents"],out["shadow_reservations"]),(2,1))
        self.assertFalse(out["actual_execution_verified"])
        with self.assertRaises(ValueError):j.commit_frame(frame(3,active=f["active"]))
        with self.assertRaises(ValueError):j.record_vst_intent()
        with self.assertRaises(Rejected):j.commit_routed_frame(f,d,[dict(r[0],client_id="changed")])
    def test_failure_after_frame_write_rolls_back_all(self):
        f,d,r=data()
        # Inject failure after frame + Paper rows were written; no orders.
        original=self.j._write_once
        def fail(kind, *args):
            if kind=="routing_receipt":
                raise RuntimeError("fixture crash before receipt")
            return original(kind,*args)
        self.j._write_once=fail
        with self.assertRaisesRegex(RuntimeError,"fixture crash"):
            self.j.commit_routed_frame(f,d,r)
        self.j._write_once=original
        self.assertEqual(self.j.recover()["shadow_reservations"],0)
        self.assertEqual(self.j.recover()["paired_intents"],0)
        self.assertIsNone(self.j.recover()["frame"])
        self.j.commit_routed_frame(f,d,r)
        self.assertEqual(self.j.recover()["shadow_reservations"],1)
    def test_projection_deletion_detected(self):
        self.j.commit_routed_frame(*data())
        self.j.c.execute("DELETE FROM shadow_vst_intents")
        with self.assertRaisesRegex(Rejected,"reservation projection"):
            self.j.recover()
    def test_reject_existing_unsealed_journal_and_inventory_change(self):
        legacy=Journal(contract())
        self.addCleanup(legacy.close)
        legacy.commit_frame(frame(1))
        with self.assertRaisesRegex(Rejected,"unsealed"):
            RoutedJournal(contract(),CORE,ROUTER,legacy.schema)
        with self.assertRaises(Rejected):
            RoutedJournal(contract(),{"different":"a"*64},ROUTER,self.j.schema)
    def test_missing_receipt_detected(self):
        self.j.commit_routed_frame(*data())
        self.j.c.execute("DELETE FROM evidence WHERE kind='routing_receipt'")
        with self.assertRaisesRegex(Rejected,"missing routing receipt"):
            self.j.recover()
        with self.assertRaisesRegex(Rejected,"unsealed frame"):
            self.j.commit_routed_frame(*data())
        print("REBUILD_ROUTING_ATOMIC_GUARD_OK fixture_only=true orders=false production_writes=false",flush=True)
