import copy
import json
from pathlib import Path
import tempfile
import unittest
from rebuild.journal import Rejected, MARKETS, encode
from rebuild.market_adapter import MarketAdapter
from rebuild.market_intake import SQLiteJournal, restrict_public, source_digest, RollingBudget
from rebuild.test_journal import contract, frame, event, BASE
from rebuild.test_market_adapter import fixture_fetch

class Intake(unittest.TestCase):
    def setUp(self):
        t=tempfile.TemporaryDirectory();self.addCleanup(t.cleanup)
        self.p=Path(t.name)/"new.sqlite"
    def journal(self,create=False):
        return SQLiteJournal(self.p,contract(),create=create)
    def test_commit_retry_projection_and_reopen(self):
        e=event();f=frame(1,[e],[e])
        with self.journal(True) as j:
            h=j.commit_frame(f)
            self.assertEqual(j.commit_frame(f),h)
            with self.assertRaises(Rejected):j.commit_frame(dict(f,runtime={"other":True}))
            j.commit_frame(frame(2,done=[e]))
        with self.journal() as j:
            r=j.recover()
            self.assertEqual((r["events"],r["outcomes"],r["paired_intents"]),(1,1,2))
            self.assertEqual(r["frame"]["seq"],2)
            self.assertFalse(r["production_ready"])
    def test_gap_seals_epoch(self):
        with self.journal(True) as j:
            j.commit_frame(frame(1));j.record_gap(2,"invalid public price")
            with self.assertRaises(Rejected):j.commit_frame(frame(2))
            self.assertEqual(j.recover()["gap"],(2,"invalid public price"))
    def test_projection_tamper_detected(self):
        e=event()
        with self.journal(True) as j:
            j.commit_frame(frame(1,[e],[e]));j.c.execute("DELETE FROM intents")
            with self.assertRaises(Rejected):j.recover()
    def test_no_overwrite_or_second_writer(self):
        with self.journal(True):
            with self.assertRaises(FileExistsError):self.journal(True)
            with self.assertRaises(BlockingIOError):self.journal()
    def test_exact_pinned_scanner_restart_stdlib(self):
        with self.journal(True) as j:
            a=MarketAdapter(j,stdlib_only=True)
            for seq in range(1,5):
                s=BASE+(seq-1)*15000
                a.step_fixture(seq,s,s+100,s+200,fixture_fetch(s+100))
            snapshot=encode(a.snapshot())
        with self.journal() as j:
            a=MarketAdapter(j,stdlib_only=True)
            self.assertEqual(encode(a.snapshot()),snapshot)
            for seq in range(5,9):
                s=BASE+(seq-1)*15000
                a.step_fixture(seq,s,s+100,s+200,fixture_fetch(s+100))
            r=j.recover()
            self.assertEqual(r["frame"]["seq"],8);self.assertGreater(r["events"],0)
            self.assertGreater(r["paired_intents"],0)
            print("MARKET_INTAKE_SQLITE_FIXTURE_OK",json.dumps({"frames":8,"events":r["events"],"pairs":r["paired_intents"],"fixture_only":True}))
    def test_public_universe_strict(self):
        rows=[{"symbol":s,"lastPrice":"1"} for s in MARKETS]
        x={"code":0,"data":rows+[{"symbol":"OTHER-USDT"}]}
        self.assertEqual(restrict_public("/ticker",x)["data"],rows)
        with self.assertRaises(Rejected):restrict_public("/ticker",{"data":rows[:-1]})
        with self.assertRaises(Rejected):restrict_public("/ticker",{"data":rows[:-1]+[rows[0]]})
    def test_rolling_budget_not_reset_at_block_boundary(self):
        b=RollingBudget(span=3,limit=10)
        b.commit(6);b.commit(3)
        self.assertEqual(b.remaining(),1)
        with self.assertRaises(Rejected):b.commit(2)
        b.commit(1)
        self.assertEqual(b.remaining(),6)
        b.commit(6)
        self.assertEqual(b.remaining(),3)
    def test_source_digest_matches_existing_contract(self):
        self.assertEqual(source_digest(),contract().source_digest)

if __name__=="__main__":unittest.main()
