import threading
import unittest
from unittest.mock import patch
from psycopg import sql
import psycopg
from rebuild.journal import Journal, DSN, Rejected
from rebuild.learning_batch import Learner, INPUTS, OUTPUTS
from rebuild.test_journal import contract

class Batch(unittest.TestCase):
    def setUp(self):
        self.j=Journal(contract());self.addCleanup(self.j.close)
        self.l=Learner(self.j.schema,contract());self.addCleanup(self.l.close)
        # Explicit synthetic historical-like training rows in this isolated DB.
        self.l.c.execute("""INSERT INTO execution_learning_v1_outcomes(
          event_id,side,policy_id,symbol,event_type,pattern_key,signal_at,net_pct,capture_delay_ms,payload)
          SELECT 'rb-fixture-'||i,'LONG','H60','BTC-USDT','TEST_EVENT','TEST|UP|HIGH|LOW|TREND|MID|ASIA',
                 now()-i*interval '12 hours',CASE WHEN i%2=0 THEN 0.1 ELSE -0.2 END,100,'{"synthetic":true}'::jsonb
          FROM generate_series(1,80)i""")
    def count(self,table):
        return self.l.c.execute(sql.SQL("SELECT count(*) n FROM {}").format(sql.Identifier(table))).fetchone()["n"]
    def test_original_full_learning_chain_and_idempotent_retry(self):
        planned=self.l.prepare()
        receipt=self.l.run_batch("batch-1",planned["source_hash"])
        self.assertEqual(receipt["inputs"],planned["source"])
        self.assertEqual(receipt["result"]["source_n"],80)
        self.assertIn("v4",receipt["result"])
        self.assertIn("v5_regime_memory",receipt["result"])
        self.assertGreater(receipt["outputs"]["execution_discovery_v1_candidates"]["rows"],0)
        self.assertGreater(receipt["outputs"]["execution_regime_memory_v1"]["rows"],0)
        self.assertFalse(receipt["publish"])
        self.assertEqual(self.l.run_batch("batch-1",planned["source_hash"]),receipt)
        with self.assertRaises(Rejected):self.l.run_batch("batch-1","a"*64)
        self.assertEqual(self.count("execution_discovery_v1_runs"),1)
        self.assertEqual(self.count("learning_batch_receipts"),1)
        self.assertEqual(self.count("execution_learning_v1_outcomes"),80)
        print("REBUILD_ORIGINAL_LEARNING_BATCH_OK source_rows=80 runs=1 candidate_rows=%s memory_rows=%s replay_duplicates=0 publish=false virtual_fixture=true"%(receipt["outputs"]["execution_discovery_v1_candidates"]["rows"],receipt["outputs"]["execution_regime_memory_v1"]["rows"]),flush=True)
    def test_rollback_entire_original_algorithm_if_receipt_fails(self):
        planned=self.l.prepare()
        with patch.object(self.l,"_save",side_effect=RuntimeError("injected before receipt")):
            with self.assertRaises(RuntimeError):self.l.run_batch("batch-crash",planned["source_hash"])
        for t in (*OUTPUTS,"learning_batch_receipts"):
            self.assertEqual(self.count(t),0,t)
        self.assertEqual(self.l.prepare(),planned)
        self.l.run_batch("batch-crash",planned["source_hash"])
        self.assertEqual(self.count("learning_batch_receipts"),1)
    def test_concurrent_new_policy_evidence_does_not_change_batch(self):
        planned=self.l.prepare()
        ready=threading.Event();release=threading.Event();results=[];errors=[]
        save=self.l._save
        def paused(*args):
            ready.set()
            if not release.wait(10):raise RuntimeError("timeout")
            return save(*args)
        def worker():
            try:results.append(self.l.run_batch("batch-concurrent",planned["source_hash"]))
            except BaseException as e:errors.append(e)
        with patch.object(self.l,"_save",side_effect=paused):
            t=threading.Thread(target=worker);t.start()
            try:
                self.assertTrue(ready.wait(10),str(errors))
                with psycopg.connect(DSN,autocommit=True) as c:
                    c.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(self.j.schema)))
                    c.execute("SET statement_timeout='1200ms'")
                    c.execute("""INSERT INTO execution_learning_v1_outcomes(event_id,side,policy_id,symbol,event_type,pattern_key,signal_at,net_pct,capture_delay_ms)
                        VALUES('new-capture','SHORT','H60','ETH-USDT','TEST_EVENT','TEST|UP|HIGH|LOW|TREND|MID|ASIA',now(),.1,100)""")
                self.assertTrue(t.is_alive())
            finally:
                release.set();t.join(12)
            self.assertFalse(t.is_alive())
        self.assertFalse(errors,str(errors))
        self.assertEqual(results[0]["inputs"]["execution_learning_v1_outcomes"]["rows"],80)
        self.assertEqual(self.count("execution_learning_v1_outcomes"),81)
        with self.assertRaises(Rejected):self.l.run_batch("stale-new",planned["source_hash"])
        self.assertEqual(self.count("learning_batch_receipts"),1)
        print("REBUILD_LEARNING_SNAPSHOT_OK committed_source=80 concurrent_new_rows=1 original_input_unchanged=true",flush=True)
