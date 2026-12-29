"""Read-only source contract of the exact old Render Market deployment.

Demonstrates why a live public status or database count is NOT a complete
runtime export. Only AST-extracted functions, synthetic bounded fixtures,
no network, no database, no process restart. This is a NEGATIVE acceptance
test: a passing test proves the old export blocker, not deployment readiness.
"""
import argparse
import ast
from collections import deque
import hashlib
from pathlib import Path
import sys
import time
import unittest
import json

PINNED={
    "market_research_recorder_v2.py":"38d9cd8552d708b7a9aaa0e997cb8d36cfb369c4",
    "recorder_v2_clean_launcher.py":"6969ec4e2ed65a23300e143227b1bf879983d359",
    "linear_notional_v2_launcher.py":"e15c89e869527ef4381f6e35a35d7fc6ecc26e42",
}
SOURCE=None

def git_blob(raw):
    return hashlib.sha1(b"blob "+str(len(raw)).encode()+b"\0"+raw).hexdigest()

class OldExportContract(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        for name,expected in PINNED.items():
            if git_blob((SOURCE/name).read_bytes())!=expected:
                raise AssertionError("not pinned deployed source: "+name)
        sys.path.insert(0,str(SOURCE))
        try:
            from recorder_v2_clean_launcher import load_and_patch
            path,source=load_and_patch()
            if Path(path).resolve()!=(SOURCE/"market_research_recorder_v2.py").resolve():
                raise AssertionError("unexpected base module")
        finally:sys.path.pop(0)
        cls.src=source;cls.tree=ast.parse(source)
    def functions(self,names,ns):
        body=[n for n in self.tree.body if isinstance(n,ast.FunctionDef) and n.name in names]
        exec(compile(ast.Module(body=body,type_ignores=[]),"<old functions>","exec"),ns,ns)
        return ns
    def test_status_is_only_truncated_ring_not_active_export(self):
        entries=[{"id":f"fixture-{i}","_next":2,"_t0":100,"symbol":"TEST-USDT"} for i in range(250)]
        active={e["id"]:e for e in entries}
        rec=deque(({k:v for k,v in e.items() if not k.startswith("_")} for e in entries),maxlen=200)
        ns={"STATE":{"service":"fixture","events":250},"DBURL":True,"FOLLOW":(1,3,5,240),
            "RETURN_MODEL":"fixture","ACTIVE":active,"REC":rec,"CTRL":deque(),"FIN":deque()}
        self.functions({"pub"},ns)
        pub=ns["pub"]()
        self.assertEqual(len(pub["recent_events"]),30)
        self.assertEqual(len(active),250)
        self.assertNotIn("ACTIVE",pub)
        self.assertTrue(all("_next" not in e and "_t0" not in e for e in pub["recent_events"]))
        self.assertNotIn("FOLLOW_CACHE",pub)
        print("LEGACY_EXPORT_BLOCKER active_fixture=250 recent_export=30 full_active_ids=false exact_cursor_export=false full_cache_export=false",flush=True)
    def test_db_failure_can_leave_memory_only_active_event(self):
        events=[]
        class FailedDB:
            def execute(self,*args):raise RuntimeError("simulated database disconnect")
            def close(self):pass
        conn=FailedDB()
        ns={"DBURL":True,"DB":conn,"dbc":lambda:conn,"error":lambda where,ex:events.append(where),
            "json":json,"ACTIVE":{},"REC":deque(),"STATE":{"events":0},
            "sym":"TEST-USDT","typ":"UP_IMPULSE","sd":"LONG","tick":{},"r1":[],"r5":[],"breadth":0,"l1":[],"l5":[],
            "make":lambda *args:{"id":"fixture-memory-only","symbol":"TEST-USDT","event_type":"UP_IMPULSE","_t0":100,"_next":0}}
        self.functions({"q","save"},ns)
        # Exact pre-existing statement from the actual patched capture loop.
        lines=[l.strip() for l in self.src.splitlines()
               if 'ACTIVE[e["id"]]=e;REC.append' in l and 'save(e)' in l]
        self.assertEqual(len(lines),2)
        exec(compile(lines[0],"<actual capture line>","exec"),ns,ns)
        self.assertEqual(set(ns["ACTIVE"]),{"fixture-memory-only"})
        self.assertEqual(ns["STATE"]["events"],1)
        self.assertEqual(events,["db_exec"])
        self.assertIsNone(ns["DB"])
        print("LEGACY_DB_ONLY_BLOCKER simulated_db_write_failure=true active_memory_id_retained=true durable_write_proof=false",flush=True)
    def test_no_cooperative_stop_or_export_handler_in_pinned_old_runtime(self):
        methods=[n.name for cl in self.tree.body if isinstance(cl,ast.ClassDef) and cl.name=="W"
                 for n in cl.body if isinstance(n,ast.FunctionDef)]
        self.assertEqual(set(methods),{"do_GET","log_message"})
        self.assertNotIn("seal_drain",self.src)
        self.assertNotIn("HANDOFF_STOP",self.src)
        self.assertTrue(any(isinstance(n,ast.While) and isinstance(n.test,ast.Constant) and n.test.value is True for n in self.tree.body))
        print("LEGACY_COOPERATIVE_GATE no_stop_manifest=true no_export_route=true production_cutover_allowed=false",flush=True)

if __name__=="__main__":
    parser=argparse.ArgumentParser();parser.add_argument("--pinned-source",required=True)
    args=parser.parse_args();SOURCE=Path(args.pinned_source).resolve()
    unittest.main(argv=[__file__],verbosity=2)
