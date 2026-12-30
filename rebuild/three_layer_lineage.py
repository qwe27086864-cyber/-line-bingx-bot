"""Isolated third-layer generation and feedback gate; never a live cutover.

Keep the deployed Market/Paper/Core algorithms pinned. A synthetic legacy
manifest is NOT a verified historical boundary. No private API or publication.
"""
import hashlib
import json
from decimal import Decimal
from pathlib import Path

from accounting_split_fill_v3 import HOST, prove_split
from rebuild.journal import encode, sha, require, integer
from rebuild.source_guard import PINNED
from rebuild.vst_routing_batch import RoutedJournal, ident, digest

DEPLOYED = {
    "market": ("568422fdb23a68ff21fb580dfe93f4316142bf7e",
               ("market_research_recorder_v2.py", "recorder_v2_clean_launcher.py")),
    "paper": ("3cbc409ddcf48c6be958e2ccda4c71fd66a732d6",
              ("linear_notional_v2_launcher.py", "execution_learning_v1.py",
               "execution_learning_v4c_live_ready.py", "execution_learning_v5c_regime_memory.py")),
    "core": ("a83e85a0093966b52c115ba106a3f7bbacae95b9",
             ("core_discovery_engine.py",)),
}

def baseline():
    result = {}
    for role, (commit, paths) in DEPLOYED.items():
        blobs = {}
        for p in paths:
            b = Path(p).read_bytes()
            h = hashlib.sha1(b"blob " + str(len(b)).encode() + b"\0" + b).hexdigest()
            require(h == PINNED[p], "original algorithm changed: " + p)
            blobs[p] = h
        result[role] = {"commit": commit, "blobs": blobs}
    return {"sources": result, "historical_data_boundary_verified": False}

def manifest(generation, boundary_ms, legacy, policy_map):
    require(ident(generation) and generation.startswith("fixture-"), "fixture generation only")
    require(integer(boundary_ms) and boundary_ms > 0, "explicit fixture boundary")
    require(type(legacy) is list and type(policy_map) is dict and policy_map
            and all(ident(k) and ident(v) for k,v in policy_map.items()), "explicit identity manifest")
    keys, signals, clients = set(), set(), set()
    rows = []
    for row in legacy:
        require(type(row) is dict and set(row)=={"event_id","side","core_id","signal_id","client_id",
                "eligible_ms","status"}, "legacy identity evidence shape")
        k = (row["event_id"],row["side"],row["core_id"])
        require(all(ident(x) for x in k+(row["signal_id"],row["client_id"])) and k[1] in ("LONG","SHORT"),
                "legacy identity")
        require(row["status"] in ("CLOSED","EXPIRED","REJECTED") and integer(row["eligible_ms"])
                and 0 < row["eligible_ms"] < boundary_ms, "old generation unresolved or beyond boundary")
        require(k not in keys and row["signal_id"] not in signals and row["client_id"] not in clients,
                "duplicate legacy identity")
        keys.add(k); signals.add(row["signal_id"]); clients.add(row["client_id"]); rows.append(dict(row))
    return {"generation":generation,"boundary_ms":boundary_ms,"legacy":sorted(rows,key=lambda r:r["signal_id"]),
            "policy_map":dict(policy_map),"baseline":baseline(),"source":"isolated_fixture",
            "publish":False}

def fence(m, frame, reservations):
    require(frame["scheduled_ms"] >= m["boundary_ms"], "pre-boundary frame; no replay")
    old=m["legacy"]; events={x["event_id"] for x in old}
    signals={x["signal_id"] for x in old}; clients={x["client_id"] for x in old}
    require(all(x["decision_ms"]>=m["boundary_ms"] and x["id"] not in events
                for x in frame["new_events"]), "pre-boundary or legacy event")
    require(all(x["signal_id"] not in signals and x["client_id"] not in clients
                and x["event_id"] not in events for x in reservations), "legacy reservation reused")

def evidence(m, reservation, paper, trade, history, legs):
    """Only completed, same-identity fixture policy + strict accounting enters research."""
    require(type(paper) is dict and set(paper)=={"event_id","side","policy_id","status","outcome_digest","net"},
            "explicit Paper result")
    require(paper["status"]=="SETTLED" and digest(paper["outcome_digest"])
            and Decimal(str(paper["net"])).is_finite(), "unsettled or invalid Paper result")
    require(paper["event_id"]==reservation["event_id"] and paper["side"]==reservation["side"]
            and paper["policy_id"]==m["policy_map"][reservation["core_id"]], "Paper policy identity mismatch")
    fields={"id":reservation["signal_id"],"event_id":reservation["event_id"],"core_id":reservation["core_id"],
            "client_id":reservation["client_id"],"symbol":reservation["symbol"],"side":reservation["side"]}
    require(all(trade.get(k)==v for k,v in fields.items()), "VST identity mismatch")
    require(Decimal(str(trade["opened_at"]))*1000>=reservation["eligible_ms"], "fill predates reservation")
    proof=prove_split(trade,history,legs,HOST,"VST")
    return {"generation":m["generation"],"manifest_digest":sha(encode(m)),"reservation":reservation,
            "paper":paper,"trade":trade,"history":history,"legs":legs,"proof":proof,
            "status":"FIXTURE_MATCHED_PROVISIONAL","publish":False,"actual_execution_verified":False}

class ThreeLayerJournal(RoutedJournal):
    def __init__(self, contract, inventory, router_digest, generation, boundary_ms, legacy, policy_map, schema=None):
        self.lineage=manifest(generation,boundary_ms,legacy,policy_map)
        require(set(policy_map)==set(inventory),"policy inventory must be complete")
        super().__init__(contract,inventory,router_digest,schema)
        try:
            with self.c.transaction():
                self._lock()
                existing=self.c.execute("SELECT content FROM evidence WHERE kind='generation' AND evidence_id='v1'").fetchone()
                require(existing or not self.c.execute("SELECT 1 FROM frames LIMIT 1").fetchone(),
                        "cannot attach lineage to existing unsealed frames")
                self._write_once("generation","v1",self.lineage)
                self.c.execute("""CREATE TABLE IF NOT EXISTS fixture_owned_identifiers(
                    kind text NOT NULL, native_id text NOT NULL, signal_id text NOT NULL REFERENCES shadow_vst_intents(signal_id),
                    PRIMARY KEY(kind,native_id))""")
        except BaseException:
            self.close()
            raise

    def commit_routed_frame(self,frame,decisions,reservations):
        fence(self.lineage,frame,reservations)
        return super().commit_routed_frame(frame,decisions,reservations)

    def record_paper_result(self, paper):
        # Fixture result is independent of VST; tie to the actual journal
        # pair and settled Market projection. Not original Paper evaluation.
        with self.c.transaction():
            self._lock()
            row=self.c.execute("""SELECT o.content FROM outcomes o JOIN paper_intents p ON p.event_id=o.id
                WHERE o.id=%s AND p.side=%s""",(paper["event_id"],paper["side"])).fetchone()
            require(row is not None and sha(row[0])==paper["outcome_digest"],"missing or changed settled Market outcome")
            require(paper["status"]=="SETTLED" and paper["policy_id"] in self.lineage["policy_map"].values()
                    and Decimal(str(paper["net"])).is_finite(),"invalid fixture Paper result")
            self._write_once("fixture_paper",sha(encode([paper["event_id"],paper["side"],paper["policy_id"]])),paper)

    def record_fixture_feedback(self, signal_id, trade, history, legs):
        with self.c.transaction():
            self._lock()
            row=self.c.execute("SELECT content FROM shadow_vst_intents WHERE signal_id=%s",(signal_id,)).fetchone()
            require(row is not None,"unknown reservation")
            r=json.loads(row[0]); pid=self.lineage["policy_map"][r["core_id"]]
            key=sha(encode([r["event_id"],r["side"],pid]))
            paper=self.c.execute("SELECT content FROM evidence WHERE kind='fixture_paper' AND evidence_id=%s",(key,)).fetchone()
            require(paper is not None,"no settled matching fixture Paper")
            result=evidence(self.lineage,r,json.loads(paper[0]),trade,history,legs)
            for kind,native in (("position",trade["position_id"]),("order",trade["entry_order"]),("order",trade["exit_order"])):
                self.c.execute("INSERT INTO fixture_owned_identifiers VALUES(%s,%s,%s) ON CONFLICT DO NOTHING",(kind,str(native),signal_id))
                require(self.c.execute("SELECT signal_id FROM fixture_owned_identifiers WHERE kind=%s AND native_id=%s",
                                       (kind,str(native))).fetchone()==(signal_id,),"native identifier already owned")
            self._write_once("fixture_feedback",signal_id,result)
            return result

    def recover(self):
        with self.c.transaction():
            self._lock()
            out=super().recover()
            require(self.c.execute("SELECT content FROM evidence WHERE kind='generation' AND evidence_id='v1'").fetchone()
                    ==(encode(self.lineage),),"generation manifest changed")
            for raw, in self.c.execute("SELECT content FROM frames ORDER BY seq"):
                f=json.loads(raw)
                fence(self.lineage,f,self._projection_for_frame(f["seq"]))
            owned=set(); count=0
            for signal_id,raw in self.c.execute("SELECT evidence_id,content FROM evidence WHERE kind='fixture_feedback'"):
                x=json.loads(raw)
                r=self.c.execute("SELECT content FROM shadow_vst_intents WHERE signal_id=%s",(signal_id,)).fetchone()
                require(r is not None and json.loads(r[0])==x["reservation"],"feedback reservation mismatch")
                p=x["paper"]; pk=sha(encode([p["event_id"],p["side"],p["policy_id"]]))
                require(self.c.execute("SELECT content FROM evidence WHERE kind='fixture_paper' AND evidence_id=%s",(pk,)).fetchone()
                        ==(encode(p),),"feedback Paper evidence mismatch")
                mo=self.c.execute("SELECT content FROM outcomes WHERE id=%s",(p["event_id"],)).fetchone()
                require(mo is not None and sha(mo[0])==p["outcome_digest"],"feedback Market outcome mismatch")
                require(x==evidence(self.lineage,x["reservation"],p,x["trade"],x["history"],x["legs"]),
                        "feedback receipt mismatch")
                t=x["trade"]
                owned.update((k,str(v),signal_id) for k,v in (("position",t["position_id"]),("order",t["entry_order"]),("order",t["exit_order"])))
                count+=1
            require(owned==set(self.c.execute("SELECT kind,native_id,signal_id FROM fixture_owned_identifiers")),
                    "native identity projection mismatch")
            return {**out,"fixture_feedback_count":count,"generation":self.lineage["generation"],
                    "historical_data_boundary_verified":False,"publish":False}
