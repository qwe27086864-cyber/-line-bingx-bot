"""Durable, isolated three-layer feedback research. No execution or publication.

Historical data is imported only from a verified private bridge bundle. All
routes retain the original source layer/cohort, so upstream feedback cannot
turn a VST loss into a fabricated Market trade or inflate sample counts.
"""
import argparse
import hashlib
import json
import os
import sqlite3
from collections import Counter
from decimal import Context, Decimal, InvalidOperation
from pathlib import Path
from contextlib import contextmanager

from rebuild.historical_archive import canonical, epoch, need, fingerprint, normalized

LAYERS = ("market", "paper", "vst")
ELIGIBLE = {l: "LEGACY_SETTLED_" + l.upper() for l in LAYERS}
QUARANTINE = frozenset(("EXPIRED", "ACK_PENDING", "ACCOUNTING_REVIEW", "UNMATCHED", "INCOMPLETE"))
VERSION = "THREE_LAYER_FEEDBACK_RESEARCH_V2"
WINDOW = 6 * 3600
# Preserve exact historical decimals (actual VST has 30 decimal places).
ARITH = Context(prec=100)


def file_hash(path):
    with open(path, "rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def money(value):
    try:
        d = Decimal(str(value))
        need(d.is_finite() and d.copy_abs() <= Decimal("1000000000") and d.as_tuple().exponent >= -64,
             "invalid bounded net")
        return d
    except (InvalidOperation, TypeError, ValueError) as e:
        raise ValueError("invalid net") from e


def observation(layer, key, proof, row, as_of, cohort):
    need(layer in LAYERS and isinstance(key, str) and key and len(proof) == 64,
         "invalid evidence identity")
    need(cohort == "legacy" or cohort.startswith("fixture-"), "unverified source cohort")
    z = normalized(row, as_of)
    context = str(row["pattern_key"])
    candidate = str(row["candidate_id"]) if layer != "market" else ""
    need(layer == "market" or candidate, "candidate identity required")
    if layer == "vst":
        need(row.get("status") == "MATCHED_PROVISIONAL" and row.get("learning_source") == "VST_DEMO_PROVISIONAL"
             and row.get("baseline_source") == "CORE_RECORDER", "unverified VST evidence")
    n = money(row["net"])
    p = money(row["paper_net"]) if layer == "vst" else None
    reason = ("EXECUTION_GAP_REVIEW" if p is not None and p > 0 and n <= 0 else
              "NEGATIVE_OUTCOME_RESEARCH" if n < 0 else "POSITIVE_EVIDENCE" if n > 0 else "FLAT_EVIDENCE")
    return {"cohort":cohort,"source_layer":layer,"source_id":key,"proof":proof,
            "event_id":z["event"],"candidate":candidate,"context":context,
            "side":str(row.get("side", "")),"signal":z["signal"],"available":z["available"],
            "net":str(n),"paper_net":str(p) if p is not None else None,"reason":reason}


def destinations(x):
    # Every layer learns its own evidence; Paper returns strategy evidence to
    # Market and VST eligibility research. VST returns matched execution and
    # comparison evidence to Paper and Market. Never create an order.
    l = x["source_layer"]
    if l == "market":
        return ("market", "paper") if money(x["net"]) > 0 else ("market",)
    if l == "paper":
        # A negative/flat Paper outcome must return upstream, not enter
        # VST candidate research. Positive evidence is not a promotion gate.
        return ("market", "paper", "vst") if money(x["net"]) > 0 else ("market", "paper")
    return ("market", "paper", "vst")


class Cycle:
    def __init__(self, path, *, create=False):
        self.path = Path(path).absolute()
        need(not self.path.is_symlink(), "symbolic link forbidden")
        if create:
            fd = os.open(self.path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
            os.close(fd)
        need(self.path.is_file(), "isolated ledger missing")
        self.db = sqlite3.connect(self.path.as_uri()+"?mode=rw",uri=True,timeout=3,isolation_level=None)
        try:
            if create:
                self.db.executescript("""BEGIN IMMEDIATE;
                CREATE TABLE meta(version TEXT PRIMARY KEY);
                CREATE TABLE seen(cohort TEXT,layer TEXT,id TEXT,body TEXT NOT NULL,
                                  PRIMARY KEY(cohort,layer,id));
                CREATE TABLE routes(cohort TEXT,layer TEXT,id TEXT,destination TEXT,reason TEXT NOT NULL,
                                  PRIMARY KEY(cohort,layer,id,destination));
                CREATE TABLE stats(cohort TEXT,destination TEXT,source TEXT,candidate TEXT,context TEXT,side TEXT,
                                  n INTEGER,wins INTEGER,losses INTEGER,zeroes INTEGER,gain TEXT,loss TEXT,
                                  net TEXT,first REAL,last REAL,PRIMARY KEY(cohort,destination,source,candidate,context,side));
                CREATE TABLE quarantined(cohort TEXT,layer TEXT,id TEXT,reason TEXT,proof TEXT,
                                  PRIMARY KEY(cohort,layer,id));
                CREATE TABLE imports(digest TEXT PRIMARY KEY,receipt TEXT NOT NULL);
                CREATE TABLE evaluations(window_end INTEGER PRIMARY KEY,receipt TEXT NOT NULL);
                INSERT INTO meta VALUES('THREE_LAYER_FEEDBACK_RESEARCH_V2'); COMMIT;""")
            need(self.db.execute("SELECT version FROM meta").fetchall()==[(VERSION,)], "not an isolated feedback ledger")
        except BaseException:
            self.db.close()
            raise
    def close(self): self.db.close()
    def __enter__(self): return self
    def __exit__(self,*args): self.close()
    @contextmanager
    def tx(self):
        self.db.execute("BEGIN IMMEDIATE")
        try:
            yield
            self.db.execute("COMMIT")
        except BaseException:
            self.db.execute("ROLLBACK")
            raise
    def _learn(self, x):
        raw=canonical(x); key=(x["cohort"],x["source_layer"],x["source_id"])
        old=self.db.execute("SELECT body FROM seen WHERE cohort=? AND layer=? AND id=?",key).fetchone()
        if old:
            need(old==(raw,), "immutable feedback conflict")
            return False
        need(not self.db.execute("SELECT 1 FROM quarantined WHERE cohort=? AND layer=? AND id=?",key).fetchone(),
             "quarantined identity requires independent review")
        self.db.execute("INSERT INTO seen VALUES(?,?,?,?)",(*key,raw))
        n=money(x["net"])
        for dest in destinations(x):
            self.db.execute("INSERT INTO routes VALUES(?,?,?,?,?)",(*key,dest,x["reason"]))
            group=(x["cohort"],dest,x["source_layer"],x["candidate"],x["context"],x["side"])
            old=self.db.execute("SELECT n,wins,losses,zeroes,gain,loss,net,first,last FROM stats WHERE cohort=? AND destination=? AND source=? AND candidate=? AND context=? AND side=?",group).fetchone()
            a,b,c,d,g,l,t,first,last=old or (0,0,0,0,"0","0","0",x["available"],x["available"])
            values=(a+1,b+int(n>0),c+int(n<0),d+int(n==0),str(ARITH.add(Decimal(g),max(n,Decimal(0)))),
                    str(ARITH.add(Decimal(l),max(n.copy_negate(),Decimal(0)))),str(ARITH.add(Decimal(t),n)),min(first,x["available"]),max(last,x["available"]))
            self.db.execute("INSERT OR REPLACE INTO stats VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",(*group,*values))
        return True
    def _quarantine(self, cohort,layer,key,reason,proof):
        ident=(cohort,layer,key)
        need(not self.db.execute("SELECT 1 FROM seen WHERE cohort=? AND layer=? AND id=?",ident).fetchone(),
             "cannot retroactively convert learned evidence to quarantine")
        old=self.db.execute("SELECT reason,proof FROM quarantined WHERE cohort=? AND layer=? AND id=?",ident).fetchone()
        if old:
            need(old==(reason,proof),"immutable quarantine conflict")
        else:
            self.db.execute("INSERT INTO quarantined VALUES(?,?,?,?,?)",(*ident,reason,proof))
    def record_fixture(self, layer,key,row,proof,*,as_of,cohort,issue=None):
        """Test/shadow replay adapter only, not a trusted live evidence producer."""
        need(cohort.startswith("fixture-") and layer in LAYERS,"fixture adapter only")
        need(proof==fingerprint(row),"fixture proof mismatch")
        with self.tx():
            if issue:
                need(issue in QUARANTINE,"unclassified issue")
                self._quarantine(cohort,layer,key,issue,proof)
                return False
            return self._learn(observation(layer,key,proof,row,as_of,cohort))
    def import_legacy(self, bundle, expected_sha256):
        """Only exact verified bridge file; read-only source, atomic batch."""
        p=Path(bundle).resolve(strict=True)
        need(p!=self.path.resolve() and file_hash(p)==expected_sha256,"bundle fingerprint mismatch")
        a=sqlite3.connect(p.as_uri()+"?mode=ro",uri=True)
        try:
            a.execute("PRAGMA query_only=ON"); a.execute("BEGIN")
            receipt=json.loads(a.execute("SELECT body FROM receipt WHERE singleton=1").fetchone()[0])
            need(receipt["version"]=="HISTORICAL_ARCHIVE_BRIDGE_V1" and not receipt["publish"] and
                 not receipt["orders"] and not receipt["production_ready"],"unexpected bridge receipt")
            counts=Counter(); digest=hashlib.sha256(); added=0
            with self.tx():
                previous=self.db.execute("SELECT receipt FROM imports WHERE digest=?",(expected_sha256,)).fetchone()
                if previous: return json.loads(previous[0])
                for l,k,proof,body,blocked,disposition in a.execute("SELECT layer,k,proof,body,blocked,disposition FROM historical_evidence ORDER BY layer,k"):
                    need(l in LAYERS,"unrecognized layer")
                    counts[(l,disposition)]+=1
                    digest.update(canonical([l,k,proof,body,blocked]).encode()+b"\n")
                    if disposition==ELIGIBLE[l] and blocked==0:
                        x=observation(l,k,proof,json.loads(body),receipt["as_of"],"legacy")
                        need(x["available"]<=receipt["cutoff"],"post-cutoff legacy result")
                        added+=self._learn(x)
                    else:
                        self._quarantine("legacy",l,k,disposition,proof)
                for row in a.execute("SELECT k,proof FROM historical_identities ORDER BY k"):
                    digest.update(canonical(["identity",*row]).encode()+b"\n")
                for row in a.execute("SELECT layer,k,proof,body FROM historical_conflicts ORDER BY layer,k,proof"):
                    digest.update(canonical(["conflict",*row]).encode()+b"\n")
                actual={l:{s:n for (z,s),n in counts.items() if z==l} for l in LAYERS}
                need(actual==receipt["counts"] and sum(counts.values())==receipt["historical_evidence_rows"]
                     and digest.hexdigest()==receipt["source_digest"] and file_hash(p)==expected_sha256,"bridge source changed or incomplete")
                result={"source_rows":sum(counts.values()),"added":added,"classification":actual,
                        "source_digest":receipt["source_digest"],"matched_missing_archive":receipt["current_matched_missing_archive"],
                        "cohort":"legacy","new_model_published":False,"production_ready":False}
                self.db.execute("INSERT INTO imports VALUES(?,?)",(expected_sha256,canonical(result)))
                return result
        finally: a.close()
    def sync_fixture_journal(self,journal,*,as_of):
        """Consume committed, recovered disposable journal evidence, no resends.

        Re-reading a committed snapshot after interruption is idempotent. The
        original journal is the durable source; SQLite commits all projections
        together. This intentionally does not attach to the production DB.
        """
        from rebuild.three_layer_lineage import ThreeLayerJournal
        from rebuild.journal import encode,sha
        need(isinstance(journal,ThreeLayerJournal),"verified fixture journal required")
        cohort=journal.lineage["generation"]
        bound=epoch(as_of); added=0
        need(cohort.startswith("fixture-"),"fixture cohort required")
        # A fixture generation ID alone may be shared by different test DBs.
        # Include the immutable disposable schema identity to fence them.
        cohort=cohort+"-"+journal.schema
        with journal.c.transaction():
            journal._lock();journal.recover()
            with self.tx():
                market={}
                for eid,raw,frame in journal.c.execute("""SELECT o.id,o.content,f.content
                    FROM outcomes o JOIN frames f ON f.seq=o.closed_seq ORDER BY o.id"""):
                    e=json.loads(raw);f=json.loads(frame);payload=e.get("payload",{})
                    available=f["observed_ms"]/1000; signal=e["decision_ms"]/1000
                    need(available<=bound,"fixture evidence after requested boundary")
                    complete=(available-signal>=240*60 and set(payload.get("follow",{}))>={"1","3","5","15","30","60","120","240"})
                    market[eid]=(e,available,complete)
                    for kind in ("market","opposite"):
                        k=canonical([eid,kind]);p=payload.get("entries",{}).get(kind,{})
                        if not complete or p.get("filled") is not True or p.get("side") not in ("LONG","SHORT") or "net" not in p:
                            self._quarantine(cohort,"market",k,"INCOMPLETE",sha(raw));continue
                        row={"event_id":eid,"pattern_key":e["pattern_key"],"side":p["side"],
                             "signal_at":signal,"available_at":available,"net":p["net"]}
                        added+=self._learn(observation("market",k,sha(raw),row,bound,cohort))
                inverse={}
                for core,policy in journal.lineage["policy_map"].items():
                    inverse.setdefault(policy,[]).append(core)
                for key,raw in journal.c.execute("SELECT evidence_id,content FROM evidence WHERE kind='fixture_paper' ORDER BY evidence_id"):
                    p=json.loads(raw);e,available,complete=market[p["event_id"]]
                    need(sha(encode(e))==p["outcome_digest"] and p["status"]=="SETTLED","Paper evidence changed")
                    cores=inverse.get(p["policy_id"],[])
                    if not complete or len(cores)!=1:
                        self._quarantine(cohort,"paper",key,"INCOMPLETE",sha(raw));continue
                    row={"event_id":p["event_id"],"candidate_id":cores[0],"pattern_key":e["pattern_key"],"side":p["side"],
                         "signal_at":e["decision_ms"]/1000,"available_at":available,"net":p["net"]}
                    added+=self._learn(observation("paper",key,sha(raw),row,bound,cohort))
                for key,raw in journal.c.execute("SELECT evidence_id,content FROM evidence WHERE kind='fixture_feedback' ORDER BY evidence_id"):
                    f=json.loads(raw);r=f["reservation"];p=f["paper"];t=f["trade"];e,available,complete=market[r["event_id"]]
                    # ThreeLayerJournal.recover() checked native identities and
                    # recomputed strict split-fill accounting before reaching here.
                    need(f["status"]=="FIXTURE_MATCHED_PROVISIONAL" and f["actual_execution_verified"] is False,
                         "unexpected fixture provenance")
                    if not complete or len(inverse.get(p["policy_id"],[]))!=1:
                        self._quarantine(cohort,"vst",key,"INCOMPLETE",sha(raw));continue
                    available=max(available,epoch(t["closed_at"]))
                    row={"event_id":r["event_id"],"candidate_id":r["core_id"],"pattern_key":e["pattern_key"],"side":r["side"],
                         "signal_at":e["decision_ms"]/1000,"available_at":available,"net":f["proof"]["net_pnl"],"paper_net":p["net"],
                         "status":"MATCHED_PROVISIONAL","learning_source":"VST_DEMO_PROVISIONAL","baseline_source":"CORE_RECORDER"}
                    added+=self._learn(observation("vst",key,sha(raw),row,bound,cohort))
        return {"new_feedback":added,"cohort":cohort,"fixture_only":True,"publish":False}
    def summary(self):
        return {"unique_by_source":dict(self.db.execute("SELECT layer,count(*) FROM seen GROUP BY layer")),
                "routes_by_destination":dict(self.db.execute("SELECT destination,count(*) FROM routes GROUP BY destination")),
                "quarantined":self.db.execute("SELECT count(*) FROM quarantined").fetchone()[0],
                "execution_gap_reviews":self.db.execute("SELECT count(*) FROM seen WHERE json_extract(body,'$.reason')='EXECUTION_GAP_REVIEW'").fetchone()[0],
                "orders":False,"publish":False}
    def evaluate(self, as_of):
        """Exactly one immutable review per completed six-hour UTC window.

        Count only evidence available by that boundary. Historical and fixture
        samples can form research groups, never qualify for production.
        """
        end=int(epoch(as_of))//WINDOW*WINDOW
        need(end>0,"invalid review boundary")
        with self.tx():
            previous=self.db.execute("SELECT receipt FROM evaluations WHERE window_end=?",(end,)).fetchone()
            if previous: return json.loads(previous[0])
            need(not self.db.execute("SELECT 1 FROM evaluations WHERE window_end>?",(end,)).fetchone(),"evaluation clock regression")
            groups={}; inputs=Counter(); claim_digest=hashlib.sha256()
            for l,raw in self.db.execute("SELECT layer,body FROM seen WHERE json_extract(body,'$.available')<=? ORDER BY cohort,layer,id",(end,)):
                x=json.loads(raw); inputs[l]+=1;claim_digest.update(raw.encode()+b"\n")
                if l!="vst":continue
                key=(x["cohort"],x["candidate"]);g=groups.setdefault(key,[0,Decimal(0),Decimal(0),Decimal(0)])
                n=money(x["net"]);g[0]+=1;g[1]=ARITH.add(g[1],max(n,Decimal(0)));g[2]=ARITH.add(g[2],max(n.copy_negate(),Decimal(0)));g[3]=ARITH.add(g[3],n)
            threshold=sum(n>=200 and loss>0 and gain>=ARITH.multiply(loss,Decimal("1.3")) and net>0 for n,gain,loss,net in groups.values())
            result={"window_end":end,"inputs":dict(inputs),"source_digest":claim_digest.hexdigest(),
                    "review_groups":len(groups),"research_sample_pf_net_gates":threshold,
                    "production_eligible":0,"blocking":["no independently verified new out-of-sample cohort",
                    "no matched comparison with deployed baseline and risk limits", "no formal execution authorization"],
                    "publish":False,"orders":False}
            self.db.execute("INSERT INTO evaluations VALUES(?,?)",(end,canonical(result)))
            return result


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--bundle",required=True);p.add_argument("--bundle-sha256",required=True)
    p.add_argument("--ledger",required=True);p.add_argument("--as-of",required=True)
    args=p.parse_args()
    with Cycle(args.ledger,create=not Path(args.ledger).exists()) as c:
        result=c.import_legacy(args.bundle,args.bundle_sha256)
        print(canonical({"import":result,"summary":c.summary(),"review":c.evaluate(args.as_of)}))

if __name__=="__main__":main()
