"""Read-only migration bridge for the existing V4/V5 evidence archive.

The source is an operator-provided SQLite archive and complete VST snapshot,
not the production PostgreSQL connection. It never imports the trade API.
All source rows, even excluded rows, are retained separately in a new bundle.
Only verified historical settled rows can be selected by an isolated learner;
a bundle is not a backup of all production tables or a cutover authorization.
"""
import datetime as dt
import hashlib
import json
import math
import os
from pathlib import Path
import sqlite3
import tempfile
from collections import Counter
from contextlib import closing

LAYERS = ("market", "paper", "vst")
IDENT_FIELDS = ("candidate_id","family_key","event_type","entry","horizon_min","rule","first_seen")

def need(ok, error):
    if not ok:
        raise ValueError(error)

def canonical(v):
    return json.dumps(v, sort_keys=True, separators=(",",":"), default=str, allow_nan=False)

def fingerprint(v):
    return hashlib.sha256(canonical(v).encode()).hexdigest()

def epoch(x):
    try:
        v=float(x)
    except (TypeError,ValueError):
        d=dt.datetime.fromisoformat(str(x).replace("Z","+00:00"))
        need(d.tzinfo is not None,"naive time")
        v=d.timestamp()
    need(math.isfinite(v),"nonfinite time")
    return v

def number(x):
    v=float(x)
    need(math.isfinite(v),"nonfinite net")
    return v

def ident(c):
    return fingerprint([c[k] for k in IDENT_FIELDS])

def normalized(r,as_of):
    p=str(r.get("pattern_key")).split("|")
    need(len(p)==7 and all(p),"unknown context")
    signal,avail=epoch(r["signal_at"]),epoch(r["available_at"])
    need(0<signal<=avail<=as_of,"invalid chronology")
    return {"event":str(r["event_id"]),"net":number(r["net"]),"signal":signal,
            "available":avail,"context":"|".join((p[1],p[4],p[5]))}

def vst_proof(r,c,as_of):
    need(r.get("status")=="MATCHED_PROVISIONAL" and r.get("learning_source")=="VST_DEMO_PROVISIONAL"
         and r.get("baseline_source")=="CORE_RECORDER","unmatched VST")
    need(r.get("policy_id")==f"CORE:{c['entry']}:H{c['horizon_min']}" and
         r.get("side")==c["rule"].get("side"),"candidate policy")
    z=normalized(r,as_of)
    need(epoch(c["first_seen"])<=z["signal"]<=epoch(r["closed_at"])<=z["available"],"invalid VST chronology")
    z["paper_net"]=number(r["paper_net"])
    return fingerprint([dict(z,available=None),r["pattern_key"],r["closed_at"],ident(c),r["policy_id"],r["side"]])

def source_key(key):
    # Existing archive encodes IDs without sorting or changing number/string type.
    return json.dumps(key,separators=(",",":"))

def snapshot_candidates(candidates, vst_rows):
    need(type(candidates) is list and len(candidates)<=10000,"candidate snapshot shape")
    need(type(vst_rows) is list and 0<len(vst_rows)<10000,"bounded VST snapshot")
    positions={}
    for c in candidates+[r["candidate"] for r in vst_rows if r.get("candidate") is not None]:
        key=c["candidate_id"]
        need(isinstance(key,str) and key,"candidate key")
        if key in positions:
            need(ident(c)==ident(positions[key]),"candidate revision conflict")
        else:
            positions[key]=c
    seen={}
    for r in vst_rows:
        if r.get("candidate") is not None:
            need(r["candidate"]["candidate_id"]==r.get("candidate_id"),"nested candidate identity mismatch")
        need(type(r.get("id")) is str and r["id"] and type(r.get("expected_rows")) is int and
             r["expected_rows"]==len(vst_rows),"incomplete VST snapshot or invalid ID")
        key=source_key(r["id"])
        need(key not in seen,"duplicate VST identity")
        seen[key]=r
    return positions,seen

class Archive:
    def __init__(self,path):
        self.path=Path(path).resolve(strict=True)
        need(self.path.is_file(),"source archive missing")
        self.db=sqlite3.connect(self.path.as_uri()+"?mode=ro",uri=True,timeout=1)
        try:
            self.db.execute("PRAGMA query_only=ON")
            self.db.execute("PRAGMA cache_size=-2048")
            self.db.execute("BEGIN")
            for table,columns in (("evidence",["layer","k","proof","body","blocked"]),
                                  ("identities",["k","proof"]),("conflicts",["layer","k","proof","body"])):
                need(self.db.execute("SELECT type FROM sqlite_master WHERE name=?",(table,)).fetchone()==("table",),
                     "unexpected archive relation")
                need([r[1] for r in self.db.execute("PRAGMA table_info("+table+")")]==columns,
                     "unexpected archive schema")
        except BaseException:
            self.db.close()
            raise
    def close(self):
        self.db.close()
    def __enter__(self):return self
    def __exit__(self,*args):self.close()
    def rows(self):
        # One consistent snapshot, ordered rows; bounded cursor memory.
        yield from self.db.execute("SELECT layer,k,proof,body,blocked FROM evidence ORDER BY layer,k")
    def identity(self,key):
        x=self.db.execute("SELECT proof FROM identities WHERE k=?",(key,)).fetchone()
        return x[0] if x else None

def classify(a,row,positions,current,as_of,cutoff):
    layer,key,proof,body,blocked=row
    need(layer in LAYERS,"unknown evidence layer")
    need(type(blocked) is int and blocked in (0,1),"invalid block flag")
    if blocked or a.db.execute("SELECT 1 FROM conflicts WHERE layer=? AND k=? LIMIT 1",(layer,key)).fetchone():
        return "QUARANTINED_ARCHIVE_CONFLICT"
    try:
        r=json.loads(body)
        z=normalized(r,as_of)
        if layer=="market":
            need(r["kind"] in ("market","opposite") and r["side"] in ("LONG","SHORT")
                 and r["pattern_key"].split("|")[0]==r["event_type"],"market identity")
            need(key==source_key([r["event_id"],r["kind"]]),"market key")
            wanted=fingerprint([z,r["pattern_key"],r["side"],r["event_type"]])
        else:
            c=positions.get(r["candidate_id"])
            if c is None:
                return "UNVERIFIED_CANDIDATE"
            need(ident(c)==a.identity(r["candidate_id"]),"candidate identity digest")
            need(z["signal"]>=epoch(c["first_seen"]),"pre-candidate evidence")
            if layer=="paper":
                need(key==source_key([r["candidate_id"],r["event_id"]]),"paper key")
                wanted=fingerprint([z,r["pattern_key"],ident(c)])
            else:
                need(key==source_key(r["id"]),"VST key")
                wanted=vst_proof(r,c,as_of)
                now=current.get(key)
                if not now or now.get("status")!="MATCHED_PROVISIONAL":
                    return "UNVERIFIED_CURRENT_VST"
                if any(now.get(k)!=r.get(k) for k in ("id","candidate_id","event_id","symbol","side","policy_id")) or vst_proof(now,c,as_of)!=wanted:
                    return "REVISED_CURRENT_VST"
        need(wanted==proof,"source proof mismatch")
        # This is the last observed old Market log, not an exact shutdown time.
        # A later old outcome can be real; preserve it but do not auto-admit it.
        # VST feedback always remains a separate legacy cohort.
        if z["signal"]>cutoff or z["available"]>cutoff:
            return "LATE_LEGACY_REVIEW"
        return "LEGACY_SETTLED_VST" if layer=="vst" else "LEGACY_SETTLED_"+layer.upper()
    except (ValueError,KeyError,TypeError,OverflowError):
        return "INVALID_EVIDENCE"

def build_bundle(source,output,candidates,vst_rows,*,as_of,cutoff):
    """Run against a staged archive; create a NEW file only, never overwrite."""
    as_of,cutoff=epoch(as_of),epoch(cutoff)
    need(0<cutoff<=as_of,"invalid maintenance boundary")
    positions,current=snapshot_candidates(candidates,vst_rows)
    output=Path(output).absolute()
    need(not output.exists() and output.parent.is_dir(),"bundle destination must be new")
    fd,tmp=tempfile.mkstemp(prefix=".legacy-bundle-",suffix=".sqlite",dir=output.parent)
    os.close(fd)
    counts=Counter(); source_digest=hashlib.sha256();archive_vst=set()
    try:
        with Archive(source) as a, closing(sqlite3.connect(tmp)) as dst, dst:
            dst.execute("PRAGMA journal_mode=DELETE")
            dst.execute("CREATE TABLE historical_evidence(layer TEXT,k TEXT,proof TEXT,body TEXT,blocked INTEGER,disposition TEXT,PRIMARY KEY(layer,k))")
            dst.execute("CREATE TABLE receipt(singleton INTEGER PRIMARY KEY CHECK(singleton=1),body TEXT NOT NULL)")
            for row in a.rows():
                disposition=classify(a,row,positions,current,as_of,cutoff)
                layer,key,proof,body,blocked=row
                if layer=="vst":archive_vst.add(key)
                counts[(layer,disposition)]+=1
                source_digest.update(canonical(list(row)).encode()+b"\n")
                dst.execute("INSERT INTO historical_evidence VALUES(?,?,?,?,?,?)",(*row,disposition))
            # Preserve candidate identity receipts, even if a historical
            # candidate is currently unavailable. Do not re-enable it.
            dst.execute("CREATE TABLE historical_identities(k TEXT PRIMARY KEY,proof TEXT NOT NULL)")
            for row in a.db.execute("SELECT k,proof FROM identities ORDER BY k"):
                dst.execute("INSERT INTO historical_identities VALUES(?,?)",row)
                source_digest.update(canonical(["identity",*row]).encode()+b"\n")
            dst.execute("CREATE TABLE historical_conflicts(layer TEXT,k TEXT,proof TEXT,body TEXT,PRIMARY KEY(layer,k,proof))")
            for row in a.db.execute("SELECT layer,k,proof,body FROM conflicts ORDER BY layer,k,proof"):
                dst.execute("INSERT INTO historical_conflicts VALUES(?,?,?,?)",row)
                source_digest.update(canonical(["conflict",*row]).encode()+b"\n")
            missing=sum(r.get("status")=="MATCHED_PROVISIONAL" and key not in archive_vst for key,r in current.items())
            results={l:{d:n for (layer,d),n in counts.items() if layer==l} for l in LAYERS}
            summary={"version":"HISTORICAL_ARCHIVE_BRIDGE_V1","counts":results,
                    "source_digest":source_digest.hexdigest(),"cutoff":cutoff,"as_of":as_of,
                    "current_matched_missing_archive":missing,"current_source_rows":len(current),"current_snapshot_digest":fingerprint(vst_rows),
                    "candidate_snapshot_digest":fingerprint(candidates),
                    "historical_evidence_rows":sum(counts.values()),"exact_shutdown_verified":False,
                    "complete_production_backup_verified":False,"new_vst_cohort":False,
                    "orders":False,"publish":False,"production_ready":False}
            dst.execute("INSERT INTO receipt VALUES(1,?)",(canonical(summary),))
        # Publish only the completed isolated file. Hard-link fails if the
        # output was concurrently created; no overwrite of source or destination.
        os.link(tmp,output)
        return summary
    finally:
        Path(tmp).unlink(missing_ok=True)

def main():
    import argparse
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--archive",required=True)
    ap.add_argument("--output",required=True)
    ap.add_argument("--candidate-snapshot",required=True)
    ap.add_argument("--vst-snapshot",required=True)
    ap.add_argument("--as-of",required=True)
    ap.add_argument("--cutoff",required=True)
    args=ap.parse_args()
    def read_snapshot(path):
        p=Path(path)
        need(p.stat().st_size<=32*1024*1024,"snapshot size guard")
        return json.loads(p.read_text())
    c=read_snapshot(args.candidate_snapshot)
    v=read_snapshot(args.vst_snapshot)
    print(canonical(build_bundle(args.archive,args.output,c["candidates"],v,as_of=args.as_of,cutoff=args.cutoff)))

if __name__=="__main__":
    main()
