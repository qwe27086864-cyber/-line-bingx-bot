"""Prospective Paper capture from the independently durable live Market journal.

Runs the exact pinned V1 Paper capture and exit functions, not a new trading
strategy. SQLite adapter accepts only their known SQL statements. The source
is read-only, every accepted frame and all its new signals/policy updates
commit atomically. No private API, real orders, VST fills, core publishing or
production DB access. This does not by itself complete the V1/V4C/V5C research
batch, mapping to deployed cores, or the final VST handoff.
"""
import argparse
import ast
import contextlib
from datetime import datetime, timezone
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import sqlite3
import threading
import time

from rebuild.journal import MARKETS, Rejected, encode, require, sha
from rebuild.market_intake import VERSION as MARKET_VERSION, memory_mib, resource_guard, unpack
from rebuild.source_guard import PINNED, verify

VERSION="LIVE_PAPER_INTAKE_SQLITE_V1"
FUNCTIONS=("now_utc","iso","safe_float","parse_signal_time","initial_policy_state",
           "scan_fresh_signals","gross_return_pct","insert_outcome","update_open_signals")
SOURCE="execution_learning_v1.py"

def utc():return datetime.now(timezone.utc)
def iso(x):return x.astimezone(timezone.utc).isoformat(timespec="microseconds")
def instant(ms):return datetime.fromtimestamp(ms/1000,timezone.utc)

def functions(start,clock=utc):
    src=Path(SOURCE).read_bytes()
    require(hashlib.sha1(b"blob "+str(len(src)).encode()+b"\0"+src).hexdigest()==PINNED[SOURCE],
            "pinned Paper source mismatch")
    tree=ast.parse(src)
    defs={n.name:n for n in tree.body if isinstance(n,ast.FunctionDef)}
    require(set(FUNCTIONS)<=set(defs),"pinned Paper functions missing")
    policies=[n.value for n in tree.body if isinstance(n,ast.Assign) and
              any(isinstance(t,ast.Name) and t.id=="POLICIES" for t in n.targets)]
    require(len(policies)==1,"pinned policy grid missing")
    # Match and evaluate the original defaults, not the host's unrelated env.
    defaults={}
    for name in ("SIGNAL_MAX_AGE_SECONDS","FEE_PER_SIDE_PCT","MAX_OPEN_SIGNALS"):
        found=[n.value for n in tree.body if isinstance(n,ast.Assign) and
               any(isinstance(t,ast.Name) and t.id==name for t in n.targets)]
        require(len(found)==1,"pinned default missing")
        expr=found[0]
        require(isinstance(expr,ast.Call) and len(expr.args)==1 and
                isinstance(expr.func,ast.Name) and expr.func.id in ("int","float"),
                "unexpected policy setting")
        get=expr.args[0]
        require(isinstance(get,ast.Call) and ast.unparse(get.func)=="os.getenv" and
                len(get.args)==2,"unexpected policy default")
        value=ast.literal_eval(get.args[1])
        defaults[name]=(int if expr.func.id=="int" else float)(value)
    ns={"datetime":datetime,"timezone":timezone,"json":json,"math":math,
        "STATUS_LOCK":threading.Lock(),"STATUS":{"captured_signals":0},
        "SERVICE_STARTED_AT":start,"POLICIES":ast.literal_eval(policies[0]),**defaults}
    require(ns["SIGNAL_MAX_AGE_SECONDS"]==45,"original signal TTL mismatch")
    module=ast.Module(body=[defs[x] for x in FUNCTIONS],type_ignores=[])
    exec(compile(module,SOURCE,"exec"),ns,ns)
    ns["now_utc"]=clock
    # Exact statement strings extracted from the pinned original AST.
    statements={}
    for name in ("scan_fresh_signals","insert_outcome","update_open_signals"):
        for node in ast.walk(defs[name]):
            if isinstance(node,ast.Call) and ast.unparse(node.func)=="c.execute":
                require(node.args and isinstance(node.args[0],ast.Constant) and
                        isinstance(node.args[0].value,str),"dynamic Paper SQL forbidden")
                sql=node.args[0].value
                key=" ".join(sql.split())
                statements[key]=sql
    require(len(statements)==6,"unexpected Paper statement contract")
    return ns,statements

SCHEMA="""
CREATE TABLE meta(version TEXT PRIMARY KEY,source_epoch TEXT NOT NULL,start_seq INTEGER NOT NULL,start_hash TEXT NOT NULL,started_at TEXT NOT NULL);
CREATE TABLE receipts(seq INTEGER PRIMARY KEY,frame_hash TEXT NOT NULL UNIQUE,scheduled_ms INTEGER NOT NULL,observed_ms INTEGER NOT NULL,processed_at TEXT NOT NULL,pair_count INTEGER NOT NULL);
CREATE TABLE stopped(seq INTEGER PRIMARY KEY,reason TEXT NOT NULL);
CREATE TABLE execution_learning_v1_signals(
event_id TEXT NOT NULL,side TEXT NOT NULL,symbol TEXT NOT NULL,event_type TEXT NOT NULL,pattern_key TEXT NOT NULL,
signal_at TEXT NOT NULL,captured_at TEXT NOT NULL DEFAULT (utc_now()),capture_delay_ms INTEGER,
signal_price REAL,observed_entry_price REAL NOT NULL,entry_bid REAL,entry_ask REAL,entry_spread_pct REAL,
status TEXT NOT NULL DEFAULT 'OPEN',last_price REAL,mfe_pct REAL NOT NULL DEFAULT 0,mae_pct REAL NOT NULL DEFAULT 0,
policy_state TEXT NOT NULL,raw_context TEXT NOT NULL DEFAULT '{}',closed_at TEXT,
created_at TEXT NOT NULL DEFAULT (utc_now()),updated_at TEXT NOT NULL DEFAULT (utc_now()),PRIMARY KEY(event_id,side));
CREATE INDEX paper_status_idx ON execution_learning_v1_signals(status,signal_at);
CREATE TABLE execution_learning_v1_outcomes(
event_id TEXT NOT NULL,side TEXT NOT NULL,policy_id TEXT NOT NULL,source TEXT NOT NULL DEFAULT 'GENERIC_LIVE_SHADOW',
symbol TEXT NOT NULL,event_type TEXT NOT NULL,pattern_key TEXT NOT NULL,signal_at TEXT NOT NULL,captured_at TEXT,
closed_at TEXT NOT NULL DEFAULT (utc_now()),capture_delay_ms INTEGER,entry_price REAL,exit_price REAL,entry_spread_pct REAL,
exit_spread_pct REAL,exit_reason TEXT,gross_return_pct REAL,estimated_round_trip_fee_pct REAL,net_pct REAL NOT NULL,
mfe_pct REAL,mae_pct REAL,observed_minutes REAL,payload TEXT NOT NULL DEFAULT '{}',PRIMARY KEY(event_id,side,policy_id),
FOREIGN KEY(event_id,side) REFERENCES execution_learning_v1_signals(event_id,side));
"""

class Result:
    def __init__(self,cursor=None,rows=None):self.cursor=cursor;self.rows=rows
    @staticmethod
    def row(r):
        if r is None:return None
        r=dict(r)
        for k in ("signal_at","captured_at","closed_at","created_at","updated_at"):
            if k in r and isinstance(r[k],str):r[k]=datetime.fromisoformat(r[k])
        for k in ("policy_state","raw_context","payload"):
            if k in r and isinstance(r[k],str):r[k]=json.loads(r[k])
        return r
    def fetchone(self):
        return self.row(self.cursor.fetchone() if self.cursor is not None else (self.rows[0] if self.rows else None))
    def fetchall(self):
        return [self.row(x) for x in (self.cursor.fetchall() if self.cursor is not None else self.rows)]

class PaperSQL:
    def __init__(self,db,statements,events,clock):
        self.db=db;self.statements=statements;self.events=events;self.clock=clock
    def execute(self,sql,params=()):
        key=" ".join(sql.split())
        require(key in self.statements,"unrecognized Paper SQL blocked")
        if key.startswith("SELECT event_id,created_at,symbol,event_type,payload FROM market_research_v8_events"):
            ttl,start=params
            now=self.clock()
            rows=[]
            for e in self.events:
                created=instant(e["decision_ms"])
                if e["event_type"]!="NORMAL_CONTROL" and start<=created and 0<=(now-created).total_seconds()<=ttl:
                    rows.append({"event_id":e["id"],"created_at":created,"symbol":e["symbol"],
                                 "event_type":e["event_type"],"payload":e["payload"]})
            return Result(rows=sorted(rows,key=lambda x:x["created_at"])[:1000])
        # No generic PostgreSQL bridge: only the exact six statements can arrive.
        translated=sql.replace("%s","?").replace("::jsonb","").replace("::int","").replace("now()","utc_now()")
        converted=tuple(iso(x) if isinstance(x,datetime) else x for x in params)
        return Result(self.db.execute(translated,converted))

def ticks(frame):
    require(set(frame["quotes"])==set(MARKETS),"partial Market frame")
    ret={}
    for s,q in frame["quotes"].items():
        last,bid,ask=map(float,(q["last"],q["bid"],q["ask"]))
        require(all(map(math.isfinite,(last,bid,ask))) and 0<bid<=ask and last>0,"invalid quote")
        ret[s]={"last":last,"bid":bid,"ask":ask,"spread_pct":(ask-bid)/((ask+bid)/2)*100}
    return ret

class PaperJournal:
    def __init__(self,destination,epoch,start_seq,start_hash,start,clock=utc):
        self.path=Path(destination).absolute();self.clock=clock
        require(not self.path.is_symlink() and self.path.parent.is_dir(),"invalid destination")
        require(type(start_seq) is int and start_seq>=0 and len(start_hash)==64,"invalid start boundary")
        self.ns,self.statements=functions(start,clock)
        fd=os.open(self.path,os.O_CREAT|os.O_EXCL|os.O_WRONLY,0o600);os.close(fd)
        self.fd=os.open(self.path,os.O_RDWR|os.O_NOFOLLOW)
        fcntl.flock(self.fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
        self.db=sqlite3.connect(self.path.as_uri()+"?mode=rw",uri=True,timeout=2,isolation_level=None)
        self.db.row_factory=sqlite3.Row
        self.db.create_function("utc_now",0,lambda:iso(clock()))
        self.db.execute("PRAGMA foreign_keys=ON")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.execute("PRAGMA cache_size=-1024")
        self.db.executescript("BEGIN IMMEDIATE;"+SCHEMA+"COMMIT;")
        self.db.execute("INSERT INTO meta VALUES(?,?,?,?,?)",(VERSION,epoch,start_seq,start_hash,iso(start)))
        self.start_seq=start_seq;self.start_hash=start_hash
    def close(self):self.db.close();os.close(self.fd)
    def __enter__(self):return self
    def __exit__(self,*a):self.close()
    @contextlib.contextmanager
    def tx(self):
        self.db.execute("BEGIN IMMEDIATE")
        try:
            yield
            self.db.execute("COMMIT")
        except BaseException:
            self.db.execute("ROLLBACK");raise
    def last(self):
        row=self.db.execute("SELECT seq,frame_hash FROM receipts ORDER BY seq DESC LIMIT 1").fetchone()
        return tuple(row) if row else (self.start_seq,self.start_hash)
    def stop(self,reason):
        with self.tx():
            self.db.execute("INSERT INTO stopped VALUES(?,?)",(self.last()[0]+1,reason))
    def apply(self,frame,prior_hash,frame_hash,expected):
        now=self.clock()
        seq=frame["seq"]
        require(0<=(now-instant(frame["observed_ms"])).total_seconds()<15,"stale shared quote frame")
        require(frame_hash==sha(prior_hash+":"+encode(frame)),"Market frame hash mismatch")
        require(len(set(expected))==len(expected),"duplicate expected pair")
        with self.tx():
            require(not self.db.execute("SELECT 1 FROM stopped").fetchone(),"Paper epoch sealed")
            require(self.last()==(seq-1,prior_hash),"Market frame sequence gap")
            previous=self.db.execute("SELECT scheduled_ms FROM receipts ORDER BY seq DESC LIMIT 1").fetchone()
            require(previous is None or frame["scheduled_ms"]==previous[0]+15000,"Market schedule gap")
            adapter=PaperSQL(self.db,self.statements,frame["new_events"],self.clock)
            captured=self.ns["scan_fresh_signals"](adapter,ticks(frame))
            true=[]
            for e in frame["new_events"]:
                rows=self.db.execute("SELECT event_id,side,capture_delay_ms FROM execution_learning_v1_signals WHERE event_id=?",(e["id"],)).fetchall()
                require(all(0<=r["capture_delay_ms"]<=self.ns["SIGNAL_MAX_AGE_SECONDS"]*1000 for r in rows),"Paper signal TTL")
                true.extend((r["event_id"],r["side"]) for r in rows)
            require(set(true)==set(expected) and len(true)==len(expected) and captured==len(expected),
                    "Paper pair coverage mismatch")
            self.ns["update_open_signals"](adapter,ticks(frame))
            require(0<=(self.clock()-instant(frame["scheduled_ms"])).total_seconds()<15,"Paper processing exceeded frame")
            self.db.execute("INSERT INTO receipts VALUES(?,?,?,?,?,?)",(seq,frame_hash,frame["scheduled_ms"],frame["observed_ms"],iso(self.clock()),captured))
        return {"seq":seq,"captures":captured,"total_captures":self.db.execute("SELECT count(*) FROM execution_learning_v1_signals").fetchone()[0],
                "policy_results":self.db.execute("SELECT count(*) FROM execution_learning_v1_outcomes").fetchone()[0],
                "max_delay_ms":self.db.execute("SELECT coalesce(max(capture_delay_ms),0) FROM execution_learning_v1_signals").fetchone()[0],
                "actual_paper_simulation":True,"orders":False,"vst":False}

def read_frame(c,seq):
    row=c.execute("SELECT raw,prev_hash,frame_hash FROM frames WHERE seq=?",(seq,)).fetchone()
    if not row:return None
    raw=unpack(row[0]);frame=json.loads(raw)
    require(frame["seq"]==seq and row[2]==sha(row[1]+":"+raw),"source frame hash mismatch")
    pairs=[]
    for e in frame["new_events"]:
        require(c.execute("SELECT seq,body FROM events WHERE id=?",(e["id"],)).fetchone()==(seq,encode(e)),
                "Market event projection mismatch")
        pairs.extend(c.execute("SELECT id,side FROM intents WHERE id=?",(e["id"],)).fetchall())
    return frame,row[1],row[2],pairs

def paper_resource_guard(path):
    resource_guard(path)
    # Yield first to the existing Market and VST workers; never run Paper
    # close to the 120 MiB host-wide minimum.
    require(memory_mib()>=140,"Paper memory reserve")

def run_live(source,destination):
    verify()
    source=Path(source).absolute();destination=Path(destination).absolute()
    require(source.is_file() and not source.is_symlink() and not destination.exists(),"invalid source/destination")
    paper_resource_guard(destination)
    require(memory_mib()>=170,"Paper startup reserve")
    with contextlib.closing(sqlite3.connect(source.as_uri()+"?mode=ro",uri=True,timeout=1,isolation_level=None)) as c:
        c.execute("PRAGMA query_only=ON");c.execute("PRAGMA cache_size=-1024")
        version,config=c.execute("SELECT version,config FROM meta").fetchone()
        cfg=json.loads(config)
        require(version==MARKET_VERSION and cfg["epoch"].startswith("shadow-public-live-") and cfg["ttl_ms"]==45000,
                "not verified public Market journal")
        require(not c.execute("SELECT 1 FROM gaps").fetchone(),"Market epoch sealed")
        last=c.execute("SELECT seq,frame_hash FROM frames ORDER BY seq DESC LIMIT 1").fetchone()
        require(last is not None,"Market source empty")
        latest=read_frame(c,last[0])
        require(0<=(utc()-instant(latest[0]["observed_ms"])).total_seconds()<15,"Market source stale")
        # Explicit prospective start, older untracked events remain stored and
        # must never become fictional Paper fills. No backfill is performed.
        start=utc()
        with PaperJournal(destination,cfg["epoch"],last[0],last[1],start) as j:
            print("PAPER_INTAKE_START "+json.dumps({"market_epoch":cfg["epoch"],"start_after_seq":last[0],
                   "started_at":iso(start),"orders":False,"no_backfill":True}),flush=True)
            try:
                while True:
                    paper_resource_guard(destination)
                    seq=j.last()[0]+1
                    require(not c.execute("SELECT 1 FROM gaps").fetchone(),"Market source sealed")
                    item=read_frame(c,seq)
                    if item is None:
                        prior=read_frame(c,seq-1)
                        require(prior and (utc()-instant(prior[0]["scheduled_ms"])).total_seconds()<30,
                                "Market source no longer advancing")
                        time.sleep(0.5);continue
                    summary=j.apply(*item)
                    print("PAPER_INTAKE_LIVE "+json.dumps(summary),flush=True)
            except BaseException as e:
                j.stop(type(e).__name__+":"+str(e)[:150])
                print("PAPER_INTAKE_STOP "+json.dumps({"last":j.last()[0],"reason":type(e).__name__,
                      "orders":False,"production_ready":False}),flush=True)
                raise

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--market-source",required=True)
    p.add_argument("--new-file",required=True)
    args=p.parse_args()
    run_live(args.market_source,args.new_file)
