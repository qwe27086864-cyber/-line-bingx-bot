"""Continuous public-only Market research input, independent of order handling.

The previous verified 12-market bounded scanner and original TTL are preserved.
This solely captures new Market observations and draft Paper intents, NOT actual
Paper results, VST executions, full-market production or core promotion.
SQLite persists the complete scanner input tape and ordered checkpoint; missing
frames seal the explicitly separate epoch. No production DB or private API.
"""
import argparse
import contextlib
from collections import deque
import itertools
import fcntl
import hashlib
import json
import os
from pathlib import Path
import shutil
import sqlite3
import time
import uuid
import zlib

from rebuild.journal import Contract, MARKETS, MAX_BYTES, ZERO, Rejected, encode, require, sha, transition
from rebuild.market_adapter import MarketAdapter
from rebuild.public_quote_safe import SafeTape
from rebuild.source_guard import PINNED, verify

ALLOWED={"/openApi/swap/v2/quote/contracts","/openApi/swap/v2/quote/ticker",
         "/openApi/swap/v3/quote/klines","/openApi/swap/v2/quote/depth",
         "/openApi/swap/v2/quote/openInterest","/openApi/swap/v2/quote/premiumIndex"}
VERSION="PUBLIC_MARKET_INTAKE_SQLITE_V1"
FRAME_BUDGET=40
BLOCK_FRAMES=1320
BLOCK_REQUESTS=12000
MAX_FILE=2*1024**3

def memory_mib():
    with open("/proc/meminfo") as f:
        return int(next(x.split()[1] for x in f if x.startswith("MemAvailable:")))//1024

def resource_guard(path):
    require(memory_mib()>=120,"memory guard")
    require(shutil.disk_usage(path.parent).free>=3*1024**3,"disk guard")
    require(not path.exists() or path.stat().st_size<MAX_FILE,"capture size guard")

def source_digest():
    # Actual exact pinned source bytes, identical to previous source guard.
    return hashlib.sha256(encode({p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
                                  for p in PINNED}).encode()).hexdigest()

def unpack(blob):
    d=zlib.decompressobj()
    out=d.decompress(blob,MAX_BYTES+1)
    require(len(out)<=MAX_BYTES and d.eof and not d.unused_data and not d.unconsumed_tail,
            "invalid compressed checkpoint")
    return out.decode("utf-8")

class SQLiteJournal:
    def __init__(self,path,contract,*,create=False):
        self.path=Path(path).absolute();self.contract=contract
        require(not self.path.is_symlink() and self.path.parent.is_dir(),"invalid isolated destination")
        if create:
            fd=os.open(self.path,os.O_CREAT|os.O_EXCL|os.O_WRONLY,0o600);os.close(fd)
        require(self.path.is_file(),"isolated file missing")
        self.fd=os.open(self.path,os.O_RDWR|os.O_NOFOLLOW)
        try:
            fcntl.flock(self.fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
            self.c=sqlite3.connect(self.path.as_uri()+"?mode=rw",uri=True,timeout=2,isolation_level=None)
            self.c.execute("PRAGMA foreign_keys=ON")
            self.c.execute("PRAGMA synchronous=FULL")
            self.c.execute("PRAGMA cache_size=-2048")
            if create:
                self.c.executescript("""BEGIN IMMEDIATE;
                CREATE TABLE meta(version TEXT PRIMARY KEY, config TEXT NOT NULL);
                CREATE TABLE frames(seq INTEGER PRIMARY KEY,raw BLOB NOT NULL,prev_hash TEXT NOT NULL,frame_hash TEXT NOT NULL UNIQUE);
                CREATE TABLE events(id TEXT PRIMARY KEY,seq INTEGER NOT NULL REFERENCES frames(seq),body TEXT NOT NULL);
                CREATE TABLE outcomes(id TEXT PRIMARY KEY REFERENCES events(id),seq INTEGER NOT NULL REFERENCES frames(seq),body TEXT NOT NULL);
                CREATE TABLE intents(id TEXT REFERENCES events(id),side TEXT CHECK(side IN ('LONG','SHORT')),delay INTEGER CHECK(delay>=0),PRIMARY KEY(id,side));
                CREATE TABLE gaps(seq INTEGER PRIMARY KEY,reason TEXT NOT NULL);
                COMMIT;""")
                self.c.execute("INSERT INTO meta VALUES(?,?)",(VERSION,encode(vars(contract))))
            require(self.c.execute("SELECT version,config FROM meta").fetchall()==[(VERSION,encode(vars(contract)))],
                    "journal version or epoch conflict")
        except BaseException:
            if hasattr(self,"c"):self.c.close()
            os.close(self.fd);raise
    def __enter__(self):return self
    def __exit__(self,*a):self.close()
    def close(self):
        self.c.close()
        os.close(self.fd)
    @contextlib.contextmanager
    def transaction(self):
        self.c.execute("BEGIN IMMEDIATE")
        try:
            yield
            self.c.execute("COMMIT")
        except BaseException:
            self.c.execute("ROLLBACK")
            raise
    def _last(self):
        return self.c.execute("SELECT seq,raw,frame_hash FROM frames ORDER BY seq DESC LIMIT 1").fetchone()
    def record_gap(self,seq,reason):
        require(type(seq) is int and seq>0 and isinstance(reason,str) and 0<len(reason)<=240,"gap identity")
        with self.transaction():
            last=self._last()
            require(seq==(last[0]+1 if last else 1),"gap not next frame")
            self.c.execute("INSERT INTO gaps VALUES(?,?) ON CONFLICT DO NOTHING",(seq,reason))
            require(self.c.execute("SELECT seq,reason FROM gaps").fetchall()==[(seq,reason)],"gap conflict")
    def commit_frame(self,frame):
        raw=encode(frame);seq=frame["seq"]
        require(type(seq) is int and seq>=1,"frame identity")
        with self.transaction():
            past=self.c.execute("SELECT raw,frame_hash FROM frames WHERE seq=?",(seq,)).fetchone()
            if past:
                require(unpack(past[0])==raw,"changed frame retry")
                return past[1]
            require(self.c.execute("SELECT 1 FROM gaps").fetchone() is None,"sealed epoch")
            last=self._last()
            previous=json.loads(unpack(last[1])) if last else None
            intents=transition(self.contract,previous,frame)
            prev=last[2] if last else ZERO;digest=sha(prev+":"+raw)
            self.c.execute("INSERT INTO frames VALUES(?,?,?,?)",(seq,zlib.compress(raw.encode(),3),prev,digest))
            for e in frame["new_events"]:
                self.c.execute("INSERT INTO events VALUES(?,?,?)",(e["id"],seq,encode(e)))
            for e in frame["finalized"]:
                self.c.execute("INSERT INTO outcomes VALUES(?,?,?)",(e["id"],seq,encode(e)))
            self.c.executemany("INSERT INTO intents VALUES(?,?,?)",intents)
            return digest
    def recover(self):
        # Full ordered verification and indexed projections, no large Python list.
        prev=None;prior=ZERO;ev=out=pair=0
        with self.transaction():
            for seq,blob,h0,h in self.c.execute("SELECT seq,raw,prev_hash,frame_hash FROM frames ORDER BY seq"):
                raw=unpack(blob);f=json.loads(raw)
                require(seq==f["seq"] and h0==prior and h==sha(h0+":"+raw),"corrupt frame chain")
                intents=transition(self.contract,prev,f)
                for t,key in (("events","new_events"),("outcomes","finalized")):
                    for e in f[key]:
                        require(self.c.execute("SELECT seq,body FROM "+t+" WHERE id=?",(e["id"],)).fetchone()
                                ==(seq,encode(e)),"projection mismatch")
                for eid,side,delay in intents:
                    require(self.c.execute("SELECT delay FROM intents WHERE id=? AND side=?",(eid,side)).fetchone()==(delay,),
                            "Paper intent projection mismatch")
                ev+=len(f["new_events"]);out+=len(f["finalized"]);pair+=len(intents);prev=f;prior=h
            for table,n in (("events",ev),("outcomes",out),("intents",pair)):
                require(self.c.execute("SELECT count(*) FROM "+table).fetchone()==(n,),"extra projection")
            gaps=self.c.execute("SELECT seq,reason FROM gaps").fetchall()
            require(len(gaps)<=1 and (not gaps or gaps[0][0]==(prev["seq"]+1 if prev else 1)),"invalid gap")
            return {"frame":prev,"frame_hash":prior,"gap":gaps[0] if gaps else None,
                    "events":ev,"outcomes":out,"paired_intents":pair,"production_ready":False}

def restrict_public(path,obj):
    if not path.endswith(("/ticker","/contracts")):return obj
    data=obj["data"]
    if isinstance(data,list):
        selected=[x for x in data if isinstance(x,dict) and x.get("symbol") in MARKETS]
        result={**obj,"data":selected}
    elif isinstance(data,dict):
        keys=[k for k in ("list","data","symbols","contracts","tickers") if isinstance(data.get(k),list)]
        require(len(keys)==1,"ambiguous public universe")
        k=keys[0];selected=[x for x in data[k] if isinstance(x,dict) and x.get("symbol") in MARKETS]
        result={**obj,"data":{**data,k:selected}}
    else:raise Rejected("invalid public universe")
    require(len(selected)==len(MARKETS) and {x["symbol"] for x in selected}==set(MARKETS),"incomplete public universe")
    return result

class RollingBudget:
    """At most the approved 12000 requests in any 1320 consecutive frames."""
    def __init__(self,span=BLOCK_FRAMES,limit=BLOCK_REQUESTS):
        require(type(span) is int and span>=2 and type(limit) is int and limit>0,"invalid rolling budget")
        self.used=deque(maxlen=span-1);self.limit=limit
    def remaining(self):return self.limit-sum(self.used)
    def commit(self,n):
        require(type(n) is int and 0<=n<=self.remaining(),"rolling budget exceeded")
        self.used.append(n)

def run_live(path,frames):
    verify()
    # Start a separate dataset; no restart that fabricates missing frames.
    require(type(frames) is int and 0<=frames<=BLOCK_FRAMES,"bounded batch or continuous live epoch")
    path=Path(path).absolute()
    resource_guard(path)
    c=Contract("shadow-public-live-"+uuid.uuid4().hex,source_digest(),45000)
    with SQLiteJournal(path,c,create=True) as j:
        a=MarketAdapter(j,"public_bingx","public_12_bounded",stdlib_only=True)
        tape=SafeTape(ALLOWED,MARKETS,15,BLOCK_REQUESTS,FRAME_BUDGET,Rejected)
        mono=time.monotonic();wall=time.time_ns()//1000000
        budget=RollingBudget()
        print("MARKET_INTAKE_START "+json.dumps({"epoch":c.epoch,"continuous":frames==0,
              "markets":len(MARKETS),"frame_seconds":15,"orders":False,"actual_paper":False}),flush=True)
        seqs=itertools.count(1) if frames==0 else range(1,frames+1)
        for seq in seqs:
            target=mono+(seq-1)*15
            try:
                resource_guard(path)
                remaining=target-time.monotonic()
                if remaining>0:time.sleep(remaining)
                tape.reset(deadline=target+15)
                before=tape.requests
                tape.total_budget=before+budget.remaining()
                def fetch(route,params):
                    response,lat=tape(route,params or None)
                    return restrict_public(route,response),lat
                fetch("/openApi/swap/v2/quote/ticker",{})
                observed=time.time_ns()//1000000
                f=a.step_public(seq,wall+(seq-1)*15000,observed,fetch)
                require(time.monotonic()<target+15,"frame completion deadline exceeded")
                require(tape.errors==0,"public quote error")
                budget.commit(tape.requests-before)
                print("MARKET_INTAKE_LIVE "+json.dumps({"seq":seq,"markets":len(f["quotes"]),
                      "active":len(f["active"]),"events":len(f["new_events"]),"outcomes":len(f["finalized"]),
                      "capture_ms":f["capture_ms"]-f["observed_ms"],"requests":tape.requests,
                      "recovered":tape.recovered,"actual_paper":False,"orders":False}),flush=True)
            except BaseException as e:
                last=j._last()
                if not j.c.execute("SELECT 1 FROM gaps").fetchone():
                    j.record_gap((last[0]+1 if last else 1),"capture stopped: "+type(e).__name__)
                print("MARKET_INTAKE_STOP "+json.dumps({"seq":seq,"reason":type(e).__name__,
                      "orders":False,"production_ready":False}),flush=True)
                raise
        summary=j.recover()
        print("MARKET_INTAKE_BATCH_OK "+json.dumps({k:v for k,v in summary.items() if k!="frame"}),flush=True)
        # A planned stop is not seamless continuation.
        j.record_gap(frames+1,"bounded capture ended; no continuous source beyond this point")
    return 0

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--new-file",required=True)
    p.add_argument("--frames",required=True,type=int,help="0 keeps collecting while all resource/input guards hold")
    args=p.parse_args()
    run_live(args.new_file,args.frames)
