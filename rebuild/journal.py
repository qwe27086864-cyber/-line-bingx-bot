"""Append-only shadow journal for the parallel rebuild.

This is a disposable PostgreSQL-only foundation, not a production writer.
The caller supplies exact scanner state and observed quotes, never historical
reconstruction. Paper intents are not executions and accounting is evidence only.
"""
import hashlib
import json
import re
import uuid
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from accounting_split_fill_v3 import prove_split, HOST
from vst_ack_native_id import capture as capture_native_ack

MARKETS = ("BTC-USDT","ETH-USDT","SOL-USDT","XRP-USDT","DOGE-USDT","ADA-USDT",
           "AVAX-USDT","LINK-USDT","LTC-USDT","BCH-USDT","DOT-USDT","SUI-USDT")
DSN = "host=127.0.0.1 port=55438 dbname=vst_rebuild_test user=rebuild_test_admin connect_timeout=3"
ZERO = "0"*64
MAX_BYTES = 32*1024*1024

class Rejected(ValueError):
    pass

def require(ok, message):
    if not ok:
        raise Rejected(message)

def encode(value):
    try:
        raw=json.dumps(value, sort_keys=True, allow_nan=False, ensure_ascii=False,
                       separators=(",",":"))
    except (TypeError, ValueError) as e:
        raise Rejected("noncanonical content") from e
    require(len(raw.encode())<=MAX_BYTES,"state exceeds bound")
    return raw

def sha(raw):
    return hashlib.sha256(raw.encode()).hexdigest()

def number(value):
    try:
        d=Decimal(str(value))
        require(d.is_finite() and d>0,"invalid quote")
        return d
    except (InvalidOperation,ValueError) as e:
        raise Rejected("invalid quote") from e

def integer(value):
    return type(value) is int

@dataclass(frozen=True)
class Contract:
    epoch: str
    source_digest: str
    ttl_ms: int
    frame_ms: int=15000
    def __post_init__(self):
        require(bool(re.fullmatch(r"shadow-[a-z0-9-]{1,50}",self.epoch)),"isolated epoch required")
        require(bool(re.fullmatch(r"[0-9a-f]{64}",self.source_digest)),"algorithm digest required")
        require(integer(self.ttl_ms) and 0<self.ttl_ms<=45000,"TTL must not exceed pinned default")
        require(self.frame_ms==15000,"original frame interval required")

def event_id(e):
    require(isinstance(e,dict),"event must be object")
    v=e.get("id")
    require(isinstance(v,str) and 0<len(v)<=240,"invalid event identity")
    require(e.get("symbol") in MARKETS,"event outside market universe")
    require(integer(e.get("decision_ms")) and e["decision_ms"]>=0,"explicit event decision timestamp required")
    return v

def index_events(events):
    require(isinstance(events,list),"ordered event list required")
    out={}
    for e in events:
        eid=event_id(e)
        require(eid not in out,"duplicate event ID")
        out[eid]=e
    return out

def check_quotes(quotes, scheduled_ms, observed_ms, contract):
    require(integer(scheduled_ms) and integer(observed_ms) and
            0<=observed_ms-scheduled_ms<contract.frame_ms,"quote outside original frame")
    require(isinstance(quotes,dict) and set(quotes)==set(MARKETS),"all twelve markets are required")
    for s,v in quotes.items():
        require(isinstance(v,dict) and set(v)=={"last","bid","ask","observed_ms"},"exact quote fields required")
        require(integer(v["observed_ms"]) and scheduled_ms<=v["observed_ms"]<=observed_ms,"stale or future quote")
        last,bid,ask=map(number,(v["last"],v["bid"],v["ask"]))
        require(bid<=ask,"crossed quote")

def transition(contract, previous, frame):
    """Validate one complete immutable handoff from a pinned scanner.
    Never fills a missing frame or missing event; exact ordered active state retained.
    """
    require(set(frame)=={"seq","scheduled_ms","observed_ms","quotes","active","runtime","new_events","finalized","capture_ms"},"invalid frame format")
    seq,scheduled,observed,captured=(frame[k] for k in ("seq","scheduled_ms","observed_ms","capture_ms"))
    require(integer(seq) and seq>=1,"sequence")
    check_quotes(frame["quotes"],scheduled,observed,contract)
    require(integer(captured) and observed<=captured<scheduled+contract.frame_ms,"capture exceeded frame")
    require(isinstance(frame["runtime"],dict) and bool(frame["runtime"]),"complete scanner runtime object required")
    active,new,done=map(index_events,(frame["active"],frame["new_events"],frame["finalized"]))
    before=index_events(previous["active"]) if previous else {}
    if previous:
        require(seq==previous["seq"]+1 and scheduled==previous["scheduled_ms"]+contract.frame_ms
                and observed>previous["observed_ms"],"frame gap, order or clock regression")
    else:
        require(seq==1,"independent epoch must start at frame one")
    require(not(set(new)&set(before)) and not(set(done)&set(new)) and set(done)<=set(before),"event lifecycle conflict")
    require(set(active)==(set(before)|set(new))-set(done),"lost or unexpected active event")
    for eid,e in new.items():
        require(scheduled<=e["decision_ms"]<=observed and active[eid]==e,"new event content or time mismatch")
    for eid,e in (active|done).items():
        if eid in before:
            old=before[eid]
            require(all(e.get(k)==old.get(k) for k in ("id","symbol","decision_ms","event_type","pattern_key")),"event identity changed")
    intents=[]
    for eid,e in new.items():
        # Preserve the existing Paper generic eligibility filter. A shadow
        # intent only proves both sides were queued, not that Paper executed.
        if e.get("event_type")=="NORMAL_CONTROL" or len(str(e.get("pattern_key") or "").split("|"))<7:
            continue
        age=captured-e["decision_ms"]
        require(0<=age<=contract.ttl_ms,"signal expired; no late replay")
        for side in ("LONG","SHORT"):
            intents.append((eid,side,age))
    return intents

class Journal:
    """Loopback disposable DB only. No environment DSN or arbitrary connection."""
    def __init__(self, contract, schema=None):
        import psycopg
        from psycopg import sql
        self.contract=contract
        self.schema=schema or "rb_"+uuid.uuid4().hex
        require(bool(re.fullmatch(r"rb_[0-9a-f]{32}",self.schema)),"invalid disposable schema")
        self.c=psycopg.connect(DSN,autocommit=True)
        try:
            require(self.c.execute("SELECT host(inet_server_addr()),inet_server_port(),current_database(),current_user").fetchone()
                    ==("127.0.0.1",55438,"vst_rebuild_test","rebuild_test_admin"),"disposable DB identity mismatch")
            with self.c.transaction():
                self.c.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(self.schema)))
                self.c.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(self.schema)))
                self.c.execute("""CREATE TABLE IF NOT EXISTS contract(
                    singleton boolean PRIMARY KEY CHECK(singleton), config text NOT NULL)""")
                self.c.execute("""CREATE TABLE IF NOT EXISTS frames(
                    seq bigint PRIMARY KEY, content text NOT NULL, prev_hash text NOT NULL, frame_hash text NOT NULL UNIQUE)""")
                self.c.execute("""CREATE TABLE IF NOT EXISTS events(
                    id text PRIMARY KEY, created_seq bigint NOT NULL REFERENCES frames(seq), content text NOT NULL)""")
                self.c.execute("""CREATE TABLE IF NOT EXISTS outcomes(
                    id text PRIMARY KEY REFERENCES events(id), closed_seq bigint NOT NULL REFERENCES frames(seq), content text NOT NULL)""")
                self.c.execute("""CREATE TABLE IF NOT EXISTS paper_intents(
                    event_id text NOT NULL REFERENCES events(id), side text NOT NULL CHECK(side IN ('LONG','SHORT')),
                    capture_delay_ms bigint NOT NULL CHECK(capture_delay_ms>=0), PRIMARY KEY(event_id,side))""")
                self.c.execute("""CREATE TABLE IF NOT EXISTS shadow_vst_intents(
                    signal_id text PRIMARY KEY, event_id text NOT NULL, side text NOT NULL,
                    core_id text NOT NULL, client_id text NOT NULL UNIQUE, content text NOT NULL,
                    UNIQUE(event_id,side,core_id), FOREIGN KEY(event_id,side) REFERENCES paper_intents(event_id,side))""")
                self.c.execute("""CREATE TABLE IF NOT EXISTS evidence(
                    kind text NOT NULL, evidence_id text NOT NULL, content text NOT NULL, PRIMARY KEY(kind,evidence_id))""")
                self.c.execute("""CREATE TABLE IF NOT EXISTS gaps(
                    seq bigint PRIMARY KEY, reason text NOT NULL)""")
                config=encode(vars(contract))
                self.c.execute("INSERT INTO contract VALUES(true,%s) ON CONFLICT DO NOTHING",(config,))
                require(self.c.execute("SELECT config FROM contract WHERE singleton").fetchone()==(config,),"contract/epoch changed")
        except BaseException:
            self.c.close()
            raise
    def close(self):
        self.c.close()
    def _lock(self):
        self.c.execute("SELECT singleton FROM contract WHERE singleton FOR UPDATE")
    def _write_once(self,kind,eid,data):
        require(isinstance(eid,str) and 0<len(eid)<=240,"evidence ID")
        raw=encode(data)
        self.c.execute("INSERT INTO evidence VALUES(%s,%s,%s) ON CONFLICT DO NOTHING",(kind,eid,raw))
        require(self.c.execute("SELECT content FROM evidence WHERE kind=%s AND evidence_id=%s",(kind,eid)).fetchone()==(raw,),"immutable evidence conflict")
    def record_gap(self,seq,reason):
        require(integer(seq) and seq>0 and isinstance(reason,str) and 0<len(reason)<=240,"gap identity")
        with self.c.transaction():
            self._lock()
            latest=self.c.execute("SELECT COALESCE(max(seq),0) FROM frames").fetchone()[0]
            require(seq==latest+1,"gap must be next frame")
            self.c.execute("INSERT INTO gaps VALUES(%s,%s) ON CONFLICT DO NOTHING",(seq,reason))
            require(self.c.execute("SELECT reason FROM gaps WHERE seq=%s",(seq,)).fetchone()==(reason,),"gap conflict")
    def commit_frame(self,frame):
        raw=encode(frame)
        seq=frame.get("seq")
        require(integer(seq) and seq>=1,"sequence")
        with self.c.transaction():
            self._lock()
            existing=self.c.execute("SELECT content,frame_hash FROM frames WHERE seq=%s",(seq,)).fetchone()
            if existing:
                require(existing[0]==raw,"retry changed committed frame")
                return existing[1]
            require(self.c.execute("SELECT 1 FROM gaps LIMIT 1").fetchone() is None,"unresolved input gap; epoch sealed")
            previous=self.c.execute("SELECT content,frame_hash FROM frames ORDER BY seq DESC LIMIT 1").fetchone()
            prior=json.loads(previous[0]) if previous else None
            intents=transition(self.contract,prior,frame)
            prev_hash=previous[1] if previous else ZERO
            h=sha(prev_hash+":"+raw)
            self.c.execute("INSERT INTO frames VALUES(%s,%s,%s,%s)",(seq,raw,prev_hash,h))
            for event in frame["new_events"]:
                self.c.execute("INSERT INTO events VALUES(%s,%s,%s)",(event["id"],seq,encode(event)))
            for event in frame["finalized"]:
                self.c.execute("INSERT INTO outcomes VALUES(%s,%s,%s)",(event["id"],seq,encode(event)))
            for eid,side,delay in intents:
                self.c.execute("INSERT INTO paper_intents VALUES(%s,%s,%s)",(eid,side,delay))
            return h
    def recover(self):
        """Verify hash chain, event/pair projection and ready state from committed data."""
        with self.c.transaction():
            self._lock()
            previous=None; previous_hash=ZERO; expected_events={}; expected_outcomes={}; expected_intents=set()
            # Stream potentially large exact checkpoints rather than loading
            # the entire history into client memory.
            cursor=self.c.cursor(name="rebuild_recovery")
            cursor.itersize=8
            cursor.execute("SELECT seq,content,prev_hash,frame_hash FROM frames ORDER BY seq")
            for seq,raw,prior,h in cursor:
                require(prior==previous_hash and h==sha(prior+":"+raw),"invalid frame hash chain")
                f=json.loads(raw)
                require(seq==f["seq"],"frame identity mismatch")
                expected_intents.update(transition(self.contract,previous,f))
                for e in f["new_events"]:
                    require(e["id"] not in expected_events,"duplicate event in chain")
                    expected_events[e["id"]]=(seq,encode(e))
                for e in f["finalized"]:
                    require(e["id"] not in expected_outcomes,"duplicate outcome in chain")
                    expected_outcomes[e["id"]]=(seq,encode(e))
                previous,previous_hash=f,h
            cursor.close()
            require(expected_events=={i:(s,p) for i,s,p in self.c.execute("SELECT id,created_seq,content FROM events")},"event projection mismatch")
            require(expected_outcomes=={i:(s,p) for i,s,p in self.c.execute("SELECT id,closed_seq,content FROM outcomes")},"outcome projection mismatch")
            require(expected_intents==set(self.c.execute("SELECT event_id,side,capture_delay_ms FROM paper_intents")),"Paper pair projection mismatch")
            gap=self.c.execute("SELECT seq,reason FROM gaps ORDER BY seq LIMIT 1").fetchone()
            return {"frame":previous,"frame_hash":previous_hash,"gap":gap,
                    "events":len(expected_events),"paired_intents":len(expected_intents),
                    "outcomes":len(expected_outcomes),"production_ready":False}
    def record_learning_batch(self,batch_id,source_ids,outputs):
        """Append-only isolated output, not historical/trained model mutation."""
        require(isinstance(source_ids,list) and source_ids and len(set(source_ids))==len(source_ids),"explicit unique source IDs required")
        require(isinstance(outputs,dict) and bool(outputs),"complete output evidence required")
        with self.c.transaction():
            self._lock()
            found={r[0] for r in self.c.execute("SELECT id FROM outcomes WHERE id=ANY(%s)",(source_ids,))}
            require(found==set(source_ids),"unsettled or foreign batch inputs")
            # A batch ID is a replay identity, not authority to publish.
            self._write_once("shadow_learning",batch_id,{"source_digest":self.contract.source_digest,
                              "source_ids":sorted(source_ids),"outputs":outputs,"publish":False})
    def record_vst_intent(self,signal_id,event_id,side,core_id,core_revision,client_id,eligible_ms):
        """Durable shadow reservation only. No order submission or private API."""
        require(all(isinstance(x,str) and 0<len(x)<=240 for x in (signal_id,event_id,core_id,client_id)),
                "explicit core and signal identity required")
        require(side in ("LONG","SHORT") and isinstance(core_revision,str) and bool(re.fullmatch(r"[0-9a-f]{64}",core_revision)),
                "core revision or side invalid")
        require(integer(eligible_ms),"signal time")
        with self.c.transaction():
            self._lock()
            require(self.c.execute("SELECT 1 FROM gaps LIMIT 1").fetchone() is None,"unresolved input gap")
            latest=self.c.execute("SELECT content FROM frames ORDER BY seq DESC LIMIT 1").fetchone()
            require(latest is not None,"no committed frame")
            clock=json.loads(latest[0])
            require(clock["observed_ms"]<=eligible_ms<clock["scheduled_ms"]+self.contract.frame_ms,
                    "VST intent not in current committed frame")
            row=self.c.execute("SELECT e.content,p.capture_delay_ms FROM events e JOIN paper_intents p ON p.event_id=e.id WHERE e.id=%s AND p.side=%s",(event_id,side)).fetchone()
            require(row is not None,"no matching Paper intent")
            e=json.loads(row[0])
            require(e["decision_ms"]+row[1]<=eligible_ms<=e["decision_ms"]+self.contract.ttl_ms,"VST intent missed original TTL")
            content=encode({"signal_id":signal_id,"event_id":event_id,"symbol":e["symbol"],"side":side,
                            "core_id":core_id,"core_revision":core_revision,"client_id":client_id,
                            "eligible_ms":eligible_ms,"orders":False})
            self.c.execute("INSERT INTO shadow_vst_intents VALUES(%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING",(signal_id,event_id,side,core_id,client_id,content))
            require(self.c.execute("SELECT content FROM shadow_vst_intents WHERE signal_id=%s",(signal_id,)).fetchone()==(content,),
                    "conflicting or duplicate core intent identity")
    def record_native_ack(self,signal_id,request,response):
        """Shadow native ACK is only a locator, never a fill or execution."""
        proof=capture_native_ack(request,response)
        require(proof is not None,"native ACK identity unproved")
        with self.c.transaction():
            self._lock()
            row=self.c.execute("SELECT content FROM shadow_vst_intents WHERE signal_id=%s",(signal_id,)).fetchone()
            require(row is not None,"no corresponding shadow intent")
            intent=json.loads(row[0])
            require(request["clientOrderId"]==intent["client_id"] and request["symbol"]==intent["symbol"]
                    and request["positionSide"]==intent["side"] and request["side"]==("BUY" if intent["side"]=="LONG" else "SELL"),
                    "native ACK does not match original entry identity")
            self._write_once("shadow_native_ack",signal_id,{"locator":proof,"fill_verified":False,"orders":False})
    def record_accounting(self,trade_id,trade,history,legs):
        """Strict existing proof, append only; no account access or order submission."""
        require(str(trade.get("id"))==trade_id,"trade evidence identity mismatch")
        proof=prove_split(trade,history,legs,HOST,"VST")
        with self.c.transaction():
            self._lock()
            self._write_once("shadow_accounting",trade_id,{"trade":trade,"history":history,
                              "legs":legs,"proof":proof,"publish":False})
        return proof
