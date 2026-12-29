"""Exact cooperative recorder checkpoint. No legacy state reconstruction.

The writer must hold MARKET_LOCK on this connection. A drain seals the entire
active set and scanner state transactionally; a restart consumes it once.
A killed writer's RUNNING marker cannot masquerade as a clean drain.
"""
import hashlib
import json
import math
import random
import time
import zlib
from collections import deque
from handoff_safety import HandoffAbort, RestoreRejected, restore_checkpoint

TABLE = "market_handoff_checkpoint_v2"
CREATE = """CREATE TABLE IF NOT EXISTS market_handoff_checkpoint_v2(
    singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
    generation bigint NOT NULL CHECK(generation>0),
    phase text NOT NULL CHECK(phase IN ('DRAINED','RUNNING')),
    sealed_at double precision NOT NULL,
    content bytea NOT NULL,
    sha256 text NOT NULL)"""
MAX_RAW = 64 * 1024 * 1024

def canonical(obj):
    return json.dumps(obj,sort_keys=True,ensure_ascii=False,allow_nan=False,separators=(",",":")).encode()

def digest(obj):
    return hashlib.sha256(canonical(obj)).hexdigest()

def _tuple(obj):
    return tuple(_tuple(x) for x in obj) if isinstance(obj,list) else obj

def capture_runtime(ns):
    return {
        "H":{s:list(h) for s,h in ns["H"].items()},
        "LAST":ns["LAST"], "LAST_WICK_BAR":ns["LAST_WICK_BAR"],
        "PAT":ns["PAT"], "REC":list(ns["REC"]),"FIN":list(ns["FIN"]),"CTRL":list(ns["CTRL"]),
        "FOLLOW_CACHE":[[list(k),v] for k,v in ns["FOLLOW_CACHE"].items()],
        "CONTRACTS":ns["CONTRACTS"],"LAST_CONTRACT":ns["LAST_CONTRACT"],"ROT":ns["ROT"],
        "lastscan":ns["lastscan"],"last_tick":ns["last_tick"],
        "rng":random.getstate(),
        "counters":{k:ns["STATE"][k] for k in ("ticks","events","controls","final","wick_symbols_scanned")},
    }

def restore_runtime(ns, data):
    # Existing defaultdict factories, deque capacities, and service identity are retained.
    if set(data) != {"H","LAST","LAST_WICK_BAR","PAT","REC","FIN","CTRL","FOLLOW_CACHE",
                     "CONTRACTS","LAST_CONTRACT","ROT","lastscan","last_tick","rng","counters"}:
        raise HandoffAbort("checkpoint runtime format mismatch")
    ns["H"].clear()
    for s,h in data["H"].items():
        if len(h)>320:raise HandoffAbort("history capacity mismatch")
        ns["H"][s].extend(tuple(x) for x in h)
    for k in ("LAST","LAST_WICK_BAR","PAT"):
        ns[k].clear();ns[k].update(data[k])
    for k in ("REC","FIN","CTRL"):
        if len(data[k])>ns[k].maxlen:raise HandoffAbort("ring capacity mismatch")
        ns[k].clear();ns[k].extend(data[k])
    ns["FOLLOW_CACHE"].clear()
    ns["FOLLOW_CACHE"].update((tuple(k),v) for k,v in data["FOLLOW_CACHE"])
    for k in ("CONTRACTS","LAST_CONTRACT","ROT","lastscan","last_tick"):
        ns[k]=data[k]
    if set(data["counters"])!={"ticks","events","controls","final","wick_symbols_scanned"}:
        raise HandoffAbort("counter format mismatch")
    ns["STATE"].update(data["counters"])
    random.setstate(_tuple(data["rng"]))

def _rows(conn, ids):
    return {event_id:payload for event_id,payload in conn.execute(
        "SELECT event_id,payload FROM market_research_v8_events WHERE NOT finalized AND event_id=ANY(%s::text[])",
        (list(ids),)).fetchall()}

def _recent_ids(conn):
    return {r[0] for r in conn.execute(
        "SELECT event_id FROM market_research_v8_events WHERE NOT finalized AND updated_at>now()-interval '5 hours'").fetchall()}

def _encode(body):
    raw=canonical(body)
    if len(raw)>MAX_RAW:raise HandoffAbort("snapshot exceeds bounded size")
    return zlib.compress(raw,3),hashlib.sha256(raw).hexdigest()

def _decode(content, expected):
    d=zlib.decompressobj()
    raw=d.decompress(bytes(content),MAX_RAW+1)
    if len(raw)>MAX_RAW or not d.eof or d.unused_data or d.unconsumed_tail:
        raise HandoffAbort("invalid bounded checkpoint")
    if hashlib.sha256(raw).hexdigest()!=expected:
        raise HandoffAbort("checkpoint checksum mismatch")
    return json.loads(raw)

def seal_drain(conn, active, runtime, save):
    """Only invoke from the actual stopped capture loop, not from a count or SQL reconstruction.

    Writes to existing active rows and the manifest commit together. A prior
    RUNNING marker is mandatory after the first independently proved export.
    """
    with conn.transaction():
        conn.execute(CREATE)
        prev=conn.execute(f"SELECT generation,phase FROM {TABLE} WHERE singleton FOR UPDATE").fetchone()
        if prev and prev[1]!="RUNNING":raise HandoffAbort("previous seal has not been consumed")
        for event_id,e in active.items():
            if event_id!=e.get("id"):raise HandoffAbort("active identity mismatch")
            save(e)
        rows=_rows(conn,active)
        if set(rows)!=set(active) or any(rows[k]!=active[k] for k in active):
            raise HandoffAbort("durable active payload mismatch")
        if _recent_ids(conn)-set(active):
            raise HandoffAbort("unreconciled recent durable active IDs")
        sealed_at=time.time()
        # Hash the exact DB representations (JSONB may normalize numeric spellings).
        # The real recorder iterates ACTIVE in insertion order and follow_ctx()
        # clears its one-key cache when the next symbol differs. Mapping
        # equality is insufficient; database rows and sorted-key JSON can
        # reorder existing events and change the next cache/result.
        body={"version":3,"active":{k:digest(v) for k,v in rows.items()},
              "active_order":list(active),"runtime":runtime}
        data,sha=_encode(body)
        generation=(prev[0]+1) if prev else 1
        conn.execute(f"""INSERT INTO {TABLE}(singleton,generation,phase,sealed_at,content,sha256)
             VALUES(true,%s,'DRAINED',%s,%s,%s)
             ON CONFLICT(singleton) DO UPDATE SET generation=excluded.generation,
             phase=excluded.phase,sealed_at=excluded.sealed_at,content=excluded.content,sha256=excluded.sha256""",
             (generation,sealed_at,data,sha))
    return generation

def consume_drain(conn, ns, tick, now=None):
    """Fail closed if missing, dirty, modified, stale, or ambiguous.
    No startup from a manually asserted or reconstructed legacy drain.
    """
    with conn.transaction():
        if conn.execute("SELECT to_regclass(%s)",(TABLE,)).fetchone()[0] is None:
            raise HandoffAbort("no cooperative legacy checkpoint; first migration blocked")
        row=conn.execute(f"SELECT generation,phase,sealed_at,content,sha256 FROM {TABLE} WHERE singleton FOR UPDATE").fetchone()
        if not row or row[1]!="DRAINED":
            raise HandoffAbort("no unused clean checkpoint")
        generation,_,sealed_at,content,sha=row
        body=_decode(content,sha)
        if body.get("version")!=3 or set(body)!={"version","active","active_order","runtime"}:
            raise HandoffAbort("checkpoint version mismatch")
        now=time.time() if now is None else now
        last_tick=body["runtime"]["last_tick"]
        # A checkpoint is not a quote stream. Never claim continuity across a
        # missed normal sampling interval, or manufacture a missed horizon.
        if not math.isfinite(last_tick) or not last_tick<=sealed_at<=now or now-last_tick>tick:
            raise HandoffAbort("market quote continuity unproved")
        hashes=body["active"]
        order=body["active_order"]
        if (not isinstance(hashes,dict) or not isinstance(order,list) or
            any(not isinstance(k,str) for k in order) or
            len(order)!=len(hashes) or set(order)!=set(hashes)):
            raise HandoffAbort("checkpoint active processing order invalid")
        if ns["ACTIVE"]:
            raise HandoffAbort("restore target not empty")
        rows=_rows(conn,hashes)
        if set(rows)!=set(hashes) or any(digest(rows[k])!=hashes[k] for k in rows):
            raise HandoffAbort("active ID or content changed after drain")
        if _recent_ids(conn)-set(rows):
            raise HandoffAbort("new unreconciled active rows")
        restored={}
        for k in order:
            e=rows[k]
            try:
                checked=restore_checkpoint(k,e,now,tick)
            except RestoreRejected as ex:
                raise HandoffAbort("checkpoint horizon invalid: "+str(ex)) from ex
            if checked!=e:raise HandoffAbort("cooperative cursor mismatch")
            restored[k]=checked
        restore_runtime(ns,body["runtime"])
        ns["ACTIVE"].update(restored)
        # REC and CTRL were shallow copies of the original ACTIVE entries.
        # Reconnect matching mutable fields after serialization so subsequent
        # observations continue updating the same diagnostic ring values.
        for ring in ("REC","CTRL"):
            for row in ns[ring]:
                event=restored.get(row.get("id"))
                if event:
                    for key,value in list(row.items()):
                        if isinstance(value,(dict,list)) and key in event and value==event[key]:
                            row[key]=event[key]
        cur=conn.execute(f"UPDATE {TABLE} SET phase='RUNNING' WHERE singleton AND generation=%s AND phase='DRAINED'",(generation,))
        if cur.rowcount!=1:raise HandoffAbort("checkpoint ownership changed")
    return generation
