"""Isolated all-or-nothing Paper-to-VST reservation fence.

The expected matrix is supplied by an independently captured, pinned original
router; this module does not pick cores or make trading decisions. It checks
completeness against the journal's own Paper pairs and a pinned core inventory.
A reservation is not an order or fill. No production connectivity.
"""
import json
import re
from rebuild.journal import Journal, encode, sha, require, integer, transition

def ident(v):
    return type(v) is str and 0 < len(v) <= 240

def digest(v):
    return type(v) is str and re.fullmatch(r"[0-9a-f]{64}", v) is not None

def validate(contract, previous, frame, inventory, decisions, reservations):
    pairs = {(eid, side): delay for eid, side, delay in transition(contract, previous, frame)}
    events = {e["id"]: e for e in frame["new_events"]}
    require(type(inventory) is dict and inventory and all(ident(k) and digest(v) for k,v in inventory.items()),
            "explicit pinned core inventory")
    require(type(decisions) is list and type(reservations) is list, "explicit routing inputs")
    expected = {(eid, side, core) for eid,side in pairs for core in inventory}
    got, eligible = set(), {}
    for d in decisions:
        require(type(d) is dict and set(d)=={"event_id","side","core_id","core_revision","eligible","decision_evidence"},
                "invalid independent route decision")
        key = (d["event_id"],d["side"],d["core_id"])
        require(all(ident(x) for x in key) and key in expected and key not in got,
                "duplicate, foreign or unaccounted route decision")
        require(d["core_revision"]==inventory[key[2]] and type(d["eligible"]) is bool
                and digest(d["decision_evidence"]), "unproved router revision/decision")
        got.add(key)
        if d["eligible"]:
            eligible[key] = d
    require(got==expected, "missing Paper/core decision: not zero coverage")
    seen, signals, clients, projection = set(), set(), set(), []
    for r in reservations:
        require(type(r) is dict and set(r)=={"event_id","side","core_id","core_revision","signal_id","client_id","eligible_ms"},
                "invalid reservation")
        k=(r["event_id"],r["side"],r["core_id"])
        require(all(ident(x) for x in k) and k in eligible and k not in seen, "unexpected or duplicate reservation")
        require(r["core_revision"]==inventory[k[2]] and ident(r["signal_id"]) and ident(r["client_id"])
                and r["signal_id"] not in signals and r["client_id"] not in clients, "reservation identity conflict")
        e=events[k[0]]
        ts=r["eligible_ms"]
        require(integer(ts) and frame["capture_ms"] <= ts < frame["scheduled_ms"]+contract.frame_ms
                and e["decision_ms"]+pairs[k[:2]]<=ts<=e["decision_ms"]+contract.ttl_ms,
                "expired or out-of-frame reservation; no resend")
        seen.add(k); signals.add(r["signal_id"]); clients.add(r["client_id"])
        projection.append({**r,"symbol":e["symbol"],"orders":False})
    require(seen==set(eligible), "missing eligible VST reservation")
    return sorted(projection,key=lambda r:r["signal_id"])


class RoutedJournal(Journal):
    """Separate shadow journal contract; never use this to migrate live data."""
    def __init__(self, contract, core_inventory, router_digest, schema=None):
        require(digest(router_digest), "pinned router fingerprint required")
        require(type(core_inventory) is dict and core_inventory and
                all(ident(k) and digest(v) for k,v in core_inventory.items()), "pinned inventory required")
        self.inventory=dict(core_inventory)
        self.router_digest=router_digest
        super().__init__(contract,schema)
        try:
            with self.c.transaction():
                self._lock()
                self._write_once("routing_config","v1",{"inventory":self.inventory,"router_digest":router_digest})
                # No implicit migration of an already-populated legacy journal.
                require(self.c.execute("""
                    SELECT 1 FROM frames f LEFT JOIN evidence e
                    ON e.kind='routing_receipt' AND e.evidence_id=f.seq::text
                    WHERE e.evidence_id IS NULL LIMIT 1""").fetchone() is None,
                    "unsealed existing frame; no migration/replay")
        except BaseException:
            self.close()
            raise

    def commit_frame(self, frame):
        raise ValueError("use complete routing batch, no unsealed frame")

    def record_vst_intent(self, *args, **kwargs):
        raise ValueError("use complete routing batch, no separate reservation")

    def _projection_for_frame(self, seq):
        return sorted([json.loads(v) for (v,) in self.c.execute("""
            SELECT s.content FROM shadow_vst_intents s JOIN events e ON s.event_id=e.id
            WHERE e.created_seq=%s""",(seq,))], key=lambda r:r["signal_id"])

    def _receipt(self, frame, decisions, projection):
        return {"seq":frame["seq"],"frame_digest":sha(encode(frame)),
                "router_digest":self.router_digest,"inventory":self.inventory,
                "decisions":sorted(decisions,key=lambda d:(d["event_id"],d["side"],d["core_id"])),
                "reservations":projection,"orders":False}

    def commit_routed_frame(self, frame, decisions, reservations):
        seq=frame.get("seq")
        require(integer(seq) and seq>=1,"frame sequence")
        with self.c.transaction():
            self._lock()
            prior=self.c.execute("SELECT content FROM frames WHERE seq=%s",(seq-1,)).fetchone()
            previous=json.loads(prior[0]) if prior else None
            projection=validate(self.contract,previous,frame,self.inventory,decisions,reservations)
            receipt=self._receipt(frame,decisions,projection)
            existing=self.c.execute("SELECT content FROM evidence WHERE kind='routing_receipt' AND evidence_id=%s",(str(seq),)).fetchone()
            frame_exists=self.c.execute("SELECT 1 FROM frames WHERE seq=%s",(seq,)).fetchone() is not None
            require(frame_exists==bool(existing),"unsealed frame or orphan receipt; no replay")
            if existing:
                require(existing==(encode(receipt),),"routing retry changed immutable receipt")
                require(self._projection_for_frame(seq)==projection,"routing retry projection mismatch")
                return Journal.commit_frame(self,frame)
            # Frame, both Paper sides, every eligible reservation and receipt
            # commit in ONE transaction; savepoints are not independently durable.
            h=Journal.commit_frame(self,frame)
            for r in projection:
                Journal.record_vst_intent(self,r["signal_id"],r["event_id"],r["side"],
                                          r["core_id"],r["core_revision"],r["client_id"],r["eligible_ms"])
            require(self._projection_for_frame(seq)==projection,"routing projection mismatch")
            self._write_once("routing_receipt",str(seq),receipt)
            return h

    def recover(self):
        with self.c.transaction():
            self._lock()
            result=Journal.recover(self)
            previous=None; signals=set(); total=0
            records=self.c.execute("SELECT seq,content FROM frames ORDER BY seq")
            receipts={k:json.loads(v) for k,v in self.c.execute("SELECT evidence_id,content FROM evidence WHERE kind='routing_receipt'")}
            for seq,raw in records:
                f=json.loads(raw); r=receipts.pop(str(seq),None)
                require(r is not None,"missing routing receipt")
                require(r["router_digest"]==self.router_digest and r["inventory"]==self.inventory,"routing manifest revision changed")
                reservations=[{k:v for k,v in x.items() if k not in ("symbol","orders")} for x in r["reservations"]]
                projection=validate(self.contract,previous,f,self.inventory,r["decisions"],reservations)
                require(r==self._receipt(f,r["decisions"],projection),"routing receipt content mismatch")
                require(projection==self._projection_for_frame(seq),"missing or altered reservation projection")
                rs={x["signal_id"] for x in projection}
                require(not (signals & rs),"reused VST signal identity")
                signals.update(rs); total+=len(projection); previous=f
            require(not receipts,"orphan routing receipt")
            require(total==self.c.execute("SELECT count(*) FROM shadow_vst_intents").fetchone()[0],"unaccounted reservation")
            return {**result,"shadow_reservations":total,"orders":False,"actual_execution_verified":False}
