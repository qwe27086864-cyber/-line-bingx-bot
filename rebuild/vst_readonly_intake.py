"""Read-only prospective third-layer intake audit; never an execution or learning writer.

The existing Render feedback rows are provisional summaries, not exchange-native
order/fill evidence. Even a structurally matched new row cannot be admitted by
this program. Generic Paper policy outcomes must not be relabelled as Core.
No network, credentials, order actions, feedback-ledger writes, or backfill.
"""
import argparse
import hashlib
import json
import sqlite3
from collections import Counter
from contextlib import closing
from pathlib import Path
from rebuild.historical_archive import (canonical, epoch, need, snapshot_candidates,
                                        vst_proof)

VERSION = "VST_PROSPECTIVE_READONLY_INTAKE_V1"
MAX_SNAPSHOT_BYTES = 16 * 1024 * 1024
FIELDS = frozenset(("id", "candidate_id", "event_id", "side", "policy_id", "symbol",
                   "available_at", "status", "reason", "blocked_by", "pattern_key",
                   "signal_at", "closed_at", "net", "paper_net", "baseline_source",
                   "learning_source", "execution_status", "due", "candidate", "expected_rows"))


def load_snapshot(path):
    p = Path(path).absolute()
    need(p.is_file() and not p.is_symlink(), "invalid snapshot path")
    with p.open("rb") as f:
        raw = f.read(MAX_SNAPSHOT_BYTES + 1)
    need(0 < len(raw) <= MAX_SNAPSHOT_BYTES, "snapshot byte limit")
    rows = json.loads(raw)
    need(type(rows) is list and all(type(r) is dict and FIELDS <= r.keys() for r in rows),
         "incomplete feedback row contract")
    positions, _ = snapshot_candidates([], rows)
    need(all(type(r["status"]) is str and r["status"] for r in rows), "missing source status")
    return {r["id"]: r for r in rows}, positions, hashlib.sha256(raw).hexdigest()


def comparable(row):
    # expected_rows is a snapshot-level completeness field, not an event revision.
    return canonical({k:v for k,v in row.items() if k != "expected_rows"})


def ro(path):
    p = Path(path).absolute()
    need(p.is_file() and not p.is_symlink(), "invalid research journal")
    c = sqlite3.connect(p.as_uri()+"?mode=ro", uri=True, timeout=1)
    try:
        c.execute("PRAGMA query_only=ON")
        c.execute("PRAGMA cache_size=-512")
        c.execute("BEGIN")
        return c
    except BaseException:
        c.close()
        raise


def bind_journals(m, p):
    pv, pe, start, start_hash, started_at = p.execute(
        "SELECT version,source_epoch,start_seq,start_hash,started_at FROM meta").fetchone()
    mv, config = m.execute("SELECT version,config FROM meta").fetchone()
    cfg = json.loads(config)
    need(mv == "PUBLIC_MARKET_INTAKE_SQLITE_V1" and pv == "LIVE_PAPER_INTAKE_SQLITE_V1"
         and cfg.get("epoch") == pe and pe.startswith("shadow-public-live-")
         and cfg.get("ttl_ms") == 45000, "journal epoch/contract mismatch")
    need(type(start) is int and start > 0, "missing prospective boundary")
    need(m.execute("SELECT frame_hash FROM frames WHERE seq=?", (start,)).fetchone() == (start_hash,),
         "Paper start receipt not anchored to Market")
    need(m.execute("SELECT 1 FROM gaps LIMIT 1").fetchone() is None
         and p.execute("SELECT 1 FROM stopped LIMIT 1").fetchone() is None, "research epoch sealed")
    ml = m.execute("SELECT seq FROM frames ORDER BY seq DESC LIMIT 1").fetchone()[0]
    last = p.execute("SELECT seq,frame_hash FROM receipts ORDER BY seq DESC LIMIT 1").fetchone()
    ps = last[0] if last else start
    need(start <= ps <= ml, "Paper/Market snapshot not aligned")
    if last:
        need(m.execute("SELECT frame_hash FROM frames WHERE seq=?", (ps,)).fetchone() == (last[1],),
             "Paper latest receipt mismatch")
    return {"epoch":pe, "start_after_seq":start, "start_at":epoch(started_at),
            "market_seq":ml, "paper_seq":ps}


def prospective_block(m, p, boundary, row, candidates, as_of):
    if row["status"] != "MATCHED_PROVISIONAL" or row.get("blocked_by"):
        return "SOURCE_NOT_ELIGIBLE"
    try:
        c = candidates[row["candidate_id"]]
        vst_proof(row, c, as_of)
        signal = epoch(row["signal_at"])
    except (ValueError,KeyError,TypeError,OverflowError):
        return "UNVERIFIED_PROVISIONAL_FIELDS"
    if signal < boundary["start_at"]:
        return "PRE_BOUNDARY_OR_LATE_LEGACY"
    e = m.execute("SELECT seq,body FROM events WHERE id=?", (row["event_id"],)).fetchone()
    if not e or not boundary["start_after_seq"] < e[0] <= boundary["paper_seq"]:
        return "NO_PROSPECTIVE_MARKET_EVENT"
    ev = json.loads(e[1])
    if (ev.get("symbol") != row["symbol"] or ev.get("pattern_key") != row["pattern_key"]
        or not 0 <= signal*1000-ev["decision_ms"] <= 45000):
        return "MARKET_IDENTITY_OR_TIME_MISMATCH"
    if not m.execute("SELECT 1 FROM intents WHERE id=? AND side=?", (row["event_id"],row["side"])).fetchone():
        return "NO_PROSPECTIVE_PAPER_INTENT"
    rec = p.execute("SELECT frame_hash FROM receipts WHERE seq=?", (e[0],)).fetchone()
    if not rec or rec != m.execute("SELECT frame_hash FROM frames WHERE seq=?", (e[0],)).fetchone():
        return "PAPER_FRAME_RECEIPT_MISMATCH"
    sig = p.execute("SELECT symbol,pattern_key,capture_delay_ms FROM execution_learning_v1_signals WHERE event_id=? AND side=?",
                    (row["event_id"],row["side"])).fetchone()
    if not sig or sig[:2] != (row["symbol"],row["pattern_key"]) or sig[2] is None or not 0 <= sig[2] <= 45000:
        return "PAPER_CAPTURE_UNVERIFIED"
    outcome = p.execute("SELECT source FROM execution_learning_v1_outcomes WHERE event_id=? AND side=? AND policy_id=?",
                        (row["event_id"],row["side"],row["policy_id"])).fetchone()
    if not outcome:
        return "NO_EXACT_CORE_POLICY_OUTCOME"
    # The current actual source is generic Paper. Even an injected exact policy
    # string cannot establish original Core provenance or exchange native fills.
    if outcome[0] == "GENERIC_LIVE_SHADOW":
        return "GENERIC_PAPER_IS_NOT_CORE"
    return "WAIT_INDEPENDENT_CORE_AND_NATIVE_LEDGER"


def audit(baseline, market, paper, *, current=None, as_of):
    as_of = epoch(as_of)
    old, _, old_sha = load_snapshot(baseline)
    new, candidates, new_sha = load_snapshot(current) if current is not None else (old,{},old_sha)
    old_keys, new_keys = set(old), set(new)
    dropped = old_keys-new_keys
    need(not dropped, "current snapshot lost previous identities")
    revised = {k for k in old_keys if comparable(old[k]) != comparable(new[k])}
    added = new_keys-old_keys
    with closing(ro(paper)) as p, closing(ro(market)) as m:
        boundary = bind_journals(m,p)
        reasons = Counter(prospective_block(m,p,boundary,new[k],candidates,as_of) for k in sorted(added))
    return {"version":VERSION,"baseline_sha256":old_sha,"current_sha256":new_sha,
            "baseline_rows":len(old),"current_rows":len(new),"separate_current_snapshot_supplied":current is not None,
            "status_counts":dict(sorted(Counter(r["status"] for r in new.values()).items())),
            "old_unchanged":len(old)-len(revised),"old_revised_review_only":len(revised),
            "new_source_ids":len(added),"new_source_block_reasons":dict(sorted(reasons.items())),
            "boundary":boundary,"eligible_new_vst":0,"native_ledger_verified":False,
            "core_policy_mapping_verified":False,"state":"WAIT_INDEPENDENT_CORE_AND_NATIVE_LEDGER" if added else "WAIT_NEW_VST_SOURCE",
            "orders":False,"publish":False,"production_ready":False,"ledger_written":False}


def main():
    a=argparse.ArgumentParser(description=__doc__)
    a.add_argument("--baseline",required=True);a.add_argument("--current")
    a.add_argument("--market",required=True);a.add_argument("--paper",required=True)
    a.add_argument("--as-of",required=True)
    v=a.parse_args()
    print(json.dumps(audit(v.baseline,v.market,v.paper,current=v.current,as_of=v.as_of),sort_keys=True))


if __name__ == '__main__': main()
