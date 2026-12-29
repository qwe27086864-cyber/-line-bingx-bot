"""Standalone candidate for the exact 2026-12-01 clean-recorder build.
Check mode is offline. Live mode is fail-closed until a legacy drain is verified.
"""
import json
import os
import signal
import sys
import threading
import time
from pathlib import Path
from handoff_safety import HandoffAbort, RestoreRejected, restore_checkpoint, take_writer, require_writer, MARKET_LOCK
from recorder_v2_clean_launcher import load_and_patch

def replace_one(src, old, new):
    if src.count(old) != 1:
        raise RuntimeError("source version mismatch: " + old[:55])
    return src.replace(old, new, 1)

def candidate_source():
    path, src = load_and_patch()
    start = src.index("def dbc():")
    end = src.index("def coarse_tables():", start)
    src = src[:start] + '''def dbc():
    return require_writer(HANDOFF_CONN)
def q(sql,args=()):
    try:
        return dbc().execute(sql,args)
    except Exception as ex:
        raise HandoffAbort("database write/read failed: "+type(ex).__name__) from ex

''' + src[end:]
    # Legacy checkpoint's _next sometimes lagged one step behind follow.
    src = replace_one(src, 'save(e);e["_next"]+=1', 'e["_next"]+=1;save(e)')
    src = replace_one(src,
        'c=q("select payload from market_research_v8_events where finalized=false and updated_at>now()-interval \'5 hours\'")\n'
        '    restored=0\n    if c:\n        for (e,) in c.fetchall():\n'
        '            if isinstance(e,dict) and e.get("id") and e.get("_t0"):ACTIVE[e["id"]]=e; restored+=1',
        '''c=q("select event_id,payload from market_research_v8_events where finalized=false and updated_at>now()-interval '5 hours'")
    restored=0; rejected={}
    now=time.time()
    for event_id,payload in c.fetchall():
        try:
            e=restore_checkpoint(event_id,payload,now,TICK)
            if event_id in ACTIVE:raise RestoreRejected("duplicate_id")
            ACTIVE[event_id]=e;restored+=1
        except RestoreRejected as ex:
            rejected[str(ex)]=rejected.get(str(ex),0)+1
    log("HANDOFF_RESTORE_AUDIT",{"restored":restored,"rejected":rejected,"source_rows_unchanged":True})
    if rejected:raise HandoffAbort("unreconciled restore; do not replace existing recorder")''')
    # No finalized historical row may be overwritten. All normal inputs unchanged.
    src = replace_one(src,
        'finalized=(market_research_v8_events.finalized or excluded.finalized)"""',
        'finalized=excluded.finalized WHERE NOT market_research_v8_events.finalized RETURNING event_id"""')
    src = replace_one(src,
        '    q("""insert into market_research_v8_events',
        '    result=q("""insert into market_research_v8_events')
    src = replace_one(src,
        'json.dumps(e,separators=(",",":"),ensure_ascii=False),final))\ndef finish(e):',
        'json.dumps(e,separators=(",",":"),ensure_ascii=False),final))\n'
        '    if result.fetchone() is None:raise HandoffAbort("finalized row conflict")\ndef finish(e):')
    # The clean launcher already disables legacy learning writes.
    a = src.index("def finish(e):")
    b = src.index("def pattern_hint(pk):", a)
    old = src[a:b]
    out = old.splitlines()
    # Reuse exact existing finish statements, but make both writes atomic.
    body = "\n".join("    "+line if line.strip() else line for line in out[1:])
    body = body.replace("        inserted=c.fetchone() if c else None",
                        '        inserted=c.fetchone() if c else None\n        if inserted is None:raise HandoffAbort("settled outcome conflict")')
    src=src[:a]+"def finish(e):\n    with dbc().transaction():\n"+body+"\n\n"+src[b:]
    # Commit new event before it becomes an in-memory accepted observation.
    old_capture='e=make(sym,typ,sd,tick,r1,r5,breadth,l1,l5);ACTIVE[e["id"]]=e;REC.append({k:v for k,v in e.items() if not k.startswith("_")});STATE["events"]+=1;save(e)'
    new_capture='e=make(sym,typ,sd,tick,r1,r5,breadth,l1,l5);save(e);ACTIVE[e["id"]]=e;REC.append({k:v for k,v in e.items() if not k.startswith("_")});STATE["events"]+=1'
    if src.count(old_capture)!=2:
        raise RuntimeError("source version mismatch: expected two event writers")
    src=src.replace(old_capture,new_capture)
    src = replace_one(src,'e=make(sym,"NORMAL_CONTROL","LONG",tick,r1,r5,breadth,l1,l5);ACTIVE[e["id"]]=e;CTRL.append({k:v for k,v in e.items() if not k.startswith("_")});STATE["controls"]+=1;save(e);LAST[sym]=time.time()',
        'e=make(sym,"NORMAL_CONTROL","LONG",tick,r1,r5,breadth,l1,l5);save(e);ACTIVE[e["id"]]=e;CTRL.append({k:v for k,v in e.items() if not k.startswith("_")});STATE["controls"]+=1;LAST[sym]=time.time()')
    src = replace_one(src,'threading.Thread(target=lambda:ThreadingHTTPServer(("0.0.0.0",PORT),W).serve_forever(),daemon=True).start()\ndbinit();',
        'dbinit();threading.Thread(target=lambda:ThreadingHTTPServer(("0.0.0.0",PORT),W).serve_forever(),daemon=True).start();')
    # A crash after the last durable horizon but before settlement must not
    # reprice the stored four-hour observation using a later market tick.
    src = replace_one(src, "            x=tick.get(e.get(\"symbol\"))" if "            x=tick.get(e.get(\"symbol\"))" in src else '            x=tick.get(e["symbol"])',
        '            if e["_next"]==len(FOLLOW):finalize(e);done.append(eid);continue\n            x=tick.get(e["symbol"])')
    src = replace_one(src, "lastscan=0\nwhile True:", "lastscan=0\nwhile not HANDOFF_STOP.is_set():")
    src += '\n# Stop only after a durable checkpoint of all still-active events.\nwith dbc().transaction():\n    for e in ACTIVE.values():save(e)\nlog("HANDOFF_DRAIN_OK",{"active_checkpointed":len(ACTIVE),"no_orders":True})\n'
    compile(src,path,"exec")
    return path,src

def main():
    path,src=candidate_source()
    if len(sys.argv)==2 and sys.argv[1]=="check":
        print("MARKET_HANDOFF_STATIC_OK");return
    if len(sys.argv)!=2 or sys.argv[1]!="run":
        raise SystemExit("check or run required")
    import psycopg
    stop=threading.Event()
    signal.signal(signal.SIGTERM,lambda *_:stop.set())
    signal.signal(signal.SIGINT,lambda *_:stop.set())
    with psycopg.connect(os.environ["DATABASE_URL"],autocommit=True,connect_timeout=5) as c:
        take_writer(c,MARKET_LOCK)
        ns={"__name__":"__main__","__file__":path,"HANDOFF_CONN":c,"HANDOFF_STOP":stop,"HandoffAbort":HandoffAbort,"RestoreRejected":RestoreRejected,"restore_checkpoint":restore_checkpoint,"require_writer":require_writer}
        exec(compile(src,path,"exec"),ns,ns)

if __name__=="__main__":
    main()
