"""Candidate handoff orchestration for exact Paper V5C build.
Original capture, exit, eligibility, V4C and V5C learning functions are reused.
No order APIs. No deployment or replay in check mode.
"""
import os
import signal
import sys
import threading
import time
from datetime import timedelta, datetime, timezone
from handoff_safety import HandoffAbort, take_writer, require_writer, PAPER_CAPTURE_LOCK, PAPER_DISCOVERY_LOCK, atomic_discovery

CHECKPOINT = "execution_handoff_discovery_checkpoint_v1"
CREATE_CHECKPOINT = """CREATE TABLE IF NOT EXISTS execution_handoff_discovery_checkpoint_v1(
    singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
    run_id text NOT NULL, completed_at timestamptz NOT NULL)"""

def first_poll_floor(now, ttl):
    # The original freshness check still applies, including the exact existing
    # cutoff and event/side PK. Permit only still-fresh events across restart.
    if ttl <= 0:
        raise HandoffAbort("invalid configured signal expiry")
    return now - timedelta(seconds=ttl)

def completion_seed(c):
    """Only an externally verified V5C-complete run may seed the new ledger.
    base.finished_at alone precedes V4/V5 updates, so it is not enough.
    """
    row=c.execute("SELECT run_id,completed_at FROM "+CHECKPOINT+" WHERE singleton=true").fetchone()
    if row:
        return row["completed_at"]
    run_id=os.getenv("HANDOFF_VERIFIED_V5_RUN_ID","")
    stamp=os.getenv("HANDOFF_VERIFIED_V5_FINISHED_AT","")
    if not run_id or not stamp:
        raise HandoffAbort("no externally verified complete V5C run")
    try:
        completed=datetime.fromisoformat(stamp.replace("Z","+00:00"))
    except ValueError:
        raise HandoffAbort("invalid V5C completion timestamp")
    if completed.tzinfo is None or completed > datetime.now(timezone.utc):
        raise HandoffAbort("invalid V5C completion timestamp")
    row=c.execute("SELECT finished_at FROM execution_discovery_v1_runs WHERE run_id=%s",(run_id,)).fetchone()
    if not row or not row["finished_at"] or row["finished_at"]>completed:
        raise HandoffAbort("completion not supported by base discovery record")
    c.execute("INSERT INTO "+CHECKPOINT+"(singleton,run_id,completed_at) VALUES(true,%s,%s) ON CONFLICT(singleton) DO NOTHING",(run_id,completed))
    return completed

def save_completion(c,run_id):
    c.execute("INSERT INTO "+CHECKPOINT+"(singleton,run_id,completed_at) VALUES(true,%s,now()) "
              "ON CONFLICT(singleton) DO UPDATE SET run_id=excluded.run_id,completed_at=excluded.completed_at",(run_id,))

def poll_once(base,c,last_price,now_mon):
    tickers=base.get_all_tickers()
    # Preserve the original functions. Atomic capture/settlement avoids partial
    # state if a connection is lost. Integration tests must measure lock times.
    require_writer(c)
    with c.transaction():
        base.scan_fresh_signals(c,tickers)
    if now_mon-last_price>=base.PRICE_POLL_SECONDS:
        with c.transaction():
            base.update_open_signals(c,tickers)
        # Status requests refresh aggregates on their own connection; a full
        # outcome-table count must never delay the next capture.
        return now_mon
    return last_price

def run():
    import psycopg
    import execution_learning_v5c_regime_memory as v5
    base=v5.base
    stop=threading.Event()
    failure=[]
    def shutdown(*_):stop.set()
    signal.signal(signal.SIGTERM,shutdown)
    signal.signal(signal.SIGINT,shutdown)
    url=os.environ["DATABASE_URL"]
    def connection():
        return psycopg.connect(url,autocommit=True,connect_timeout=10,row_factory=base.dict_row)
    with connection() as capture, connection() as discovery:
        take_writer(capture,PAPER_CAPTURE_LOCK)
        take_writer(discovery,PAPER_DISCOVERY_LOCK)
        # Own-schema init only, existing application routines. Ledger is additive.
        base.init_db(capture)
        v5.init_v5_tables(capture)
        capture.execute(CREATE_CHECKPOINT)
        completed=completion_seed(capture)
        base.seed_existing_c9(capture)
        base.SERVICE_STARTED_AT=first_poll_floor(base.now_utc(),base.SIGNAL_MAX_AGE_SECONDS)
        # First genuine scan before HTTP readiness.
        last_price=poll_once(base,capture,0,time.monotonic())
        print("PAPER_HANDOFF_CAPTURE_READY no_orders=true",flush=True)
        threading.Thread(target=base.serve_http,daemon=True).start()
        def discovery_loop():
            nonlocal completed
            try:
                while not stop.is_set():
                    elapsed=(base.now_utc()-completed).total_seconds()
                    if elapsed < base.DISCOVERY_EVERY_SECONDS:
                        stop.wait(min(5,max(0,base.DISCOVERY_EVERY_SECONDS-elapsed)))
                        continue
                    require_writer(discovery)
                    atomic_discovery(discovery,base.run_discovery,stop,save_completion)
                    row=discovery.execute("SELECT completed_at FROM "+CHECKPOINT+" WHERE singleton=true").fetchone()
                    completed=row["completed_at"]
            except BaseException as exc:
                failure.append(type(exc).__name__)
                stop.set()
        worker=threading.Thread(target=discovery_loop,name="paper-discovery",daemon=False)
        worker.start()
        try:
            while not stop.wait(base.POLL_SECONDS):
                last_price=poll_once(base,capture,last_price,time.monotonic())
        finally:
            stop.set()
            worker.join()
        if failure:
            raise HandoffAbort("discovery stopped: "+failure[0])
        print("PAPER_HANDOFF_DRAIN_OK no_orders=true",flush=True)

if __name__=="__main__":
    if sys.argv[1:]==["check"]:
        # No database, no network, no execution-learning import in check mode.
        print("PAPER_HANDOFF_STATIC_OK")
    elif sys.argv[1:]==["run"]:
        run()
    else:
        raise SystemExit("check or run required")
