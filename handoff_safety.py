"""Migration-only safety primitives; no strategy, thresholds, or order APIs."""
import copy
import ipaddress
import math
import os

MARKET_LOCK = 525047001
PAPER_CAPTURE_LOCK = 525047002
PAPER_DISCOVERY_LOCK = 525047003
FOLLOW = (1, 3, 5, 15, 30, 60, 120, 240)

class HandoffAbort(BaseException):
    """Stop the writer rather than continue on an ambiguous state."""

class RestoreRejected(ValueError):
    pass

def restore_checkpoint(event_id, payload, now, max_lag_seconds):
    """Copy an existing checkpoint, never manufacture a historical observation.
    Old recorder saved _next before incrementing it: follow keys are authoritative.
    A missing overdue horizon is not an observed result and must not be imputed.
    """
    if not isinstance(payload, dict) or payload.get("id") != event_id:
        raise RestoreRejected("identity")
    e = copy.deepcopy(payload)
    try:
        t0 = float(e["_t0"])
        if not math.isfinite(t0) or t0 > now or now - t0 > 5*3600:
            raise RestoreRejected("outside_existing_restore_window")
        if not isinstance(e["symbol"], str) or not e["symbol"]:
            raise RestoreRejected("symbol")
        if not isinstance(e["entries"], dict) or "market" not in e["entries"]:
            raise RestoreRejected("entries")
        f = e["follow"]
        if not isinstance(f, dict):
            raise RestoreRejected("follow")
        keys = set(f)
        ix = 0
        for m in FOLLOW:
            if str(m) not in keys:
                break
            if not isinstance(f[str(m)], dict) or not isinstance(f[str(m)].get("entries"), dict):
                raise RestoreRejected("malformed_snapshot")
            ix += 1
        if keys != {str(m) for m in FOLLOW[:ix]}:
            raise RestoreRejected("noncontiguous_follow")
        if ix < len(FOLLOW) and now-t0 > FOLLOW[ix]*60 + max_lag_seconds:
            raise RestoreRejected("missed_observation_no_imputation")
    except (KeyError, TypeError, OverflowError, ValueError) as ex:
        if isinstance(ex, RestoreRejected):
            raise
        raise RestoreRejected("invalid_checkpoint") from ex
    e["_next"] = ix
    return e

def legacy_guard(conn):
    """Explicit first-migration gate. An advisory lock cannot fence old code
    which never acquired it. Operator must verify the old writer has stopped.
    No implicit approval, no termination of another process/connection.
    """
    if os.getenv("HANDOFF_LEGACY_DRAINED") != "1":
        raise HandoffAbort("legacy writer drain not verified")
    role = os.getenv("HANDOFF_OLD_ROLE", "")
    expected = os.getenv("HANDOFF_NEW_ROLE", "")
    addresses = os.getenv("HANDOFF_LEGACY_CLIENT_ADDRS", "").split(",")
    if not role or not expected or expected == role or not all(addresses):
        raise HandoffAbort("missing migration identity")
    try:
        addresses = [str(ipaddress.ip_address(a.strip())) for a in addresses]
    except ValueError:
        raise HandoffAbort("invalid legacy address")
    # Works with both psycopg tuple rows and Paper dict rows.
    def one(cur):
        row = cur.fetchone()
        return next(iter(row.values())) if isinstance(row, dict) else row[0]
    if one(conn.execute("SELECT session_user")) != expected:
        raise HandoffAbort("unexpected authenticated role")
    # Ordinary roles may see another role's session but not its address.
    # Treat an invisible address as unresolved, not proof that the writer drained.
    if one(conn.execute(
        "SELECT count(*) FROM pg_stat_activity WHERE usename=%s AND (client_addr=ANY(%s::inet[]) OR client_addr IS NULL)",
        (role, addresses),
    )):
        raise HandoffAbort("legacy writer still connected")

def take_writer(conn, lock_key):
    """Hold a session lock on the SAME connection used for mutations.
    Never reconnect behind an existing in-memory writer.
    """
    legacy_guard(conn)
    r = conn.execute("SELECT pg_try_advisory_lock(%s)", (lock_key,)).fetchone()
    got = next(iter(r.values())) if isinstance(r, dict) else r[0]
    if not got:
        raise HandoffAbort("writer lease already held")
    return conn

def require_writer(conn):
    if conn is None or conn.closed:
        raise HandoffAbort("writer connection lost; restart requires fresh restore")
    return conn

def atomic_discovery(conn, operation, stop, save_checkpoint):
    """A full learning batch and its completion checkpoint commit together."""
    with conn.transaction():
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        result = operation(conn)
        if stop.is_set() or not isinstance(result, dict) or not result.get("run_id"):
            raise HandoffAbort("discovery not completed")
        if result.get("errors") or "v5_regime_memory" not in result:
            raise HandoffAbort("discovery validation failed")
        save_checkpoint(conn, result["run_id"])
        return result
