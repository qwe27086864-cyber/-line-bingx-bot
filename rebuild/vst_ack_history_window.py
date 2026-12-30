"""Read-only, bounded VST reconciliation from durable original submission time.

No I/O, account access, order submission, terminal inference, or risk changes.
The caller must still use the original complete order/position verification.
"""
import re
from decimal import Decimal, InvalidOperation, ROUND_FLOOR

LIMIT=100
BEFORE_MS=120_000
AFTER_MS=600_000

def require(test, reason):
    if not test:
        raise ValueError(reason)

def milliseconds(value):
    require(type(value) in (str,int,float,Decimal),"HISTORY_TIME_INVALID")
    try:
        d=Decimal(str(value))
    except InvalidOperation:
        raise ValueError("HISTORY_TIME_INVALID") from None
    require(d.is_finite() and 0<d<Decimal("4102444800"),"HISTORY_TIME_INVALID")
    return int((d*1000).to_integral_value(rounding=ROUND_FLOOR))

def history_params(p, submitted_at, now):
    require(isinstance(p,dict) and type(p.get("symbol")) is str and
            re.fullmatch(r"[A-Z0-9]{1,16}-USDT",p["symbol"]),"HISTORY_SYMBOL_INVALID")
    sent=milliseconds(submitted_at); clock=milliseconds(now)
    require(sent<=clock+30_000 and sent>BEFORE_MS,"HISTORY_CLOCK_INVALID")
    start=sent-BEFORE_MS
    end=min(sent+AFTER_MS,clock)
    require(start<=end and end-start<=BEFORE_MS+AFTER_MS,"HISTORY_RANGE_INVALID")
    # Same existing endpoint, same per-request limit and 30s per-ID pacing.
    # Never use a newer order as evidence for an earlier one.
    return {"symbol":p["symbol"],"limit":LIMIT,"startTime":start,"endTime":end}

def alias_values(row, names):
    return [str(row[k]) for k in names if k in row and type(row[k]) in (str,int)]

def consistent_alias(row, names):
    values=alias_values(row,names)
    require(values and len(values)==sum(k in row for k in names) and len(set(values))==1,
            "ACK_ID_ALIAS_CONFLICT")
    return values[0]

def enforce_echo(row,p,native_id=None):
    require(isinstance(row,dict),"ACK_ROW_INVALID")
    client=consistent_alias(row,("clientOrderId","clientOrderID"))
    oid=consistent_alias(row,("orderId","orderID"))
    require(client==p["clientOrderId"] and re.fullmatch(r"[0-9]{1,40}",oid),"ACK_IDENTITY_CONFLICT")
    if native_id is not None:
        require(str(native_id)==oid,"ACK_NATIVE_IDENTITY_CONFLICT")
    if "positionId" in p and "positionId" in row:
        require(str(p["positionId"])==str(row["positionId"]),"ACK_POSITION_IDENTITY_CONFLICT")
    # Original _verified_order and, if available, verify_native still required.
    return row

def history_match(rows,p,native_id=None):
    require(isinstance(rows,list) and all(isinstance(o,dict) for o in rows),"ACK_HISTORY_SCHEMA")
    # A full page cannot prove completeness; absence is never no-fill.
    if len(rows)>=LIMIT:
        return []
    candidates=[]
    for o in rows:
        clients=alias_values(o,("clientOrderId","clientOrderID"))
        orders=alias_values(o,("orderId","orderID"))
        if p["clientOrderId"] in clients or (native_id is not None and str(native_id) in orders):
            candidates.append(enforce_echo(o,p,native_id))
    return candidates
