"""Offline candidate: preserve exact VST native-order lookup identity.

No network access or order submission in this module. A POST response is a
locator, never a fill. The original transport verifier and position/ledger gates
remain authoritative.
"""
from decimal import Decimal, InvalidOperation
import re

KEY = "_vst_native_ack_v1"
FIELDS = ("clientOrderId", "symbol", "side", "positionSide", "quantity")


def _identifier(value):
    if type(value) not in (str, int):
        return None
    s = str(value)
    return s if re.fullmatch(r"[1-9][0-9]{0,39}", s) else None


def _alias(row, names):
    values = [row[k] for k in names if k in row]
    if not values or any(type(v) not in (str, int) for v in values):
        return None
    return str(values[0]) if all(str(v) == str(values[0]) for v in values) else None


def _quantity(value):
    try:
        q = Decimal(str(value))
        return q if q.is_finite() and q > 0 else None
    except (InvalidOperation, ValueError, TypeError):
        return None


def _identity(p):
    if not isinstance(p, dict) or any(k not in p for k in FIELDS):
        return None
    if not all(type(p[k]) is str and p[k] for k in FIELDS[:-1]):
        return None
    q = _quantity(p["quantity"])
    if q is None:
        return None
    ident = {**{k: p[k] for k in FIELDS[:-1]}, "quantity": str(q)}
    if "positionId" in p:
        pid = _identifier(p["positionId"])
        if pid is None:
            return None
        ident["positionId"] = pid
    return ident


def capture(p, response):
    """Require echoed client ID; reject contradictory provided identity fields."""
    ident = _identity(p)
    if not ident or not isinstance(response, dict):
        return None
    row = response.get("order", response)
    if not isinstance(row, dict):
        return None
    if _alias(row, ("clientOrderId", "clientOrderID")) != ident["clientOrderId"]:
        return None
    oid = _identifier(_alias(row, ("orderId", "orderID")))
    if not oid:
        return None
    for k in ("symbol", "side", "positionSide"):
        if k in row and row[k] != ident[k]:
            return None
    for k in ("origQty", "quantity"):
        if k in row and _quantity(row[k]) != _quantity(ident["quantity"]):
            return None
    if "positionId" in ident and "positionId" in row and _identifier(row["positionId"]) != ident["positionId"]:
        return None
    return {"request": ident, "orderId": oid}


def persist_locator(store, t, state, p, response):
    """Persist to the existing intent/audit transaction without advancing it."""
    if state not in ("ENTRY_PENDING", "EXIT_PENDING"):
        raise ValueError("ACK_STATE")
    record = capture(p, response)
    if record is None:
        return False
    prior = t.get(KEY, {})
    if not isinstance(prior, dict):
        raise ValueError("ACK_LEDGER_SCHEMA")
    k = p["clientOrderId"]
    if k in prior and prior[k] != record:
        raise ValueError("ACK_LOCATOR_CONFLICT")
    # Don't expose the new locator in memory until the durable save succeeds.
    updated = {**t, KEY: {**prior, k: record}}
    store.save(updated, state, "ACK_NATIVE_ID_RECORDED")
    t[KEY] = updated[KEY]
    return True


def locator(t, p):
    """Old or malformed ledger rows keep the existing client-ID path."""
    ident = _identity(p)
    records = t.get(KEY, {})
    if not ident or not isinstance(records, dict):
        return None
    record = records.get(ident["clientOrderId"])
    if not isinstance(record, dict) or record.get("request") != ident:
        return None
    return _identifier(record.get("orderId"))


def verify_native(result, expected, row, p):
    """Only after the original full order verifier has returned."""
    if expected is not None:
        proof = capture(p, row)
        if not proof or proof["orderId"] != expected or str(result[0]) != expected:
            raise ValueError("ACK_NATIVE_IDENTITY")
    return result
