"""Isolated VST candidate proof for multiple fills of exactly two owned orders.

No API access. Do not loosen the original 0.0001 accounting threshold.
No inference from missing or duplicate fills. A successful proof is evidence,
not permission to mutate old feedback or send a new order.
"""
from decimal import Decimal as D, localcontext
import datetime
import re

TOL=D(".0001")
VERSION="VST_EXACT_SPLIT_QUOTE_AMOUNT_V3"
HOST="open-api-vst.bingx.com"

def need(ok,msg):
    if not ok:raise ValueError(msg)

def d(x):
    z=D(str(x));need(z.is_finite(),"nonfinite")
    # Bound resource costs / precision without accepting rounded quantities.
    need(len(z.as_tuple().digits)<=40 and -30<=z.as_tuple().exponent<=30,"numeric precision")
    return z

def stamp(x):
    z=datetime.datetime.fromisoformat(str(x).replace("Z","+00:00"))
    need(z.tzinfo is not None,"fill timestamp zone")
    return D(str(z.timestamp()))

def quantum(z):return D(1).scaleb(z.as_tuple().exponent)

def show(z):return format(z,"f")

def ident(x):return isinstance(x,(str,int)) and not isinstance(x,bool) and re.fullmatch(r"[0-9]{1,40}",str(x))

def prove_split(t,h,legs,host,asset):
    with localcontext() as ctx:
        ctx.prec=100
        return _prove(t,h,legs,host,asset)

def _prove(t,h,legs,host,asset):
    need(host==HOST and asset=="VST","demo account not proven")
    need(t.get("reason")=="TIMEOUT" and not t.get("entry_partial") and t.get("side") in ("LONG","SHORT"),"not comparable")
    need(ident(t.get("position_id")) and str(h.get("positionId"))==str(t["position_id"])
         and h.get("symbol")==t["symbol"] and h.get("positionSide")==t["side"]
         and h.get("currency") in (None,"VST") and h.get("closeAllPositions") is True,"position identity")
    q=d(t["qty"]);entry=d(t["entry"]);close=d(h["avgClosePrice"])
    need(q>0 and entry>0 and close>0 and abs(d(h["closePositionAmt"]))==q and d(h["avgPrice"])==entry,"quantity or entry")
    opened=d(t["opened_at"]);closed=d(t["closed_at"])
    need(0<opened<=closed and closed-opened<86400,"chronology")
    need(isinstance(legs,(tuple,list)) and len(legs)==2 and all(isinstance(r,list) and 0<len(r)<100 for r in legs)
         and any(len(r)>1 for r in legs),"two complete bounded legs required")
    need(ident(t.get("entry_order")) and ident(t.get("exit_order")) and str(t["entry_order"])!=str(t["exit_order"]),"order identity")
    amounts=[];fees=[];details=[]
    for field,side,rows,price,ht in zip(("entry_order","exit_order"),("BUY","SELL") if t["side"]=="LONG" else ("SELL","BUY"),
                                        legs,(entry,close),("openTime","updateTime")):
        qty_sum=D(0);amount_sum=D(0);fee_sum=D(0);amount_round=D(0);keys=set();ids=set()
        for r in rows:
            need(isinstance(r,dict) and str(r.get("orderId"))==str(t[field]) and r.get("symbol")==t["symbol"]
                 and r.get("side")==side and r.get("positionSide")==t["side"],"fill identity")
            need(r.get("currency") in ("USDT","VST"),"unexpected quote currency")
            ft=stamp(r["filledTime"]);hist=d(h[ht])/1000
            need(abs(ft-hist)<=D(2) and opened-5<=ft<=closed+5,"fill chronology")
            qty=d(r["volume"]);px=d(r["price"]);amount=d(r["amount"]);fee=d(r["commission"])
            need(qty>0 and px>0 and amount>0 and fee<=0,"fill amounts")
            need(abs(amount-px*qty)<=qty*quantum(px)/2+quantum(amount)/2,"notional inconsistent with display precision")
            # Historical VST fill response does not expose a stable fill ID.
            # Reject identical normalized records rather than assuming distinct
            # executions. If an ID is supplied, it must independently be unique.
            key=(ft,qty,px,amount,fee,r["currency"])
            need(key not in keys,"ambiguous duplicate fill");keys.add(key)
            fill_ids=[str(r[k]) for k in ("tradeId","fillId") if k in r]
            if fill_ids:
                need(all(ident(i) for i in fill_ids) and len(set(fill_ids))==1 and fill_ids[0] not in ids,"duplicate or ambiguous fill identifier")
                ids.add(fill_ids[0])
            qty_sum+=qty;amount_sum+=amount;fee_sum+=fee;amount_round+=quantum(amount)/2
        need(qty_sum==q,"incomplete or excess fill quantity")
        # Exact quote amount must agree with rounded history VWAP. This is a
        # display precision check only; no enlargement of PnL tolerance.
        need(abs(amount_sum-price*q)<=q*quantum(price)/2+amount_round,"aggregate history display mismatch")
        amounts.append(amount_sum);fees.append(fee_sum);details.append([dict(r) for r in rows])
    gross=(amounts[1]-amounts[0])*(1 if t["side"]=="LONG" else -1)
    realized=d(h["realizedProfit"]);commission=d(h["positionCommission"]);funding=d(h["totalFunding"]);net=d(h["netProfit"])
    fill_gap=realized-gross;net_gap=realized+commission+funding-net;fee_gap=commission-sum(fees)
    need(abs(fill_gap)<=TOL and abs(net_gap)<=TOL and abs(fee_gap)<=TOL,"strict accounting mismatch")
    rounded=(close-entry)*q*(1 if t["side"]=="LONG" else -1)
    return dict(exit=show(close),gross_price_pnl_vst=show(gross),fee=show(commission),funding=show(funding),
                net_pnl=show(net),feedback_status="EXCHANGE_REPORTED_PROVISIONAL",history_currency=h.get("currency"),
                exchange_history_unverified=dict(h),exchange_reported_realized_pnl=show(realized),
                price_pnl_gap_usdt=show(fill_gap),net_arithmetic_gap_usdt=show(net_gap),accounting_review_required=False,
                accounting_proof=dict(version=VERSION,host=host,asset=asset,position_id=str(t["position_id"]),
                    entry_order=str(t["entry_order"]),exit_order=str(t["exit_order"]),entry_amount=show(amounts[0]),
                    exit_amount=show(amounts[1]),reported_gross=show(realized),rounded_price_gross=show(rounded),
                    rounded_price_gap=show(realized-rounded),quote_amount_gap=show(fill_gap),net_gap=show(net_gap),
                    fee_gap=show(fee_gap),entry_fills=details[0],exit_fills=details[1],history=dict(h)))

def evidence_legs(proof):
    p=proof["accounting_proof"]
    if p.get("version")==VERSION:
        return p["entry_fills"],p["exit_fills"]
    if p.get("version")=="VST_EXACT_QUOTE_AMOUNT_V2" and len(p.get("fills",[]))==2:
        return [p["fills"][0]],[p["fills"][1]]
    raise ValueError("unknown accounting proof format")

def allow_historical_overlay(proof):
    """New split-fill proof is never an automatic rewrite of a prior review."""
    return proof.get("accounting_proof",{}).get("version")!="VST_EXACT_SPLIT_QUOTE_AMOUNT_V3"
