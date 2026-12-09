"""Offline draft builder. Run from repository root; never starts a service.
Creates a VST-only derivative for review. No database or network calls.
"""
from pathlib import Path
import hashlib
import py_compile

src = Path('execution_live_executor_v3_safe.py')
out = Path('execution_vst_isolated_draft.py')
raw = src.read_bytes()
sha = hashlib.sha1(b'blob '+str(len(raw)).encode()+b'\0'+raw).hexdigest()
if sha != '3b00948a0ceeaaebd79cbaeabf8cae52929f63ea':
    raise SystemExit('Source version differs; review the new source before applying this draft.')
if out.exists():
    raise SystemExit(f'{out} already exists; refusing overwrite.')
s = raw.decode('utf-8')
def change(old, new):
    global s
    if s.count(old) != 1:
        raise RuntimeError('Unexpected source layout: '+old[:100])
    s = s.replace(old,new,1)

# Separate all writable trading tables and their indexes, including feedback.
for old,new in [('live_order_intents','vst_isolated_order_intents'),('live_order_events','vst_isolated_order_events'),('live_risk_state','vst_isolated_risk_state'),('execution_live_feedback_v1','vst_isolated_feedback_v1')]:
    if old not in s: raise RuntimeError(old)
    s = s.replace(old,new)
s = s.replace('LIVE_EXEC_', 'VST_EXEC_')
change('os.getenv("BINGX_API_KEY", "")','os.getenv("BINGX_VST_API_KEY", "")')
change('os.getenv("BINGX_SECRET_KEY", "")','os.getenv("BINGX_VST_SECRET_KEY", "")')
change('return BASE_VST if MODE == "VST" else BASE','return BASE_VST')
change('MODE in ("VST", "LIVE")','MODE == "VST"')
change('if MODE not in ("LOCKED", "VST", "LIVE"):', 'if MODE not in ("LOCKED", "VST"):')
change('must be LOCKED, VST, or LIVE','must be LOCKED or VST')
change('    if not API_KEY or not SECRET_KEY:\n        raise RuntimeError("BingX credentials missing")','    if not management_allowed():\n        raise RuntimeError("VST private request blocked")')
change('    with urllib.request.urlopen(req, timeout=10) as resp:\n        obj = json.loads(resp.read().decode("utf-8"))\n    if int(obj.get("code", 0)) != 0:\n        raise RuntimeError(f"BingX {obj.get(\'code\')}: {obj.get(\'msg\')}")', '    class NoRedirect(urllib.request.HTTPRedirectHandler):\n        def redirect_request(self, req, fp, code, msg, headers, newurl):\n            return None\n    if urllib.parse.urlsplit(req.full_url).netloc != "open-api-vst.bingx.com":\n        raise RuntimeError("Unexpected private endpoint")\n    with urllib.request.build_opener(NoRedirect()).open(req, timeout=10) as resp:\n        obj = json.loads(resp.read().decode("utf-8"))\n    if int(obj.get("code", 0)) != 0:\n        raise RuntimeError(f"BingX {obj.get(\'code\')}: {obj.get(\'msg\')}")')
change('os.getenv("VST_EXEC_MAX_SLIPPAGE_PCT", "0.20")','os.getenv("VST_EXEC_MAX_SLIPPAGE_PCT", "0.05")')
change("WHERE c.status='EXEC_LIVE_CANDIDATE'\n          AND m.runtime_state='ACTIVE_PRIMARY'", "WHERE c.status='EXEC_LIVE_CANDIDATE'\n          AND c.exec_role='PRIMARY'\n          AND m.runtime_state='ACTIVE_PRIMARY'")
change('def scan_once(c):\n    candidates = candidate_rows(c)', 'def scan_once(c):\n    if not private_allowed(c)[0]:\n        return\n    candidates = candidate_rows(c)')
change("AND state IN ('SUBMITTED','VST_SUBMITTED','PARTIAL','OPEN','CLOSED')", "AND state IN ('SUBMITTED','VST_SUBMITTED','VST_RECOVERED','SUBMITTED_RECOVERED','PARTIAL','OPEN','CLOSED','TIMEOUT_CLOSE_SENT','UNKNOWN')")
# Unverified fee data is not considered usable performance feedback.
change('if fee is None:\n            net_pnl = realized','if fee is None:\n            net_pnl = None')
change('if intent.get("intended_margin_usdt") is not None and intent.get("leverage") is not None:\n        notional = float(intent["intended_margin_usdt"]) * float(intent["leverage"])','if actual and intent.get("actual_qty") is not None:\n        notional = abs(actual * float(intent["actual_qty"]))')
s = '# DRAFT: VST-only. Not exchange-tested. Do not deploy or unlock yet.\n'+s
compile(s,str(out),'exec')
out.write_text(s,encoding='utf-8')
print(f'Created {out}; syntax checked. No service started. Review before deployment.')
