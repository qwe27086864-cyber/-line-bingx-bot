"""Prepare candidate on a new local directory only from byte-exact reviewed copies."""
import ast,hashlib,argparse
from pathlib import Path
EXPECTED={
 "accounting_reconcile_v2.py":"f37a276acf464dba84c2ac34e3f152e7afcc4e6e9fc473f71060d3c0c254abd6",
 "accounting_worker_v2.py":"87d1d3c6f5712ae91d188319523010180a1710f5d11767661b18569266f0a5f6",
}
def one(s,a,b):
    if s.count(a)!=1:raise ValueError("source anchor mismatch")
    return s.replace(a,b,1)
def prepare(src,dst):
    src,dst=Path(src),Path(dst)
    if dst.exists():raise ValueError("new output directory required")
    files={}
    for name,digest in EXPECTED.items():
        b=(src/name).read_bytes()
        if hashlib.sha256(b).hexdigest()!=digest:raise ValueError("unreviewed source "+name)
        files[name]=b.decode()
    a=files["accounting_reconcile_v2.py"]
    a=one(a,"from decimal import Decimal as D\n","from decimal import Decimal as D\nimport accounting_split_fill_v3 as split_v3\n")
    a=one(a,"def prove(t,h,fills,host,asset):\n","def prove(t,h,fills,host,asset):\n    if isinstance(fills,(list,tuple)) and len(fills)==2 and all(isinstance(r,list) for r in fills) and any(len(r)>1 for r in fills):\n        return split_v3.prove_split(t,h,fills,host,asset)\n")
    a=one(a,"        if z is None:return t\n        z['reconciled_at']", "        if z is None or not split_v3.allow_historical_overlay(z):return t\n        z['reconciled_at']")
    if a.count("json.load(open(path))")!=3:raise ValueError("unexpected evidence read count")
    a=a.replace("json.load(open(path))","json.loads(pathlib.Path(path).read_text())")
    w=files["accounting_worker_v2.py"]
    w=one(w,"import accounting_reconcile_v2 as ar\n","import accounting_reconcile_v2 as ar\nimport accounting_split_fill_v3 as split_v3\n")
    w=one(w,"                evidence=dict(complete=True", "                if t.get('feedback_status')=='EXCHANGE_REPORTED_PRICE_MISMATCH_REVIEW' and not split_v3.allow_historical_overlay(proof):return\n                entry_fills,exit_fills=split_v3.evidence_legs(proof)\n                evidence=dict(complete=True")
    w=one(w,"entry_order_fills=[proof['accounting_proof']['fills'][0]],exit_order_fills=[proof['accounting_proof']['fills'][1]]","entry_order_fills=entry_fills,exit_order_fills=exit_fills")
    for s in (a,w):ast.parse(s)
    dst.mkdir(mode=0o700)
    (dst/"accounting_reconcile_v2.py").write_text(a)
    (dst/"accounting_worker_v2.py").write_text(w)
    (dst/"accounting_split_fill_v3.py").write_text(Path(__file__).with_name("accounting_split_fill_v3.py").read_text())
if __name__=="__main__":
    p=argparse.ArgumentParser();p.add_argument("reviewed_source");p.add_argument("new_output_directory")
    x=p.parse_args();prepare(x.reviewed_source,x.new_output_directory)
