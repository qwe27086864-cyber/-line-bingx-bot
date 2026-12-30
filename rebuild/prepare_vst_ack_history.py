"""Opt-in exact-source isolated patcher, no deployment, no credential access."""
import argparse
import ast
from pathlib import Path
from prepare_vst_ack_native import one, verify_source_bundle, rewrite_mirror, rewrite_transport

def rewrite_checked_mirror(source):
    source=rewrite_mirror(source)
    source=one(source,"native_id=ack_native.locator(t,p))",
               "native_id=ack_native.locator(t,p),submitted_at=t['submitted_at'])")
    ast.parse(source)
    return source

def rewrite_checked_transport(source):
    source=rewrite_transport(source)
    source=one(source,"from vst_ack_native_id import verify_native\n",
               "from vst_ack_native_id import verify_native\nfrom vst_ack_history_window import history_params, history_match, enforce_echo\n")
    source=one(source,"def query(api,p,native_id=None):\n    k=p['clientOrderId']",
               "def query(api,p,native_id=None,submitted_at=None):\n    k=p['clientOrderId']\n    need(p['symbol']==SYMBOL,'ACK_SYMBOL_MISMATCH')")
    source=one(source,"records=api.get(ALLORDERS,{'symbol':SYMBOL,'limit':100})",
               "records=api.get(ALLORDERS,history_params(p,submitted_at,time.time()))")
    source=one(source,"hits=[o for o in rows if o.get('clientOrderId',o.get('clientOrderID'))==k]",
               "hits=history_match(rows,p,native_id)")
    source=one(source,"return verify_native(_verified_order(o,p),native_id,o,p)",
               "return verify_native(_verified_order(enforce_echo(o,p,native_id),p),native_id,o,p)")
    ast.parse(source)
    return source

def prepare(src,dest):
    dest=Path(dest).resolve()
    if dest.exists():
        raise ValueError("OUTPUT_MUST_NOT_EXIST")
    contents=verify_source_bundle(src)
    result={"multi_core.py":rewrite_checked_mirror(contents["multi_core.py"]),
            "transport.py":rewrite_checked_transport(contents["transport.py"]),
            "vst_ack_native_id.py":Path(__file__).resolve().parents[1].joinpath("vst_ack_native_id.py").read_text(),
            "vst_ack_history_window.py":Path(__file__).with_name("vst_ack_history_window.py").read_text()}
    dest.mkdir(mode=0o700,parents=False)
    for name,data in result.items():
        (dest/name).write_text(data)

if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("reviewed_copies")
    parser.add_argument("new_output_directory")
    args=parser.parse_args()
    prepare(args.reviewed_copies,args.new_output_directory)
