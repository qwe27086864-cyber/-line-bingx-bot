"""Produce a candidate from reviewed source copies; never write live paths.

The exact hashes are for the reviewed copies, NOT a claim of deployed parity.
No deployment logic, no network calls. Output must be a new empty directory.
"""
import hashlib
from pathlib import Path
import ast
import argparse

EXPECTED = {
    "multi_core.py": "47966969a70cac8de2ac48e9698ff2bf5015b3a71eb95d2c03e04aeb0a9c533d",
    "transport.py": "33b0a53cdb46e9a90c59622a6363f57ce0b69eaf8913e86ef204b17e955fe5cb",
}


def one(source, old, new):
    if source.count(old) != 1:
        raise ValueError("SOURCE_ANCHOR_MISMATCH")
    return source.replace(old, new, 1)


def rewrite_mirror(source):
    source = one(source, "import transport as a\n", "import transport as a\nimport vst_ack_native_id as ack_native\n")
    source = one(source, "            try:self.a.post(p)\n",
        "            try:\n"
        "                response=self.a.post(p)\n"
        "                ack_native.persist_locator(self.s,t,'ENTRY_PENDING' if opening else 'EXIT_PENDING',p,response)\n")
    source = one(source, "try:oid,status,q,avg=a.query(self.a,p)",
                 "try:oid,status,q,avg=a.query(self.a,p,native_id=ack_native.locator(t,p))")
    ast.parse(source)
    return source


def rewrite_transport(source):
    source = one(source, "from pathlib import Path\n", "from pathlib import Path\nfrom vst_ack_native_id import verify_native\n")
    source = one(source, "def query(api,p):", "def query(api,p,native_id=None):")
    source = one(source, "d=api.get(ORDER,{'symbol':SYMBOL,'clientOrderId':k})",
                 "d=api.get(ORDER,{'symbol':SYMBOL,**({'orderId':native_id} if native_id is not None else {'clientOrderId':k})})")
    source = one(source, "return _verified_order(hits[0],p)",
                 "return verify_native(_verified_order(hits[0],p),native_id,hits[0],p)")
    source = one(source, "return _verified_order(o,p)",
                 "return verify_native(_verified_order(o,p),native_id,o,p)")
    ast.parse(source)
    return source


def prepare(src, dest):
    src, dest = Path(src).resolve(), Path(dest).resolve()
    if dest.exists():
        raise ValueError("OUTPUT_MUST_NOT_EXIST")
    contents = {}
    for name, digest in EXPECTED.items():
        raw = (src / name).read_bytes()
        if hashlib.sha256(raw).hexdigest() != digest:
            raise ValueError("UNREVIEWED_SOURCE:" + name)
        contents[name] = raw.decode()
    result = {"multi_core.py": rewrite_mirror(contents["multi_core.py"]),
              "transport.py": rewrite_transport(contents["transport.py"]),
              "vst_ack_native_id.py": Path(__file__).with_name("vst_ack_native_id.py").read_text()}
    dest.mkdir(mode=0o700, parents=False)
    for name, data in result.items():
        (dest / name).write_text(data)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("reviewed_copies")
    parser.add_argument("new_output_directory")
    args = parser.parse_args()
    prepare(args.reviewed_copies, args.new_output_directory)
