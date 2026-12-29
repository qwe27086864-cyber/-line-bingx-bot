"""Produce a candidate from reviewed source copies; never write live paths.

The exact hashes are for the reviewed copies, NOT a claim of deployed parity.
No deployment logic, no network calls. Output must be a new empty directory.
"""
import hashlib
from pathlib import Path
import ast
import argparse

EXPECTED = {
    "multi_core.py": "553c516bb4ee41ef0b0b83d880b5b5d3dcbabd7e18e020c7785c2df4d9b1b09c",
    "transport.py": "5f9c94f1905c2695089dd28816c0e609a10efa117f238b071baaa766d8b69719",
    "vst5.py": "b9252612150d0433854b1bfe58a488a49d717a4a3e405a9dfdd329d70f1ed0bf",
    "feedback_sync.py": "8941e784a98e814950efabcb7d9896947487bd069b616ea5dbef8a4d9542db21",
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


def verify_source_bundle(src):
    """Compare exact bytes of the four reviewed code files, no live reads."""
    src = Path(src).resolve()
    contents = {}
    for name, digest in EXPECTED.items():
        raw = (src / name).read_bytes()
        if hashlib.sha256(raw).hexdigest() != digest:
            raise ValueError("UNREVIEWED_SOURCE:" + name)
        contents[name] = raw.decode()
    return contents


def prepare(src, dest):
    dest = Path(dest).resolve()
    if dest.exists():
        raise ValueError("OUTPUT_MUST_NOT_EXIST")
    contents = verify_source_bundle(src)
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
