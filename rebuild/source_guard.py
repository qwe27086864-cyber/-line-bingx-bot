"""Verify actual Git blobs from the reviewed parent without modifying originals."""
from pathlib import Path
import hashlib
PINNED={
"core_discovery_engine.py":"afae27c978150ac9dc16bd0d369691d3d1644fd7",
"market_research_recorder_v2.py":"38d9cd8552d708b7a9aaa0e997cb8d36cfb369c4",
"recorder_v2_clean_launcher.py":"6969ec4e2ed65a23300e143227b1bf879983d359",
"linear_notional_v2_launcher.py":"e15c89e869527ef4381f6e35a35d7fc6ecc26e42",
"execution_learning_v1.py":"c63bfac964edf076941a76dbde428204b939152a",
"execution_learning_v4c_live_ready.py":"8e9a10d66aabcbe16086e48af8ebb72721bc4f64",
"execution_learning_v5c_regime_memory.py":"0f6e90c39eb73b92dd5f3ed6d1f8ee97936a8e1d",
"vst_ack_native_id.py":"62d367409dd0bed4d80811903fe77a4f09532f77",
"accounting_split_fill_v3.py":"a9e840f6009b9622a7a402804df893b3eb40e1e2",
}
def verify():
    for path,wanted in PINNED.items():
        b=Path(path).read_bytes()
        actual=hashlib.sha1(b"blob "+str(len(b)).encode()+b"\0"+b).hexdigest()
        if actual!=wanted:
            raise ValueError("pinned algorithm source changed: "+path)
    print("REBUILD_PINNED_SOURCE_GUARD_OK files="+str(len(PINNED))+" production_data_verified=false")
if __name__=="__main__":verify()
