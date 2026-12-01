import os
import sys

import linear_notional_v2_launcher as v2

ROOT = os.path.dirname(os.path.abspath(__file__))
MODE = "V2_RAW_ONLY_LEGACY_DB_LEARNING_DISABLED"


def _replace_once(src, old, new, label):
    n = src.count(old)
    if n != 1:
        raise RuntimeError(f"{label}: expected 1 match, got {n}")
    return src.replace(old, new, 1)


def patch_recorder_clean(src):
    # First apply the canonical LINEAR_NOTIONAL_V2 patch.
    src = v2.patch_recorder(src)

    # Do not consult legacy DB-backed pattern/coarse hints for new events.
    old = '''    e["memory_before"]=pattern_hint(e["pattern_key"])
    e["coarse_memory_before"]=coarse_hint(typ,e["pattern_key"]) if typ!="NORMAL_CONTROL" else {"hint":"CONTROL_BASELINE"}
    ch=e["coarse_memory_before"].get("hint")
    e["research_hint"]=e["memory_before"]["hint"] if ch=="COARSE_INSUFFICIENT" else ch
'''
    new = '''    e["memory_before"]={"hint":"V2_CORE_ONLY","legacy_learning_disabled":True}
    e["coarse_memory_before"]={"hint":"V2_CORE_ONLY","legacy_learning_disabled":True}
    e["research_hint"]="V2_CORE_ONLY"
'''
    src = _replace_once(src, old, new, "disable-legacy-hints")

    # Skip expensive full coarse rebuild on recorder startup.
    src = _replace_once(
        src,
        '    coarse_backfill_full()\n',
        '    log("LEGACY_COARSE_BACKFILL_SKIPPED",{"decision_learning":"CORE_V2"})\n',
        "skip-coarse-backfill",
    )

    # Skip loading the coarse decision cache; old tables remain untouched for audit.
    src = _replace_once(
        src,
        '    coarse_reload(True)\n',
        '    STATE["coarse_learning"]=False\n    STATE["coarse_cache_loaded"]=False\n',
        "skip-coarse-reload",
    )

    # Freeze legacy pattern_stats writes while preserving raw outcomes.
    lines = src.splitlines(True)
    out = []
    removed_pattern_write = 0
    removed_coarse_update = 0
    for line in lines:
        if 'insert into market_research_v8_pattern_stats values' in line:
            indent = line[: len(line) - len(line.lstrip())]
            out.append(indent + '# legacy pattern_stats DB write disabled; table retained for audit\n')
            removed_pattern_write += 1
            continue
        if 'if inserted:coarse_update_event(e,en["net"],e["success"])' in line:
            indent = line[: len(line) - len(line.lstrip())]
            out.append(indent + '# legacy coarse DB recompute disabled; Core V2 owns decision learning\n')
            removed_coarse_update += 1
            continue
        out.append(line)
    if removed_pattern_write != 1:
        raise RuntimeError(f"pattern-write: expected 1 removal, got {removed_pattern_write}")
    if removed_coarse_update != 1:
        raise RuntimeError(f"coarse-update: expected 1 removal, got {removed_coarse_update}")
    src = ''.join(out)

    # Make runtime status explicit.
    src = src.replace('"coarse_learning":True', '"coarse_learning":False')
    src = src.replace(
        '"persistent fine pattern memory","persistent coarse memory","incremental coarse update per new outcome","coarse FAVOR/AVOID/NEUTRAL as primary research hint","fine pattern fallback when coarse sample insufficient","best entry/horizon","failure taxonomy"',
        '"raw V2 market capture","all entry variants preserved","legacy coarse/pattern DB learning disabled","Core V2 entry/horizon learning","execution-learning validation","failure taxonomy"',
    )
    return src


def load_and_patch():
    path = os.path.join(ROOT, "market_research_recorder_v2.py")
    with open(path, "r", encoding="utf-8") as f:
        src = f.read()
    patched = patch_recorder_clean(src)
    compile(patched, path, "exec")
    return path, patched


def check():
    path, patched = load_and_patch()
    print(
        f"RECORDER_V2_CLEAN_CHECK_OK mode={MODE} return_model={v2.RETURN_MODEL} bytes={len(patched)}",
        flush=True,
    )


def run():
    path, patched = load_and_patch()
    print(
        f"RECORDER_V2_CLEAN_PATCH_OK mode={MODE} return_model={v2.RETURN_MODEL}",
        flush=True,
    )
    sys.argv = [path]
    ns = {
        "__name__": "__main__",
        "__file__": path,
        "__package__": None,
        "__cached__": None,
    }
    exec(compile(patched, path, "exec"), ns, ns)


if __name__ == "__main__":
    mode = sys.argv[1].strip().lower() if len(sys.argv) > 1 else "check"
    if mode == "check":
        check()
    elif mode == "recorder":
        run()
    else:
        raise SystemExit("usage: python recorder_v2_clean_launcher.py [check|recorder]")
