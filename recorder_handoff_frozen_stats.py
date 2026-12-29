"""Isolated candidate hardening: leave four retired Market learning tables frozen.
This wrapper requires the original cooperative handoff proof AND a least-
privilege login. It is not a first-legacy-export solution or a deploy script.
"""
import ast
import os
import signal
import sys
import threading
from handoff_safety import HandoffAbort, RestoreRejected, restore_checkpoint, take_writer, require_writer, MARKET_LOCK
from market_handoff_manifest import capture_runtime, consume_drain, seal_drain
from recorder_handoff_v1 import candidate_source, replace_one

AUDIT_TABLES = (
    "market_research_v8_pattern_stats",
    "market_research_coarse_stats",
    "market_research_coarse_modifiers",
    "market_research_coarse_meta",
)
RETIRED_FUNCTIONS = {
    "coarse_tables", "coarse_backfill_full", "coarse_update_event",
    "coarse_reload", "coarse_hint", "pattern_hint",
}

def frozen_source():
    path, source = candidate_source()
    # Retired table DDL is unnecessary: absence must block startup rather
    # than silently create an empty table or accidentally lose audit history.
    lines = source.splitlines(keepends=True)
    defs = [x for x in lines if 'create table if not exists market_research_v8_pattern_stats(' in x]
    if len(defs) != 1:
        raise HandoffAbort("unexpected legacy pattern DDL")
    source = replace_one(source, defs[0], "")
    source = replace_one(source, "    coarse_tables()\n", "")
    source = replace_one(source, '    if not DBURL:log("FINAL_DB_DISABLED",{"reason":"DATABASE_URL_missing"});return\n',
                          '    if not DBURL:raise HandoffAbort("database required")\n'
                          '    assert_frozen_stats(dbc(),HANDOFF_LEGACY_STATS_SCHEMA)\n')
    # Remove dead legacy routines entirely. If the actual version reintroduces
    # any caller, static validation fails instead of changing behavior silently.
    tree = ast.parse(source)
    retired = [n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name in RETIRED_FUNCTIONS]
    if {n.name for n in retired} != RETIRED_FUNCTIONS:
        raise HandoffAbort("unexpected retired function inventory")
    tree.body = [n for n in tree.body if n not in retired]
    if any(isinstance(n,ast.Name) and n.id in RETIRED_FUNCTIONS for n in ast.walk(tree)):
        raise HandoffAbort("retired learning routine remains reachable")
    for n in ast.walk(tree):
        if isinstance(n,ast.Constant) and isinstance(n.value,str):
            low=n.value.lower()
            if any(t in low for t in AUDIT_TABLES):
                if not low.lstrip().startswith("select"):
                    raise HandoffAbort("retired table non-SELECT reference")
    source=ast.unparse(tree)+"\n"
    compile(source,path,"exec")
    return path,source

def assert_frozen_stats(c, schema):
    """Metadata-only, no scan, writes, grants or revokes.

    Check the exact current login, ownership and effective privileges rather
    than trusting a user-supplied assertion. Table/column grants through PUBLIC
    or inherited roles are visible to PostgreSQL's privilege predicates.
    This does not constrain other existing sessions or privileged operators.
    """
    if not schema or not isinstance(schema,str):
        raise HandoffAbort("explicit expected audit schema required")
    me=c.execute("""SELECT current_user=session_user, current_schema()=%s,
        NOT (rolsuper OR rolcreaterole OR rolcreatedb OR rolbypassrls),
        NOT pg_has_role(current_user,(SELECT datdba FROM pg_database
             WHERE datname=current_database()),'MEMBER')
        FROM pg_roles WHERE rolname=current_user""",(schema,)).fetchone()
    if not me or not all(me):
        raise HandoffAbort("audit fence requires a distinct least-privilege login")
    for table in AUDIT_TABLES:
        row=c.execute("""SELECT t.oid, t.relkind,
          to_regclass(%s)=t.oid,
          NOT pg_has_role(current_user,t.relowner,'MEMBER'),
          NOT pg_has_role(current_user,n.nspowner,'MEMBER'),
          NOT has_table_privilege(current_user,t.oid,'INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER'),
          NOT has_any_column_privilege(current_user,t.oid,'INSERT,UPDATE,REFERENCES'),
          has_table_privilege(current_user,t.oid,'SELECT')
          FROM pg_class t JOIN pg_namespace n ON n.oid=t.relnamespace
          WHERE n.nspname=%s AND t.relname=%s""",(table,schema,table)).fetchone()
        if not row or row[1]!="r" or not all(row[2:]):
            raise HandoffAbort("retired table missing, shadowed, owned or writable: "+table)
    return True

def main():
    path,source=frozen_source()
    if sys.argv[1:]==["check"]:
        print("MARKET_FROZEN_STATS_STATIC_OK");return
    if sys.argv[1:]!=["run"]:
        raise SystemExit("check or run required")
    import psycopg
    schema=os.environ.get("HANDOFF_LEGACY_STATS_SCHEMA")
    stop=threading.Event()
    signal.signal(signal.SIGTERM,lambda *_:stop.set())
    signal.signal(signal.SIGINT,lambda *_:stop.set())
    with psycopg.connect(os.environ["DATABASE_URL"],autocommit=True,connect_timeout=5) as c:
        assert_frozen_stats(c,schema)
        take_writer(c,MARKET_LOCK)
        ns={"__name__":"__main__","__file__":path,"HANDOFF_CONN":c,"HANDOFF_STOP":stop,
            "HandoffAbort":HandoffAbort,"RestoreRejected":RestoreRejected,
            "restore_checkpoint":restore_checkpoint,"require_writer":require_writer,
            "capture_runtime":capture_runtime,"consume_drain":consume_drain,"seal_drain":seal_drain,
            "assert_frozen_stats":assert_frozen_stats,"HANDOFF_LEGACY_STATS_SCHEMA":schema}
        exec(compile(source,path,"exec"),ns,ns)

if __name__=="__main__":
    main()
