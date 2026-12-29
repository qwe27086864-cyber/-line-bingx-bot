"""Original Paper V1/V4C/V5C discovery, isolated batch receipt.

Only the disposable rebuild PostgreSQL instance is permitted. This is not
a production learner, migration, model promotion, or historical replay.
The complete unchanged algorithm runs inside one transaction while capture
can keep writing on another connection. Receipt and mutations commit together.
"""
import copy
import hashlib
import json
import re
from psycopg import sql
from psycopg.rows import dict_row
import psycopg
import execution_learning_v5c_regime_memory as v5
from rebuild.journal import DSN, Rejected, encode, require, sha

INPUTS={
    "execution_learning_v1_outcomes":("event_id","side","policy_id"),
    "market_research_v8_outcomes":("event_id",),
    "execution_live_feedback_v1":("candidate_id","event_id","source_mode"),
}
OUTPUTS={
    "execution_discovery_v1_runs":("run_id",),
    "execution_discovery_v1_candidates":("candidate_id",),
    "execution_discovery_v1_history":("run_id","candidate_id"),
    "execution_regime_memory_v1":("candidate_id",),
}

class Learner:
    def __init__(self,schema,contract):
        require(bool(re.fullmatch(r"rb_[0-9a-f]{32}",schema)),"invalid disposable schema")
        self.schema=schema;self.contract=contract
        self.c=psycopg.connect(DSN,autocommit=True,row_factory=dict_row)
        try:
            row=self.c.execute("SELECT host(inet_server_addr()) h,inet_server_port() p,current_database() d,current_user u").fetchone()
            require(row=={"h":"127.0.0.1","p":55438,"d":"vst_rebuild_test","u":"rebuild_test_admin"},"disposable DB identity mismatch")
            with self.c.transaction():
                self.c.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(schema)))
                self.c.execute("SET TIME ZONE 'UTC'")
                require(self.c.execute("SELECT config FROM contract WHERE singleton").fetchone()=={"config":encode(vars(contract))},"unexpected journal contract")
                v5.base.init_db(self.c)
                v5.init_v5_tables(self.c)
                self.c.execute("""CREATE OR REPLACE VIEW market_research_v8_outcomes AS
                    SELECT o.id AS event_id,
                      to_timestamp((f.content::jsonb->>'observed_ms')::double precision/1000) AS finalized_at,
                      o.content::jsonb->>'event_type' AS event_type,
                      o.content::jsonb->>'pattern_key' AS pattern_key,
                      o.content::jsonb->'payload' AS payload
                    FROM outcomes o JOIN frames f ON f.seq=o.closed_seq""")
                self.c.execute("""CREATE TABLE IF NOT EXISTS learning_batch_receipts(
                    batch_id text PRIMARY KEY, run_id text NOT NULL UNIQUE,
                    source_hash text NOT NULL, receipt text NOT NULL)""")
        except BaseException:
            self.c.close()
            raise
    def close(self):
        self.c.close()
    def _manifest(self,tables):
        """Deterministic exact content hashes of isolated input/output tables."""
        result={}
        for name,keys in tables.items():
            table=sql.Identifier(self.schema,name)
            order=sql.SQL(",").join(sql.Identifier(k) for k in keys)
            query=sql.SQL("SELECT row_to_json(t)::text AS item FROM {} t ORDER BY {}").format(table,order)
            digest=hashlib.sha256();count=0
            with self.c.cursor(name="rb_manifest") as cur:
                cur.itersize=100
                cur.execute(query)
                for row in cur:
                    b=encode(json.loads(row["item"])).encode()
                    digest.update(str(len(b)).encode()+b":"+b)
                    count+=1
            result[name]={"rows":count,"sha256":digest.hexdigest()}
        return result
    def prepare(self):
        with self.c.transaction():
            self.c.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            manifest=self._manifest(INPUTS)
            return {"source":manifest,"source_hash":sha(encode(manifest))}
    def _save(self,batch_id,run_id,source_hash,receipt):
        self.c.execute("INSERT INTO learning_batch_receipts VALUES(%s,%s,%s,%s)",
                       (batch_id,run_id,source_hash,encode(receipt)))
    def run_batch(self,batch_id,expected_hash):
        require(isinstance(batch_id,str) and 0<len(batch_id)<=240 and isinstance(expected_hash,str)
                and bool(re.fullmatch(r"[0-9a-f]{64}",expected_hash)),"explicit batch identity/source hash required")
        # No HTTP, no status endpoint and no production model promotion.
        with v5.base.STATUS_LOCK:
            original_status=copy.deepcopy(v5.base.STATUS)
        try:
            with self.c.transaction():
                self.c.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
                lock=self.c.execute("SELECT pg_try_advisory_xact_lock(hashtext(%s),20261230) got",(self.schema,)).fetchone()
                require(lock["got"],"another learner owns this isolated epoch")
                old=self.c.execute("SELECT source_hash,receipt FROM learning_batch_receipts WHERE batch_id=%s",(batch_id,)).fetchone()
                if old:
                    require(old["source_hash"]==expected_hash,"batch retry source changed")
                    return json.loads(old["receipt"])
                before=self._manifest(INPUTS)
                require(sha(encode(before))==expected_hash,"source changed before transaction; create new batch")
                require(before["execution_learning_v1_outcomes"]["rows"]>0,"no isolated policy outcomes")
                prior=self._manifest(OUTPUTS)
                result=v5.base.run_discovery(self.c)
                require(isinstance(result,dict) and result.get("run_id") and not result.get("errors")
                        and "v4" in result and "v5_regime_memory" in result,"full original V1/V4/V5 chain incomplete")
                rid=result["run_id"]
                row=self.c.execute("SELECT finished_at,source_n,errors FROM execution_discovery_v1_runs WHERE run_id=%s",(rid,)).fetchone()
                require(row is not None and row["finished_at"] and not row["errors"]
                        and row["source_n"]==before["execution_learning_v1_outcomes"]["rows"],"source or original run evidence mismatch")
                require(self._manifest(INPUTS)==before,"learners may not mutate source evidence")
                after=self._manifest(OUTPUTS)
                require(after["execution_discovery_v1_runs"]["rows"]==prior["execution_discovery_v1_runs"]["rows"]+1,"unexpected discovery run count")
                clean=json.loads(json.dumps(result,default=str,allow_nan=False))
                receipt={"batch_id":batch_id,"run_id":rid,"algorithm_digest":self.contract.source_digest,"source_hash":expected_hash,
                         "inputs":before,"prior_outputs":prior,"outputs":after,"result":clean,
                         "provenance":"isolated_fixture_or_shadow_only","publish":False}
                self._save(batch_id,rid,expected_hash,receipt)
            return receipt
        except BaseException:
            # Original routines update in-memory health before SQL commit;
            # never expose that status as successfully committed on failure.
            with v5.base.STATUS_LOCK:
                v5.base.STATUS.clear();v5.base.STATUS.update(original_status)
            raise
