"""Additional isolated PG tests; no production DSN or exchange requests."""
import json
import os
import subprocess
import sys
import time
import unittest
from datetime import datetime, timezone
import psycopg
from handoff_safety import FOLLOW, restore_checkpoint

DSN = "host=127.0.0.1 port=55437 dbname=postgres user=handoff_test_admin connect_timeout=3"
LOCK = 525047991

def connection():
    c = psycopg.connect(DSN, autocommit=True)
    assert c.execute("SELECT host(inet_server_addr()), inet_server_port(), current_database()").fetchone() == ("127.0.0.1", 55437, "postgres")
    return c

class ProcessRecovery(unittest.TestCase):
    def test_killed_writer_rolls_back_and_releases_session_lease(self):
        table = "handoff_crash_" + str(time.time_ns())
        with connection() as c:
            c.execute(f"CREATE TABLE {table}(id text PRIMARY KEY, payload jsonb)")
            c.execute(f"INSERT INTO {table} VALUES ('old', '{{\"stable\":true}}')")
            child = subprocess.Popen(
                [sys.executable, "-u", "-c", """
import sys, time
import psycopg
c=psycopg.connect(sys.argv[1],autocommit=True)
assert c.execute("SELECT pg_try_advisory_lock(%s)", (int(sys.argv[2]),)).fetchone()[0]
with c.transaction():
    c.execute("UPDATE " + sys.argv[3] + " SET payload='{}' WHERE id='old'")
    c.execute("INSERT INTO " + sys.argv[3] + " VALUES ('new','{}')")
    print('LOCK_AND_TRANSACTION_READY',flush=True)
    time.sleep(60)
""", DSN, str(LOCK), table],
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            try:
                import select
                ready,_,_=select.select([child.stdout],[],[],10)
                self.assertTrue(ready)
                self.assertEqual(child.stdout.readline().strip(),"LOCK_AND_TRANSACTION_READY")
                self.assertFalse(c.execute("SELECT pg_try_advisory_lock(%s)",(LOCK,)).fetchone()[0])
                self.assertEqual(c.execute(f"SELECT id,payload FROM {table}").fetchall(),[("old",{"stable":True})])
            finally:
                child.kill()
                child.communicate(timeout=10)
            deadline=time.monotonic()+5
            while time.monotonic()<deadline:
                if c.execute("SELECT pg_try_advisory_lock(%s)",(LOCK,)).fetchone()[0]:
                    break
                time.sleep(.05)
            else:
                self.fail("session lease not released after killed writer")
            self.assertEqual(c.execute(f"SELECT id,payload FROM {table}").fetchall(),[("old",{"stable":True})])
            c.execute("SELECT pg_advisory_unlock(%s)",(LOCK,))
            c.execute(f"DROP TABLE {table}")

    def test_owned_rows_survive_old_login_revocation_in_disposable_pg(self):
        suffix=str(time.time_ns())
        old="synthetic_old_"+suffix
        new="synthetic_new_"+suffix
        tbl="synthetic_owned_"+suffix
        with connection() as c:
            c.execute(f"CREATE ROLE {old} LOGIN")
            c.execute(f"CREATE ROLE {new} LOGIN")
            c.execute(f"GRANT {old} TO {new}")
            c.execute(f"CREATE TABLE {tbl}(id integer PRIMARY KEY, value text)")
            c.execute(f"INSERT INTO {tbl} VALUES (1,'original')")
            c.execute(f"ALTER TABLE {tbl} OWNER TO {old}")
            try:
                with psycopg.connect(DSN,user=old,autocommit=True) as legacy:
                    self.assertEqual(legacy.execute(f"SELECT value FROM {tbl}").fetchone()[0],"original")
                with psycopg.connect(DSN,user=new,autocommit=True) as replacement:
                    c.execute(f"ALTER ROLE {old} NOLOGIN")
                    with self.assertRaises(psycopg.OperationalError):
                        psycopg.connect(DSN,user=old,autocommit=True)
                    self.assertEqual(replacement.execute(f"SELECT value FROM {tbl}").fetchone()[0],"original")
                    replacement.execute(f"INSERT INTO {tbl} VALUES(2,'new')")
                    self.assertEqual(replacement.execute(f"SELECT count(*) FROM {tbl}").fetchone()[0],2)
                    self.assertEqual(c.execute("SELECT pg_get_userbyid(relowner) FROM pg_class WHERE oid=%s::regclass",(tbl,)).fetchone()[0],old)
            finally:
                c.execute(f"DROP TABLE {tbl}")
                c.execute(f"DROP ROLE {new}")
                c.execute(f"DROP ROLE {old}")

    def test_2500_checkpoint_restore_preserves_all_identities_and_payloads(self):
        """Synthetic scale comparable by event count only, not production latency."""
        now = time.time()
        snapshot = {"entries":{"market":{"net":0.0,"mfe":0.0,"mae":0.0}}}
        n=2500
        with connection() as c:
            c.execute("CREATE TEMP TABLE checkpoint_scale(event_id text PRIMARY KEY,payload jsonb NOT NULL)")
            with c.transaction():
                with c.cursor() as cur:
                    for i in range(n):
                        ix=i%len(FOLLOW)
                        age=0 if ix==0 else FOLLOW[ix-1]*60+1
                        eid=f"synthetic-{i}"
                        e={"id":eid,"symbol":"TEST-USDT","_t0":now-age,"_next":max(0,ix-1),"entries":{"market":{"px":100}},"follow":{str(m):snapshot for m in FOLLOW[:ix]}}
                        cur.execute("INSERT INTO checkpoint_scale VALUES (%s,%s::jsonb)",(eid,json.dumps(e)))
            before=c.execute("SELECT md5(string_agg(event_id || payload::text, '' ORDER BY event_id)) FROM checkpoint_scale").fetchone()[0]
            fetched=c.execute("SELECT event_id,payload FROM checkpoint_scale ORDER BY event_id").fetchall()
            restored={eid:restore_checkpoint(eid,payload,now,15) for eid,payload in fetched}
            self.assertEqual(len(restored),n)
            self.assertEqual(set(restored),{eid for eid,_ in fetched})
            for eid,e in restored.items():
                self.assertEqual(e["_next"],len(e["follow"]))
            after=c.execute("SELECT md5(string_agg(event_id || payload::text, '' ORDER BY event_id)) FROM checkpoint_scale").fetchone()[0]
            self.assertEqual(before,after)

if __name__=="__main__":
    unittest.main(verbosity=2)
