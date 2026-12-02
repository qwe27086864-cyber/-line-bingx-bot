diff --git a/execution_learning_v1.py b/execution_learning_v1.py
--- a/execution_learning_v1.py
+++ b/execution_learning_v1.py
@@
 FAMILY_STANDBY = int(os.getenv("EXEC_FAMILY_STANDBY", "4"))
+EXEC_FAMILY_SCHEMA = "EXEC_SIDE_EVENT_V2_FLAT_SPLIT"

 BINGX_BASE = "https://open-api.bingx.com"
 SERVICE_STARTED_AT = datetime.now(timezone.utc)
@@
 def pf(gp, gl):
     gp = float(gp or 0)
     gl = float(gl or 0)
     if gl <= 0:
         return 99.0 if gp > 0 else 0.0
     return gp / gl


+def execution_family_key(rule):
+    """Split explicit FLAT rules into an independent execution-only family namespace.
+
+    This affects ranking only inside execution_discovery_v1_* tables.
+    It never reads/writes core_discovery_family_state and cannot switch live cores.
+    """
+    side = str(rule.get("side") or "")
+    event_type = str(rule.get("event_type") or "")
+    if str(rule.get("trend") or "").upper() == "FLAT":
+        return f"FLAT|{side}|{event_type}"
+    return f"{side}|{event_type}"
+
+
 def candidate_from_row(row, specificity, dims):
     rule = {"event_type": row["event_type"], "side": row["side"]}
     for d in dims:
         rule[d] = row[d]
@@
     return {
         "candidate_id": cid,
-        "family_key": f"{row['side']}|{row['event_type']}",
+        "family_key": execution_family_key(rule),
         "specificity": specificity,
         "event_type": row["event_type"],
         "side": row["side"],
         "policy_id": policy_id,
@@
         "live_min_span_h": LIVE_MIN_SPAN_H,
         "policies": list(POLICIES),
         "groups": [g for g, _ in GROUPS],
+        "family_schema": EXEC_FAMILY_SCHEMA,
+        "flat_family_mode": "INDEPENDENT_EXECUTION_RANKING_ONLY",
     }
