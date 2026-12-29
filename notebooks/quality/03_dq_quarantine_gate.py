# Databricks notebook source
# MAGIC %md
# MAGIC # Phase 4 — Data Quality Gate & Quarantine (PS-03)
# MAGIC Evaluates every Bronze table against its ruleset (mandatory -> dedupe ->
# MAGIC domain -> range -> FK -> business). Invalid rows are quarantined in
# MAGIC `quarantine.bad_records` (original JSON payload, first failed rule),
# MAGIC per-rule outcomes in `quarantine.quality_rule_results`, run summaries in
# MAGIC `audit.dq_run_summary`. Silver loads must read only gate-valid rows.
# MAGIC Reprocessing: `reprocess_pending()` after fixing the upstream issue;
# MAGIC every action logged in `quarantine.reprocessing_history`.
# MAGIC Status lifecycle: PENDING -> REPROCESSED | REJECTED (manual only).

# COMMAND ----------

# DBTITLE 1,Configuration (shared loader)
%run ../bronze/00_config

# COMMAND ----------

# DBTITLE 1,Run the DQ gate over all Bronze tables
import sys
sys.path.insert(0, f"{REPO_ROOT}/src/quality")
from dq_framework import run_dq_gate, reprocess_pending, RULESETS

DQ_SCHEMA = f"{CFG['target']['catalog']}.{CFG['target']['schemas']['quarantine']}"
results = run_dq_gate(spark, BRONZE_SCHEMA, DQ_SCHEMA, AUDIT_SCHEMA)
display(spark.createDataFrame(results))

# COMMAND ----------

# DBTITLE 1,Quarantine overview (re-run after any gate)
display(spark.sql(f"""
    SELECT bronze_table, failed_rule, processing_status, COUNT(*) AS records
    FROM {DQ_SCHEMA}.bad_records
    GROUP BY bronze_table, failed_rule, processing_status
    ORDER BY bronze_table, records DESC
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC **Reprocessing** (run a cell like this after the underlying issue is fixed):
# MAGIC `reprocess_pending(spark, DQ_SCHEMA, BRONZE_SCHEMA, "bronze_stream_orders", "late-arriving master re-delivered")`

# COMMAND ----------
