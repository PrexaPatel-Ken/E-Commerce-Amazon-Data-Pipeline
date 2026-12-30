# Databricks notebook source
# MAGIC %md
# MAGIC # Phase 3 — Bronze CDC / API / Batch Ingestion (PS-03)
# MAGIC Watermark-driven incremental reads from the read-only source schema,
# MAGIC idempotent insert-only MERGE on (_event_id, _batch_id, _ingested_at).
# MAGIC CDC keeps operation/sequence metadata untouched (dedup + out-of-order handling
# MAGIC belongs to the DQ/Silver layer); API sources preserve full payloads with
# MAGIC audit metadata; batch sources ingest incrementally by landing timestamp.

# COMMAND ----------

# DBTITLE 1,Configuration (shared loader)
# MAGIC %run ./00_config

# COMMAND ----------

# DBTITLE 1,Control + audit tables (shared with streaming notebook)
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {CONTROL_TABLE} (
        source_table STRING, last_watermark TIMESTAMP, last_run_timestamp TIMESTAMP, rows_last_run BIGINT
    )
""")
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {RUN_LOG} (
        run_id STRING, environment STRING, layer STRING, pattern STRING,
        source_table STRING, target_table STRING,
        rows_read BIGINT, rows_merged BIGINT, status STRING,
        started_at TIMESTAMP, finished_at TIMESTAMP
    )
""")

# COMMAND ----------

# DBTITLE 1,Incremental ingestion (CDC / API / batch / master)
from pyspark.sql import functions as F
import uuid, datetime

RUN_ID = str(uuid.uuid4())
STARTED = datetime.datetime.now(datetime.UTC)

BRONZE_SOURCES = [
    # (source table, bronze table, business-id column, source system)
    # master snapshots (SCD source-of-truth pools; DQ gate dedupes later copies —
    # the ~2% duplicate injections land here by design and are quarantined by the
    # duplicate_business_key rule, never silently entering Silver)
    ("source_customers",           "bronze_master_customers",      "customer_id", "master"),
    ("source_products",            "bronze_master_products",       "product_id",  "master"),
    ("source_shipments",           "bronze_master_shipments",      "shipment_id", "master"),
    ("source_shipment_cdc_events", "bronze_cdc_shipments",        "change_id",   "cdc"),
    ("source_products_api",        "bronze_api_products",         "product_id",  "api"),
    ("source_customers_api",       "bronze_api_customers",        "customer_id", "api"),
    ("source_vendor_catalog",      "bronze_batch_vendor_catalog", "catalog_id",  "batch"),
    ("source_inventory",           "bronze_batch_inventory",      "inventory_id","batch"),
    ("source_vendor_offers",       "bronze_batch_vendor_offers",  "offer_id",    "batch"),
    ("source_coupons",             "bronze_batch_coupons",         "coupon_id",   "batch"),
    ("source_vendors",             "bronze_batch_vendors",         "vendor_id",   "batch"),
]

def log_run(pattern, source_table, target_table, rows_read, rows_merged, status):
    spark.sql(f"""
        INSERT INTO {RUN_LOG} VALUES
        ('{RUN_ID}', '{ENVIRONMENT}', 'bronze', '{pattern}', '{source_table}', '{target_table}',
         {rows_read}, {rows_merged}, '{status}',
         CAST('{STARTED.strftime('%Y-%m-%d %H:%M:%S.%f')}' AS TIMESTAMP), current_timestamp())
    """)

def upsert_control(source_table, watermark, rows_merged):
    wm_expr = ("CAST(NULL AS TIMESTAMP)" if watermark is None
               else f"CAST('{watermark.strftime('%Y-%m-%d %H:%M:%S.%f')}' AS TIMESTAMP)")
    spark.sql(f"""SELECT '{source_table}' AS source_table, {wm_expr} AS last_watermark,
               current_timestamp() AS last_run_timestamp, {rows_merged} AS rows_last_run"""
    ).createOrReplaceTempView("control_stage")
    spark.sql(f"""
        MERGE INTO {CONTROL_TABLE} AS c USING control_stage AS s
        ON c.source_table = s.source_table
        WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *
    """)

def _table_exists(fqn: str) -> bool:
    # Eager existence check: on Spark Connect (serverless), spark.table() is LAZY and
    # does NOT raise for a missing table, so a try/except around it always returns
    # True. catalog.tableExists resolves eagerly and returns the correct result.
    return spark.catalog.tableExists(fqn)

def run_incremental(src_table: str, target_table: str, id_col: str, sys_name: str) -> dict:
    target_fqn = f"{BRONZE_SCHEMA}.{target_table}"
    ctl = spark.sql(f"SELECT last_watermark FROM {CONTROL_TABLE} WHERE source_table = '{src_table}'").first()
    watermark = ctl["last_watermark"] if ctl else None
    before = spark.table(target_fqn).count() if _table_exists(target_fqn) else 0

    src = spark.table(f"{SRC_SCHEMA}.{src_table}")
    ts_cols = [c for c in ("updated_at", "event_timestamp", "last_updated") if c in src.columns]
    ts_expr = F.coalesce(*[F.col(c) for c in ts_cols], F.col("ingestion_timestamp")) if ts_cols else F.col("ingestion_timestamp")
    staged = src.select(
        *[F.col(c) for c in src.columns],
        F.lit(sys_name).alias("_source_system"),
        F.col("generation_batch_id").alias("_batch_id"),
        F.col(id_col).alias("_event_id"),
        F.col("ingestion_timestamp").alias("_ingested_at"),
        ts_expr.alias("_source_event_timestamp"),
        F.current_timestamp().alias("_bronze_ingested_at"),
    )
    if watermark is not None:
        staged = staged.where(F.col("_ingested_at") > F.lit(watermark))
    v = f"inc_{src_table}"
    staged.createOrReplaceTempView(v)
    rows_read = staged.count()
    spark.sql(f"CREATE TABLE IF NOT EXISTS {target_fqn} AS SELECT * FROM {v}")

    spark.sql(f"""
        MERGE INTO {target_fqn} AS t USING {v} AS s
        ON t._event_id <=> s._event_id AND t._batch_id <=> s._batch_id AND t._ingested_at <=> s._ingested_at
        WHEN NOT MATCHED THEN INSERT *
    """)
    after = spark.table(target_fqn).count()
    rows_merged = after - before
    wm = staged.agg(F.max("_ingested_at").alias("m")).first()["m"] if rows_read > 0 else watermark
    upsert_control(src_table, wm, rows_merged)
    log_run(sys_name, src_table, target_table, rows_read, rows_merged, "SUCCESS")
    return {"source": src_table, "pattern": sys_name, "target": target_table,
            "rows_read": rows_read, "rows_merged": rows_merged, "bronze_rows": after}

results = []
try:
    for s, t, i, sy in BRONZE_SOURCES:
        results.append(run_incremental(s, t, i, sy))
        print(results[-1])
except Exception as e:
    print(f"FATAL — Bronze CDC/API/batch stopped: {type(e).__name__}: {e}")
    raise

# COMMAND ----------

# DBTITLE 1,Validate: source ⊆ bronze (completeness) + idempotency of incremental read
all_ok = True
for src_t, tgt_t, id_col, _ in BRONZE_SOURCES:
    missing = spark.sql(f"""
        SELECT COUNT(*) AS n FROM (
            SELECT CONCAT_WS('||', {id_col}, generation_batch_id, CAST(ingestion_timestamp AS STRING)) AS k
            FROM {SRC_SCHEMA}.{src_t}
            EXCEPT
            SELECT CONCAT_WS('||', _event_id, _batch_id, CAST(_ingested_at AS STRING)) AS k
            FROM {BRONZE_SCHEMA}.{tgt_t})
    """).first()["n"]
    b = spark.table(f"{BRONZE_SCHEMA}.{tgt_t}").count()
    ok = missing == 0
    all_ok &= ok
    print(f"{'OK ' if ok else 'FAIL'} {tgt_t}: bronze_rows={b:,} missing_from_bronze={missing}")
assert all_ok, "Bronze completeness validation failed"
display(spark.createDataFrame(results))
