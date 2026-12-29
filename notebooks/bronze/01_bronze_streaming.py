# Databricks notebook source
# MAGIC %md
# MAGIC # Phase 3 — Bronze Streaming Ingestion (PS-03)
# MAGIC True Delta-to-Delta Structured Streaming with `availableNow` trigger
# MAGIC (serverless-compatible), checkpointed per source under the bronze volume,
# MAGIC idempotent insert-only MERGE on (_event_id, _batch_id, _ingested_at).
# MAGIC Duplicate event_ids from the source are preserved untouched (dedup belongs to the DQ/Silver layer).
# MAGIC Re-runs and restart recovery never duplicate rows (validated in DEV).

# COMMAND ----------

# DBTITLE 1,Configuration (shared loader)
# MAGIC %run ./00_config

# COMMAND ----------

# DBTITLE 1,Control + audit tables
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

# DBTITLE 1,Streaming ingestion (availableNow + checkpoint + idempotent MERGE)
from pyspark.sql import functions as F
import uuid, datetime

RUN_ID = str(uuid.uuid4())
STARTED = datetime.datetime.now(datetime.UTC)

STREAMING_SOURCES = [
    ("source_orders_events",       "bronze_stream_orders"),
    ("source_transactions_events", "bronze_stream_transactions"),
    ("source_wishlist_events",     "bronze_stream_clickstream"),
    # 0 rows in DEV by design: table landed empty, ready for future live appends
    ("source_shipments_events",    "bronze_stream_shipments_events"),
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

def run_streaming(src_table: str, target_table: str) -> dict:
    target_fqn = f"{BRONZE_SCHEMA}.{target_table}"
    ckpt = f"{CKPT_ROOT}/{src_table}"
    before = spark.table(target_fqn).count() if _table_exists(target_fqn) else 0

    # Pre-create target with the staged schema (works for empty sources too)
    src = spark.table(f"{SRC_SCHEMA}.{src_table}")
    (src.select(
        *[F.col(c) for c in src.columns],
        F.lit("streaming").alias("_source_system"),
        F.col("generation_batch_id").alias("_batch_id"),
        F.col("event_id").alias("_event_id"),
        F.col("ingestion_timestamp").alias("_ingested_at"),
        F.col("event_timestamp").alias("_source_event_timestamp"),
        F.current_timestamp().alias("_bronze_ingested_at"),
    ).limit(0).createOrReplaceTempView("pre_create"))
    spark.sql(f"CREATE TABLE IF NOT EXISTS {target_fqn} AS SELECT * FROM pre_create")

    # NOTE: audit columns are added INSIDE foreachBatch — the batch DataFrame
    # arrives with the raw source schema.
    def merge_batch(df, batch_id):
        staged = df.select(
            *[F.col(c) for c in df.columns],
            F.lit("streaming").alias("_source_system"),
            F.col("generation_batch_id").alias("_batch_id"),
            F.col("event_id").alias("_event_id"),
            F.col("ingestion_timestamp").alias("_ingested_at"),
            F.col("event_timestamp").alias("_source_event_timestamp"),
            F.current_timestamp().alias("_bronze_ingested_at"),
        )
        v = f"ss_batch_{src_table}"
        staged.createOrReplaceTempView(v)
        spark.sql(f"""
            MERGE INTO {target_fqn} AS t USING {v} AS s
            ON t._event_id <=> s._event_id AND t._batch_id <=> s._batch_id AND t._ingested_at <=> s._ingested_at
            WHEN NOT MATCHED THEN INSERT *
        """)

    q = (spark.readStream.table(f"{SRC_SCHEMA}.{src_table}")
         .writeStream.format("delta")
         .trigger(availableNow=True)
         .option("checkpointLocation", ckpt)
         .foreachBatch(merge_batch)
         .start())
    q.awaitTermination()

    after = spark.table(target_fqn).count()
    rows_merged = after - before
    wm = spark.table(f"{SRC_SCHEMA}.{src_table}").agg(F.max("ingestion_timestamp").alias("m")).first()["m"]
    upsert_control(src_table, wm, rows_merged)
    log_run("streaming", src_table, target_table, rows_merged, rows_merged, "SUCCESS")
    return {"source": src_table, "target": target_table, "rows_merged": rows_merged, "bronze_rows": after}

results = []
try:
    for s, t in STREAMING_SOURCES:
        results.append(run_streaming(s, t))
        print(results[-1])
except Exception as e:
    print(f"FATAL — Bronze streaming stopped: {type(e).__name__}: {e}")
    raise

# COMMAND ----------

# DBTITLE 1,Validate: source ⊆ bronze (completeness)
all_ok = True
for src_t, tgt_t in STREAMING_SOURCES:
    missing = spark.sql(f"""
        SELECT COUNT(*) AS n FROM (
            SELECT CONCAT_WS('||', event_id, generation_batch_id, CAST(ingestion_timestamp AS STRING)) AS k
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
