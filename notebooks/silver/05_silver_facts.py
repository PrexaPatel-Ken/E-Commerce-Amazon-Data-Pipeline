# Databricks notebook source
# MAGIC %md
# MAGIC # Phase 5 — Silver Facts (Galaxy Schema, PS-03)
# MAGIC Builds the Galaxy facts from DQ-gated Bronze:
# MAGIC fact_order_item (native item grain), fact_order (order grain),
# MAGIC fact_payment (transaction grain, refunds derived from REFUNDED payments),
# MAGIC fact_clickstream (wishlist events) and fact_shipment (CDC replay to latest
# MAGIC state, DELETED tombstones for deletes). Dimension keys resolve
# MAGIC point-in-time against the SCD2 dimensions (backdated events get the earliest
# MAGIC version; unresolvable references get the -1 unknown member).
# MAGIC All loads are MERGE-based and idempotent.

# COMMAND ----------

# DBTITLE 1,Configuration (shared loader)
%run ../bronze/00_config

# COMMAND ----------

import sys
sys.path.insert(0, f"{REPO_ROOT}/src/quality")
import dq_framework as dq
from dq_framework import apply_dq

SILVER_SCHEMA = f"{CFG['target']['catalog']}.{CFG['target']['schemas']['silver']}"
DQ_SCHEMA = f"{CFG['target']['catalog']}.{CFG['target']['schemas']['quarantine']}"
print(f"environment={ENVIRONMENT} | bronze={BRONZE_SCHEMA} | dq={DQ_SCHEMA} | silver={SILVER_SCHEMA}")

# COMMAND ----------

# DBTITLE 1,Fact DDLs + key resolution + MERGE loader
from pyspark.sql import functions as F
from pyspark.sql.window import Window

for ddl in [
    f"""CREATE TABLE IF NOT EXISTS {SILVER_SCHEMA}.fact_order (
        order_key BIGINT, order_id STRING, customer_key BIGINT, order_date_key INT,
        order_status STRING, order_item_count INT, gross_amount DOUBLE,
        discount_amount DOUBLE, tax_amount DOUBLE, shipping_amount DOUBLE,
        net_amount DOUBLE, channel_key BIGINT, _silver_loaded_at TIMESTAMP)""",
    f"""CREATE TABLE IF NOT EXISTS {SILVER_SCHEMA}.fact_order_item (
        order_item_key BIGINT, order_id STRING, order_item_id STRING, customer_key BIGINT,
        product_key BIGINT, order_date_key INT, promotion_key BIGINT, quantity INT,
        unit_price DOUBLE, discount_amount DOUBLE, tax_amount DOUBLE,
        line_total_amount DOUBLE, _silver_loaded_at TIMESTAMP)""",
    f"""CREATE TABLE IF NOT EXISTS {SILVER_SCHEMA}.fact_payment (
        payment_key BIGINT, transaction_id STRING, order_id STRING, customer_key BIGINT,
        payment_date_key INT, payment_method STRING, payment_status STRING,
        transaction_amount DOUBLE, refund_amount DOUBLE, _silver_loaded_at TIMESTAMP)""",
    f"""CREATE TABLE IF NOT EXISTS {SILVER_SCHEMA}.fact_clickstream (
        event_key BIGINT, event_id STRING, wishlist_event_id STRING, session_id STRING,
        customer_key BIGINT, product_key BIGINT, channel_key BIGINT, event_date_key INT,
        event_type STRING, event_timestamp TIMESTAMP, search_keyword STRING,
        page_url STRING, _silver_loaded_at TIMESTAMP)""",
    f"""CREATE TABLE IF NOT EXISTS {SILVER_SCHEMA}.fact_shipment (
        shipment_key BIGINT, shipment_id STRING, order_id STRING, customer_key BIGINT,
        shipment_status STRING, tracking_id STRING, delivery_date DATE,
        shipment_date_key INT, last_change_timestamp TIMESTAMP, event_sequence BIGINT,
        _silver_loaded_at TIMESTAMP)""",
]:
    spark.sql(ddl)
print("fact DDLs ready")


def resolve_dim_key(df, dim_table, bk_col, ts_col, key_col, out_key_col):
    """
    Point-in-time (SCD2) dimension key resolution for a fact source:
      1. the version whose validity window contains the event timestamp
      2. else the earliest version when the event predates the first window
         (backdated events resolve to the first known state)
      3. else -1 (unknown member — no dimension version exists at all)
    """
    d = (spark.table(dim_table)
         .select(F.col(bk_col).alias("_bk"), F.col(key_col).alias("_k"),
                 F.col("effective_start_date").alias("_st"),
                 F.col("effective_end_date").alias("_en"))
         .where(F.col("_bk") != "UNKNOWN"))
    exact = df.join(d, (df[bk_col] == d._bk)
                    & (df[ts_col] >= d._st)
                    & (d._en.isNull() | (df[ts_col] < d._en)), "left")
    w = Window.partitionBy("_bk").orderBy("_st")
    first_v = (d.withColumn("_rn", F.row_number().over(w)).where(F.col("_rn") == 1)
               .select(F.col("_bk").alias("_fbk"), F.col("_k").alias("_fk"),
                       F.col("_st").alias("_fst")))
    return (exact.join(first_v, df[bk_col] == first_v._fbk, "left")
            .withColumn(out_key_col, F.coalesce(
                F.col("_k"),
                F.when(F.col("_fk").isNotNull() & (df[ts_col] < F.col("_fst")), F.col("_fk")),
                F.lit(-1).cast("bigint")))
            .drop("_bk", "_k", "_st", "_en", "_fbk", "_fk", "_fst", "_rn"))


def load_fact(spark, silver_table, staged_df, on_col):
    """Idempotent MERGE fact load: update changed rows, insert new ones."""
    staged_df.createOrReplaceTempView("fact_stage")
    diff = " OR ".join(f"NOT (d.{c} <=> s.{c})" for c in staged_df.columns
                       if c != on_col and not c.startswith("_"))
    spark.sql(f"""
        MERGE INTO {silver_table} AS d
        USING fact_stage AS s
          ON d.{on_col} = s.{on_col}
        WHEN MATCHED AND ({diff}) THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)

print("resolve_dim_key / load_fact ready")

# COMMAND ----------

# DBTITLE 1,fact_order_item (item grain)
#   unit_price = order_amount / quantity; promotion/channel keys = -1
#   (not carried by the source events; documented)
def load_fact_order_item():
    orders_valid, _ = apply_dq(spark, spark.table(f"{BRONZE_SCHEMA}.bronze_stream_orders"),
                               "bronze_stream_orders", BRONZE_SCHEMA)
    staged = (resolve_dim_key(orders_valid, f"{SILVER_SCHEMA}.dim_customer",
                              "customer_id", "order_timestamp", "customer_key", "customer_key")
              .transform(lambda df: resolve_dim_key(df, f"{SILVER_SCHEMA}.dim_product",
                                                    "product_id", "order_timestamp", "product_key", "product_key"))
              .select(
                  F.xxhash64("event_id").alias("order_item_key"),
                  "order_id",
                  F.col("event_id").alias("order_item_id"),
                  "customer_key", "product_key",
                  F.date_format("order_timestamp", "yyyyMMdd").cast("int").alias("order_date_key"),
                  F.lit(-1).cast("bigint").alias("promotion_key"),
                  "quantity",
                  (F.col("order_amount") / F.col("quantity")).alias("unit_price"),
                  F.lit(0.0).alias("discount_amount"),   # not provided by source
                  F.lit(0.0).alias("tax_amount"),         # not provided by source
                  F.col("order_amount").alias("line_total_amount"),
                  F.current_timestamp().alias("_silver_loaded_at")))
    load_fact(spark, f"{SILVER_SCHEMA}.fact_order_item", staged, "order_item_key")

load_fact_order_item()
print(f"fact_order_item rows: {spark.table(f'{SILVER_SCHEMA}.fact_order_item').count():,}")

# COMMAND ----------

# DBTITLE 1,fact_order (order grain)
#   order_status / customer from the latest item event of the order;
#   discount / tax / shipping = 0.0 (not provided by source; documented)
def load_fact_order():
    orders_valid, _ = apply_dq(spark, spark.table(f"{BRONZE_SCHEMA}.bronze_stream_orders"),
                               "bronze_stream_orders", BRONZE_SCHEMA)
    agg = (orders_valid.groupBy("order_id")
           .agg(F.max("order_timestamp").alias("_ord_ts"),
                F.max_by("customer_id", "order_timestamp").alias("customer_id"),
                F.max_by("order_status", "order_timestamp").alias("order_status"),
                F.count(F.lit(1)).alias("order_item_count"),
                F.sum("order_amount").alias("gross_amount")))
    staged = (resolve_dim_key(agg, f"{SILVER_SCHEMA}.dim_customer",
                              "customer_id", "_ord_ts", "customer_key", "customer_key")
              .select(
                  F.xxhash64("order_id").alias("order_key"),
                  "order_id", "customer_key",
                  F.date_format("_ord_ts", "yyyyMMdd").cast("int").alias("order_date_key"),
                  "order_status", "order_item_count", "gross_amount",
                  F.lit(0.0).alias("discount_amount"),
                  F.lit(0.0).alias("tax_amount"),
                  F.lit(0.0).alias("shipping_amount"),
                  F.col("gross_amount").alias("net_amount"),
                  F.lit(-1).cast("bigint").alias("channel_key"),   # no channel data source
                  F.current_timestamp().alias("_silver_loaded_at")))
    load_fact(spark, f"{SILVER_SCHEMA}.fact_order", staged, "order_id")

load_fact_order()
print(f"fact_order rows: {spark.table(f'{SILVER_SCHEMA}.fact_order').count():,}")
display(spark.sql(f"""
    SELECT order_status, COUNT(*) AS orders, ROUND(SUM(net_amount), 2) AS net_amount
    FROM {SILVER_SCHEMA}.fact_order GROUP BY order_status ORDER BY orders DESC
"""))

# COMMAND ----------

# DBTITLE 1,fact_payment (refunds derived)
def load_fact_payment():
    tx_valid, _ = apply_dq(spark, spark.table(f"{BRONZE_SCHEMA}.bronze_stream_transactions"),
                           "bronze_stream_transactions", BRONZE_SCHEMA)
    staged = (resolve_dim_key(tx_valid, f"{SILVER_SCHEMA}.dim_customer",
                              "customer_id", "transaction_timestamp",
                              "customer_key", "customer_key")
              .select(
                  F.xxhash64("transaction_id").alias("payment_key"),
                  "transaction_id", "order_id", "customer_key",
                  F.date_format("transaction_timestamp", "yyyyMMdd").cast("int").alias("payment_date_key"),
                  "payment_method", "payment_status", "transaction_amount",
                  F.when(F.col("payment_status") == "REFUNDED", F.col("transaction_amount"))
                   .otherwise(F.lit(0.0)).alias("refund_amount"),
                  F.current_timestamp().alias("_silver_loaded_at")))
    load_fact(spark, f"{SILVER_SCHEMA}.fact_payment", staged, "payment_key")

load_fact_payment()
print(f"fact_payment rows: {spark.table(f'{SILVER_SCHEMA}.fact_payment').count():,}")
display(spark.sql(f"""
    SELECT payment_status, COUNT(*) AS payments,
           ROUND(SUM(transaction_amount), 2) AS amount,
           ROUND(SUM(refund_amount), 2) AS refunded
    FROM {SILVER_SCHEMA}.fact_payment GROUP BY payment_status ORDER BY payments DESC
"""))

# COMMAND ----------

# DBTITLE 1,fact_clickstream (wishlist events)
#   session_id 'N/A' and null search/page columns — not carried by the source
def load_fact_clickstream():
    wl_valid, _ = apply_dq(spark, spark.table(f"{BRONZE_SCHEMA}.bronze_stream_clickstream"),
                           "bronze_stream_clickstream", BRONZE_SCHEMA)
    staged = (resolve_dim_key(wl_valid, f"{SILVER_SCHEMA}.dim_customer",
                              "customer_id", "event_timestamp",
                              "customer_key", "customer_key")
              .transform(lambda df: resolve_dim_key(df, f"{SILVER_SCHEMA}.dim_product",
                                                    "product_id", "event_timestamp",
                                                    "product_key", "product_key"))
              .select(
                  F.xxhash64("event_id").alias("event_key"),
                  "event_id", "wishlist_event_id",
                  F.lit("N/A").alias("session_id"),
                  "customer_key", "product_key",
                  F.lit(-1).cast("bigint").alias("channel_key"),
                  F.date_format("event_timestamp", "yyyyMMdd").cast("int").alias("event_date_key"),
                  F.col("activity_type").alias("event_type"),
                  "event_timestamp",
                  F.lit(None).cast("string").alias("search_keyword"),
                  F.lit(None).cast("string").alias("page_url"),
                  F.current_timestamp().alias("_silver_loaded_at")))
    load_fact(spark, f"{SILVER_SCHEMA}.fact_clickstream", staged, "event_key")

load_fact_clickstream()
print(f"fact_clickstream rows: {spark.table(f'{SILVER_SCHEMA}.fact_clickstream').count():,}")

# COMMAND ----------

# DBTITLE 1,fact_shipment (CDC replay)
#   - highest event_sequence wins; operation 'D' -> 'DELETED' tombstone
#   - order_id / customer_id / delivery_date / fallback tracking enriched
#     from the master shipment snapshot
def load_fact_shipment():
    cdc_valid, _ = apply_dq(spark, spark.table(f"{BRONZE_SCHEMA}.bronze_cdc_shipments"),
                            "bronze_cdc_shipments", BRONZE_SCHEMA)
    snap_valid, _ = apply_dq(spark, spark.table(f"{BRONZE_SCHEMA}.bronze_master_shipments"),
                             "bronze_master_shipments", BRONZE_SCHEMA)
    w = Window.partitionBy("shipment_id").orderBy(F.col("event_sequence").desc())
    latest = (cdc_valid.withColumn("_rn", F.row_number().over(w))
              .where(F.col("_rn") == 1).drop("_rn"))
    sh = (latest.alias("c")
          .join(snap_valid.select("shipment_id", "order_id", "customer_id", "tracking_id",
                                  "delivery_date").alias("s2"),
                F.col("c.shipment_id") == F.col("s2.shipment_id"), "left")
          .select(
              F.col("c.shipment_id"), F.col("s2.order_id"), F.col("s2.customer_id"),
              F.when(F.col("c.operation") == "D", F.lit("DELETED"))
               .otherwise(F.col("c.new_status")).alias("shipment_status"),
              F.coalesce(F.col("c.new_tracking_id"), F.col("s2.tracking_id")).alias("tracking_id"),
              F.col("s2.delivery_date"), F.col("c.event_timestamp"), F.col("c.event_sequence")))
    staged = (resolve_dim_key(sh, f"{SILVER_SCHEMA}.dim_customer",
                              "customer_id", "event_timestamp",
                              "customer_key", "customer_key")
              .select(
                  F.xxhash64("shipment_id").alias("shipment_key"),
                  "shipment_id", "order_id", "customer_key",
                  "shipment_status", "tracking_id", "delivery_date",
                  F.date_format("event_timestamp", "yyyyMMdd").cast("int").alias("shipment_date_key"),
                  F.col("event_timestamp").alias("last_change_timestamp"),
                  "event_sequence",
                  F.current_timestamp().alias("_silver_loaded_at")))
    load_fact(spark, f"{SILVER_SCHEMA}.fact_shipment", staged, "shipment_id")

load_fact_shipment()
print(f"fact_shipment rows: {spark.table(f'{SILVER_SCHEMA}.fact_shipment').count():,}")
display(spark.sql(f"""
    SELECT shipment_status, COUNT(*) AS shipments
    FROM {SILVER_SCHEMA}.fact_shipment GROUP BY shipment_status ORDER BY shipments DESC
"""))

# COMMAND ----------

# DBTITLE 1,Validation & idempotency
FACTS = ["fact_order", "fact_order_item", "fact_payment", "fact_clickstream", "fact_shipment"]

print("=== Silver fact counts ===")
counts_before = {}
for t in FACTS:
    counts_before[t] = spark.table(f"{SILVER_SCHEMA}.{t}").count()
    print(f"{t}: {counts_before[t]:,} rows")

print("\n=== Business-key uniqueness ===")
for t, k in [("fact_order", "order_id"), ("fact_order_item", "order_item_key"),
             ("fact_payment", "payment_key"), ("fact_clickstream", "event_key"),
             ("fact_shipment", "shipment_id")]:
    dup = spark.sql(f"""
        SELECT COUNT(*) AS n FROM (
            SELECT {k} FROM {SILVER_SCHEMA}.{t} GROUP BY {k} HAVING COUNT(*) > 1)
    """).first()["n"]
    assert dup == 0, f"{t}: {dup} duplicated {k} values"
    print(f"{t}: no duplicate {k}")

print("\n=== Unknown-member (-1) resolution rates ===")
display(spark.sql(f"""
    SELECT 'fact_order' AS fact,
            SUM(CASE WHEN customer_key = -1 THEN 1 ELSE 0 END) AS unknown_customer,
            CAST(NULL AS BIGINT) AS unknown_product, COUNT(*) AS total
            FROM {SILVER_SCHEMA}.fact_order
    UNION ALL SELECT 'fact_order_item',
            SUM(CASE WHEN customer_key = -1 THEN 1 ELSE 0 END),
            SUM(CASE WHEN product_key = -1 THEN 1 ELSE 0 END), COUNT(*)
            FROM {SILVER_SCHEMA}.fact_order_item
    UNION ALL SELECT 'fact_payment',
            SUM(CASE WHEN customer_key = -1 THEN 1 ELSE 0 END), CAST(NULL AS BIGINT), COUNT(*)
            FROM {SILVER_SCHEMA}.fact_payment
    UNION ALL SELECT 'fact_clickstream',
            SUM(CASE WHEN customer_key = -1 THEN 1 ELSE 0 END),
            SUM(CASE WHEN product_key = -1 THEN 1 ELSE 0 END), COUNT(*)
            FROM {SILVER_SCHEMA}.fact_clickstream
    UNION ALL SELECT 'fact_shipment',
            SUM(CASE WHEN customer_key = -1 THEN 1 ELSE 0 END), CAST(NULL AS BIGINT), COUNT(*)
            FROM {SILVER_SCHEMA}.fact_shipment
"""))

print("\n=== Cross-fact consistency: fact_order_item vs fact_order ===")
item_sum = spark.sql(f"SELECT SUM(line_total_amount) AS s FROM {SILVER_SCHEMA}.fact_order_item").first()["s"]
order_sum = spark.sql(f"SELECT SUM(gross_amount) AS s FROM {SILVER_SCHEMA}.fact_order").first()["s"]
assert abs(item_sum - order_sum) < 0.01, f"Amount mismatch: items {item_sum} vs orders {order_sum}"
print(f"SUM(line_total) = SUM(gross) = {order_sum:,.2f} — consistent")

print("\n=== Idempotency: re-run all fact loads ===")
load_fact_order_item()
load_fact_order()
load_fact_payment()
load_fact_clickstream()
load_fact_shipment()
for t in FACTS:
    after = spark.table(f"{SILVER_SCHEMA}.{t}").count()
    assert after == counts_before[t], f"Idempotency violated for {t}: {counts_before[t]:,} -> {after:,}"
    print(f"{t}: {counts_before[t]:,} -> {after:,} rows (growth=0)")
print("all fact loads idempotent")
