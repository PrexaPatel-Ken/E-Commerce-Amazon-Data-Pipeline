# Databricks notebook source
# MAGIC %md
# MAGIC # Phase 5 — Silver Dimensions (Galaxy Schema, PS-03)
# MAGIC DQ-gated conformance layer in the environment-scoped silver schema: every load
# MAGIC passes Bronze rows through apply_dq() — no invalid record can enter Silver;
# MAGIC reprocessed quarantine rows flow back automatically on the next load.
# MAGIC Surrogate keys are xxhash64 hashes (-1 = unknown member).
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

# DBTITLE 1,DDLs + SCD1/SCD2 loaders
from pyspark.sql import functions as F

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {SILVER_SCHEMA}")

for ddl in [
    f"""CREATE TABLE IF NOT EXISTS {SILVER_SCHEMA}.dim_date (
        date_key INT, calendar_date DATE, day INT, day_of_week INT, day_name STRING,
        week_of_year INT, month INT, month_name STRING, quarter INT, year INT,
        weekend_flag BOOLEAN, month_end_flag BOOLEAN)""",
    f"""CREATE TABLE IF NOT EXISTS {SILVER_SCHEMA}.dim_customer (
        customer_key BIGINT, customer_id STRING, customer_name STRING, email STRING,
        phone_number STRING, city STRING, state STRING, country STRING, customer_type STRING,
        registration_date DATE, effective_start_date TIMESTAMP, effective_end_date TIMESTAMP,
        is_current BOOLEAN)""",
    f"""CREATE TABLE IF NOT EXISTS {SILVER_SCHEMA}.dim_product (
        product_key BIGINT, product_id STRING, product_name STRING, category STRING,
        subcategory STRING, brand STRING, price DOUBLE, rating DOUBLE, stock_status STRING,
        created_at TIMESTAMP, effective_start_date TIMESTAMP, effective_end_date TIMESTAMP,
        is_current BOOLEAN)""",
    f"""CREATE TABLE IF NOT EXISTS {SILVER_SCHEMA}.dim_vendor (
        vendor_key BIGINT, vendor_id STRING, vendor_name STRING, email STRING, city STRING,
        state STRING, country STRING, registration_date DATE, vendor_status STRING)""",
    f"""CREATE TABLE IF NOT EXISTS {SILVER_SCHEMA}.dim_promotion (
        promotion_key BIGINT, promotion_id STRING, promotion_type STRING, promotion_code STRING,
        discount_percentage DOUBLE, minimum_order_amount DOUBLE, start_date DATE, end_date DATE,
        promotion_status STRING, vendor_id STRING, product_id STRING)""",
    # PS-03: channel dimension with documented constraint — the source has no channel
    # dimension (wishlist-only clickstream, no sessions/channels); facts use channel_key=-1
    # which resolves to this dimension's unknown member.
    f"""CREATE TABLE IF NOT EXISTS {SILVER_SCHEMA}.dim_channel (
        channel_key BIGINT, channel_id STRING, channel_name STRING)""",
]:
    spark.sql(ddl)
print("dimension DDLs ready")


def load_scd2(spark, silver_table, src_df, business_key_col, surrogate_key_col,
              tracked_attrs, stored_cols, version_ts_col="updated_at"):
    """
    Merge-based SCD2 loader.
      src_df        : current source state, deduplicated on the business key (apply_dq's
                      dedupe rule already keeps the latest copy per key)
      tracked_attrs : attribute columns that open a NEW version when changed
      stored_cols   : business + tracked + passthrough columns stored in the dimension
      version_ts_col: column whose value opens/closes SCD2 validity windows
    Surrogate key  : xxhash64(business_key, version_ts); -1 is reserved for the
                      unknown member. Idempotent: re-runs close/insert nothing.
    """
    target = spark.table(silver_table)
    joined = (src_df.alias("s")
              .join(target.where(F.col("is_current")).alias("t"),
                    F.col(f"s.{business_key_col}") == F.col(f"t.{business_key_col}"), "left"))
    matched = F.col(f"t.{business_key_col}").isNotNull()
    differs = F.lit(False)
    for a in tracked_attrs:
        differs = differs | ~F.col(f"s.{a}").eqNullSafe(F.col(f"t.{a}"))

    # step 1 — close changed current rows (window ends at the new version's timestamp)
    (joined.where(matched & differs)
     .select(F.col(f"s.{business_key_col}").alias("_bk"),
             F.col(f"s.{version_ts_col}").alias("_close_ts"))
     .createOrReplaceTempView("scd2_close_stage"))
    spark.sql(f"""
        MERGE INTO {silver_table} AS d
        USING scd2_close_stage AS s
          ON d.{business_key_col} = s._bk AND d.is_current = true
        WHEN MATCHED THEN UPDATE SET d.is_current = false, d.effective_end_date = s._close_ts
    """)

    # step 2 — insert brand-new keys and new versions (re-joins the CURRENT dim state:
    # rows just closed in step 1 now have no current match and insert; identical rows skip)
    (joined.where(F.col(f"t.{business_key_col}").isNull() | differs)
     .select(*[F.col(f"s.{c}") for c in stored_cols],
             F.col(f"s.{version_ts_col}").alias("_version_ts"))
     .withColumn(surrogate_key_col,
                 F.xxhash64(F.col(business_key_col), F.col("_version_ts").cast("string")))
     .withColumn("effective_start_date", F.col("_version_ts"))
     .withColumn("effective_end_date", F.lit(None).cast("timestamp"))
     .withColumn("is_current", F.lit(True))
     .drop("_version_ts")
     .createOrReplaceTempView("scd2_insert_stage"))
    spark.sql(f"""
        MERGE INTO {silver_table} AS d
        USING scd2_insert_stage AS s
          ON d.{surrogate_key_col} = s.{surrogate_key_col}
        WHEN NOT MATCHED THEN INSERT *
    """)


def load_scd1(spark, silver_table, src_df, business_key_col, surrogate_key_col,
              stored_cols, hash_cols):
    """
    Merge-based SCD1 loader (upsert the latest attributes; no history kept).
    Idempotent: identical rows match the change condition and are skipped.
    """
    (src_df
     .withColumn(surrogate_key_col, F.xxhash64(*[F.col(c) for c in hash_cols]))
     .select(surrogate_key_col, *stored_cols)
     .createOrReplaceTempView("scd1_stage"))
    diff_conds = " OR ".join(
        f"NOT (d.{c} <=> s.{c})" for c in stored_cols if c != business_key_col)
    spark.sql(f"""
        MERGE INTO {silver_table} AS d
        USING scd1_stage AS s
          ON d.{business_key_col} = s.{business_key_col}
        WHEN MATCHED AND ({diff_conds}) THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)

print("load_scd2 / load_scd1 ready")

# COMMAND ----------

# DBTITLE 1,dim_date + unknown members
# fixed calendar 2025-2028; unknown members (-1) inserted once per dimension
(spark.sql("""
    SELECT explode(sequence(to_date('2025-01-01'), to_date('2028-12-31'), interval 1 day)) AS calendar_date
""")
 .select(
     F.date_format("calendar_date", "yyyyMMdd").cast("int").alias("date_key"),
     "calendar_date",
     F.dayofmonth("calendar_date").alias("day"),
     ((F.dayofweek("calendar_date") + 5) % 7 + 1).alias("day_of_week"),  # 1 = Monday
     F.date_format("calendar_date", "EEEE").alias("day_name"),
     F.weekofyear("calendar_date").alias("week_of_year"),
     F.month("calendar_date").alias("month"),
     F.date_format("calendar_date", "MMMM").alias("month_name"),
     F.quarter("calendar_date").alias("quarter"),
     F.year("calendar_date").alias("year"),
     F.dayofweek("calendar_date").isin(1, 7).alias("weekend_flag"),
     (F.last_day("calendar_date") == F.col("calendar_date")).alias("month_end_flag"),
 )
 .createOrReplaceTempView("dim_date_stage"))
spark.sql(f"""
    MERGE INTO {SILVER_SCHEMA}.dim_date AS d
    USING dim_date_stage AS s ON d.date_key = s.date_key
    WHEN NOT MATCHED THEN INSERT *
""")
print(f"dim_date rows: {spark.table(f'{SILVER_SCHEMA}.dim_date').count():,}")

UNKNOWN_MEMBERS = {
    "dim_customer": ("customer_key", """SELECT -1L AS customer_key, 'UNKNOWN' AS customer_id,
        'Unknown Member' AS customer_name, 'N/A' AS email, 'N/A' AS phone_number,
        'N/A' AS city, 'N/A' AS state, 'N/A' AS country, 'N/A' AS customer_type,
        CAST(NULL AS DATE) AS registration_date,
        CAST('1900-01-01 00:00:00' AS TIMESTAMP) AS effective_start_date,
        CAST(NULL AS TIMESTAMP) AS effective_end_date, true AS is_current"""),
    "dim_product": ("product_key", """SELECT -1L AS product_key, 'UNKNOWN' AS product_id,
        'Unknown Member' AS product_name, 'N/A' AS category, 'N/A' AS subcategory,
        'N/A' AS brand, CAST(NULL AS DOUBLE) AS price, CAST(NULL AS DOUBLE) AS rating,
        'N/A' AS stock_status, CAST(NULL AS TIMESTAMP) AS created_at,
        CAST('1900-01-01 00:00:00' AS TIMESTAMP) AS effective_start_date,
        CAST(NULL AS TIMESTAMP) AS effective_end_date, true AS is_current"""),
    "dim_vendor": ("vendor_key", """SELECT -1L AS vendor_key, 'UNKNOWN' AS vendor_id, 'Unknown Member' AS vendor_name,
        'N/A' AS email, 'N/A' AS city, 'N/A' AS state, 'N/A' AS country,
        CAST(NULL AS DATE) AS registration_date, 'N/A' AS vendor_status"""),
    "dim_promotion": ("promotion_key", """SELECT -1L AS promotion_key, 'UNKNOWN' AS promotion_id, 'Unknown Member' AS promotion_type,
        'N/A' AS promotion_code, CAST(NULL AS DOUBLE) AS discount_percentage,
        CAST(NULL AS DOUBLE) AS minimum_order_amount, CAST(NULL AS DATE) AS start_date,
        CAST(NULL AS DATE) AS end_date, 'N/A' AS promotion_status,
        'N/A' AS vendor_id, 'N/A' AS product_id"""),
    "dim_channel": ("channel_key", """SELECT -1L AS channel_key, 'UNKNOWN' AS channel_id,
        'Unknown Member (no channel dimension in source; wishlist-only clickstream)' AS channel_name"""),
}
for t, (k, src_sql) in UNKNOWN_MEMBERS.items():
    spark.sql(f"""
        MERGE INTO {SILVER_SCHEMA}.{t} AS d
        USING ({src_sql}) AS s
          ON d.{k} = s.{k}
        WHEN NOT MATCHED THEN INSERT *
    """)
    n = spark.sql(f"SELECT COUNT(*) AS n FROM {SILVER_SCHEMA}.{t} WHERE {k} = -1").first()["n"]
    assert n == 1, f"{t}: unknown-member row missing or duplicated ({n})"
print("unknown-member (-1) rows present exactly once in every dimension")

# COMMAND ----------

# DBTITLE 1,dim_customer (SCD2, master ∪ API)
def load_dim_customer():
    master_valid, _ = apply_dq(spark, spark.table(f"{BRONZE_SCHEMA}.bronze_master_customers"),
                               "bronze_master_customers", BRONZE_SCHEMA)
    api_valid, _ = apply_dq(spark, spark.table(f"{BRONZE_SCHEMA}.bronze_api_customers"),
                            "bronze_api_customers", BRONZE_SCHEMA)
    api_fill = api_valid.join(master_valid.select("customer_id"), "customer_id", "left_anti")
    src = (master_valid.select("customer_id", "customer_name", "email", "phone_number",
                               "city", "state", "country", "customer_type",
                               "registration_date", "updated_at")
           .unionByName(api_fill.select(
               "customer_id", "customer_name", "email",
               F.lit(None).cast("string").alias("phone_number"),
               "city", "state",
               F.lit(None).cast("string").alias("country"),
               "customer_type", "registration_date", "updated_at")))
    stored = ["customer_id", "customer_name", "email", "phone_number", "city",
              "state", "country", "customer_type", "registration_date"]
    tracked = ["customer_name", "email", "phone_number", "city", "state",
               "country", "customer_type"]
    load_scd2(spark, f"{SILVER_SCHEMA}.dim_customer", src, "customer_id",
              "customer_key", tracked, stored)

load_dim_customer()
print(f"dim_customer rows: {spark.table(f'{SILVER_SCHEMA}.dim_customer').count():,}")
display(spark.sql(f"""
    SELECT COUNT(*) AS total_versions,
           SUM(CASE WHEN is_current THEN 1 ELSE 0 END) AS current_versions,
           COUNT(DISTINCT customer_id) AS distinct_customers
    FROM {SILVER_SCHEMA}.dim_customer
"""))

# COMMAND ----------

# DBTITLE 1,dim_product (SCD2, master ∪ API)
def load_dim_product():
    master_valid, _ = apply_dq(spark, spark.table(f"{BRONZE_SCHEMA}.bronze_master_products"),
                               "bronze_master_products", BRONZE_SCHEMA)
    api_valid, _ = apply_dq(spark, spark.table(f"{BRONZE_SCHEMA}.bronze_api_products"),
                            "bronze_api_products", BRONZE_SCHEMA)
    api_fill = api_valid.join(master_valid.select("product_id"), "product_id", "left_anti")
    src = (master_valid.select("product_id", "product_name", "category", "subcategory",
                               "brand", "price", "rating", "stock_status",
                               "created_at", "updated_at")
           .unionByName(api_fill.select(
               "product_id", "product_name", "category",
               F.lit(None).cast("string").alias("subcategory"),
               "brand", "price", "rating", "stock_status",
               "created_at", "updated_at")))
    stored = ["product_id", "product_name", "category", "subcategory", "brand",
              "price", "rating", "stock_status", "created_at"]
    tracked = ["product_name", "category", "subcategory", "brand", "price",
               "rating", "stock_status"]
    load_scd2(spark, f"{SILVER_SCHEMA}.dim_product", src, "product_id",
              "product_key", tracked, stored)

load_dim_product()
print(f"dim_product rows: {spark.table(f'{SILVER_SCHEMA}.dim_product').count():,}")
display(spark.sql(f"""
    SELECT COUNT(*) AS total_versions,
           SUM(CASE WHEN is_current THEN 1 ELSE 0 END) AS current_versions,
           COUNT(DISTINCT product_id) AS distinct_products
    FROM {SILVER_SCHEMA}.dim_product
"""))

# COMMAND ----------

# DBTITLE 1,dim_vendor (SCD1)
def load_dim_vendor():
    v, _ = apply_dq(spark, spark.table(f"{BRONZE_SCHEMA}.bronze_batch_vendors"),
                    "bronze_batch_vendors", BRONZE_SCHEMA)
    stored = ["vendor_id", "vendor_name", "email", "city", "state", "country",
              "registration_date", "vendor_status"]
    load_scd1(spark, f"{SILVER_SCHEMA}.dim_vendor", v.select(*stored),
              "vendor_id", "vendor_key", stored, hash_cols=["vendor_id"])

load_dim_vendor()
print(f"dim_vendor rows: {spark.table(f'{SILVER_SCHEMA}.dim_vendor').count():,}")

# COMMAND ----------

# DBTITLE 1,dim_promotion (SCD1, coupons ∪ vendor offers)
#   coupons: start_date NULL (no start in source; documented), end_date = expiry_date
#   offers : start/end dates from the offer record
def load_dim_promotion():
    cpn, _ = apply_dq(spark, spark.table(f"{BRONZE_SCHEMA}.bronze_batch_coupons"),
                      "bronze_batch_coupons", BRONZE_SCHEMA)
    off, _ = apply_dq(spark, spark.table(f"{BRONZE_SCHEMA}.bronze_batch_vendor_offers"),
                      "bronze_batch_vendor_offers", BRONZE_SCHEMA)
    src = (cpn.select(
              F.col("coupon_id").alias("promotion_id"),
              F.lit("Coupon").alias("promotion_type"),
              F.col("coupon_code").alias("promotion_code"),
              "discount_percentage", "minimum_order_amount",
              F.lit(None).cast("date").alias("start_date"),
              F.col("expiry_date").alias("end_date"),
              F.col("coupon_status").alias("promotion_status"),
              F.lit(None).cast("string").alias("vendor_id"),
              F.lit(None).cast("string").alias("product_id"))
           .unionByName(off.select(
              F.col("offer_id").alias("promotion_id"),
              F.lit("Vendor Offer").alias("promotion_type"),
              F.lit(None).cast("string").alias("promotion_code"),
              "discount_percentage",
              F.lit(None).cast("double").alias("minimum_order_amount"),
              "start_date", "end_date",
              F.col("offer_status").alias("promotion_status"),
              "vendor_id", "product_id")))
    stored = ["promotion_id", "promotion_type", "promotion_code", "discount_percentage",
              "minimum_order_amount", "start_date", "end_date", "promotion_status",
              "vendor_id", "product_id"]
    load_scd1(spark, f"{SILVER_SCHEMA}.dim_promotion", src.select(*stored),
              "promotion_id", "promotion_key", stored,
              hash_cols=["promotion_id", "promotion_type"])

load_dim_promotion()
print(f"dim_promotion rows: {spark.table(f'{SILVER_SCHEMA}.dim_promotion').count():,}")
display(spark.sql(f"""
    SELECT promotion_type, COUNT(*) AS rows
    FROM {SILVER_SCHEMA}.dim_promotion GROUP BY promotion_type
"""))

# COMMAND ----------

# DBTITLE 1,Validation & idempotency
print("=== Silver dimension counts ===")
counts_before = {}
for t in ["dim_date", "dim_customer", "dim_product", "dim_vendor", "dim_promotion", "dim_channel"]:
    counts_before[t] = spark.table(f"{SILVER_SCHEMA}.{t}").count()
    print(f"{t}: {counts_before[t]:,} rows")

print("\n=== SCD2 integrity: exactly one current row per business key ===")
bad_current = spark.sql(f"""
    SELECT customer_id AS bad_keys FROM {SILVER_SCHEMA}.dim_customer GROUP BY customer_id
      HAVING SUM(CASE WHEN is_current THEN 1 ELSE 0 END) <> 1
    UNION ALL
    SELECT product_id FROM {SILVER_SCHEMA}.dim_product GROUP BY product_id
      HAVING SUM(CASE WHEN is_current THEN 1 ELSE 0 END) <> 1
""").count()
assert bad_current == 0, f"SCD2 integrity violated: {bad_current} business keys without exactly one current row"
print("OK — every business key has exactly one current row")

print("\n=== Idempotency: re-run all dimension loads ===")
load_dim_customer()
load_dim_product()
load_dim_vendor()
load_dim_promotion()
for t in ["dim_date", "dim_customer", "dim_product", "dim_vendor", "dim_promotion", "dim_channel"]:
    after = spark.table(f"{SILVER_SCHEMA}.{t}").count()
    assert after == counts_before[t], f"Idempotency violated for {t}: {counts_before[t]:,} -> {after:,}"
    print(f"{t}: {counts_before[t]:,} -> {after:,} rows (growth=0)")
print("all dimension loads idempotent")
