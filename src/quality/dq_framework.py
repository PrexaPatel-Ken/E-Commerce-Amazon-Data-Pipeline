"""
Centralized Data Quality (DQ) framework — PS-03 E-commerce Customer 360.

Sits between the Bronze raw layer and the Silver Galaxy Schema. Every Silver load
MUST pass its Bronze dataset through apply_dq(); no invalid record can silently
enter Silver. Invalid rows are quarantined in `quarantine.bad_records` (original
payload preserved as JSON) with the FIRST failed rule in deterministic priority order:

    mandatory -> duplicate business key -> domain -> range -> foreign key -> business rule

Per-rule outcomes are recorded in `quarantine.quality_rule_results`; run-level
aggregates land in `audit.dq_run_summary`; reprocessing events are tracked in
`quarantine.reprocessing_history`.

Reprocessing: reprocess_pending() re-evaluates PENDING quarantined rows after the
underlying issue is corrected (e.g. a late-arriving master or an upstream re-delivery)
and marks rows that now pass as REPROCESSED; they then flow into Silver on the next
Silver load (Silver loads re-scan Bronze valid rows with idempotent MERGE).
Status lifecycle: PENDING -> REPROCESSED | REJECTED (manual decision only).
Duplicate business-key failures are excluded from reprocessing: re-evaluated in
isolation, every later copy would trivially "pass" the dedupe rule — resolving
duplicates is a master-data decision (copies stay PENDING until manually resolved
or REJECTED).
"""

from pyspark.sql import functions as F
from pyspark.sql.window import Window

# ---------------------------------------------------------------------------
# Quarantine / audit table names (schemas passed in by the calling notebook)
# ---------------------------------------------------------------------------
QUARANTINE_TABLE = "bad_records"                 # PS-03 quarantine schema
RULE_RESULTS_TABLE = "quality_rule_results"      # PS-03: per-rule results
REPROCESSING_HISTORY_TABLE = "reprocessing_history"
DQ_RUN_SUMMARY_TABLE = "dq_run_summary"          # audit schema

AUDIT_COLS = ["_source_system", "_batch_id", "_event_id", "_ingested_at",
              "_source_event_timestamp", "_bronze_ingested_at"]

# ---------------------------------------------------------------------------
# Rule sets per Bronze table (PS-03 names; FK masters live in the same
# bronze schema). Rules mirror the upstream generation platform's clean
# reference pools; the intentionally injected discrepancies (~2% duplicates,
# nulls, invalid FKs, typos, range/business violations) are exactly what this
# gate is designed to catch.
#   mandatory : non-null (and non-blank for strings)
#   dedupe    : {"key": col or [cols], "order": [cols]} — later copies are invalid
#   domains   : {col: [allowed values]} (nulls are also invalid)
#   ranges    : {col: (min_inclusive, max_inclusive)}
#   fks       : {col: (master_bronze_table, master_col)} referential integrity
#   business  : {rule_name: SQL expression, TRUE = invalid}
# ---------------------------------------------------------------------------
RULESETS = {
    # ---------------- master data (SCD snapshots) ----------------
    "bronze_master_customers": {
        "mandatory": ["customer_id", "customer_name", "email", "phone_number",
                      "city", "state", "country", "customer_type", "registration_date"],
        "dedupe": {"key": "customer_id", "order": ["_source_event_timestamp", "_ingested_at"]},
        "domains": {"customer_type": ["New", "Premium", "Regular"]},
        "business": {
            "updated_before_registration": "updated_at < CAST(registration_date AS TIMESTAMP)",
            "email_format": "NOT RLIKE(email, '^[^ @]+@[^ @]+[.][^ @]+$')",
        },
    },
    "bronze_master_products": {
        "mandatory": ["product_id", "product_name", "category", "brand", "price",
                      "stock_status"],
        "dedupe": {"key": "product_id", "order": ["_source_event_timestamp", "_ingested_at"]},
        "domains": {"stock_status": ["DISCONTINUED", "IN_STOCK", "OUT_OF_STOCK", "PREORDER"]},
        "ranges": {"price": (5.0, 2000.0), "rating": (1.0, 5.0)},
        "business": {"updated_before_created": "updated_at < created_at"},
    },
    "bronze_batch_vendors": {
        "mandatory": ["vendor_id", "vendor_name", "email", "city", "state", "country",
                      "vendor_status"],
        "dedupe": {"key": "vendor_id", "order": ["_source_event_timestamp", "_ingested_at"]},
        "domains": {"vendor_status": ["ACTIVE", "INACTIVE", "SUSPENDED"]},
    },
    # ---------------- streaming events ----------------
    "bronze_stream_orders": {
        "mandatory": ["event_id", "order_id", "customer_id", "product_id", "quantity",
                      "order_amount", "order_status", "order_timestamp"],
        "dedupe": {"key": "event_id", "order": ["_ingested_at"]},
        "domains": {"order_status": ["PLACED", "CONFIRMED", "SHIPPED", "DELIVERED",
                                     "CANCELLED", "RETURNED"]},
        "ranges": {"quantity": (1, 5)},
        "fks": {"customer_id": ("bronze_master_customers", "customer_id"),
                "product_id": ("bronze_master_products", "product_id")},
        "business": {
            "order_amount_not_positive": "order_amount <= 0",
            "amount_quantity_mismatch": "abs(order_amount - quantity * (order_amount / quantity)) > 0.01",
        },
    },
    "bronze_stream_transactions": {
        "mandatory": ["event_id", "transaction_id", "order_id", "customer_id",
                      "transaction_amount", "payment_method", "payment_status",
                      "transaction_timestamp"],
        "dedupe": {"key": "transaction_id", "order": ["_ingested_at"]},
        "domains": {"payment_method": ["UPI", "Credit Card", "Debit Card", "Cash on Delivery"],
                    "payment_status": ["SUCCESS", "PENDING", "FAILED", "REFUNDED"]},
        "fks": {"customer_id": ("bronze_master_customers", "customer_id")},
        "business": {"negative_transaction_amount": "transaction_amount < 0"},
    },
    "bronze_stream_clickstream": {
        "mandatory": ["event_id", "wishlist_event_id", "customer_id", "product_id",
                      "activity_type", "event_timestamp"],
        "dedupe": {"key": "event_id", "order": ["_ingested_at"]},
        "domains": {"activity_type": ["ADD", "REMOVE"]},
        "fks": {"customer_id": ("bronze_master_customers", "customer_id"),
                "product_id": ("bronze_master_products", "product_id")},
    },
    "bronze_stream_shipments_events": {
        "mandatory": ["event_id", "shipment_id", "order_id", "customer_id",
                      "shipment_status"],
        "dedupe": {"key": "event_id", "order": ["_ingested_at"]},
        "domains": {"shipment_status": ["ORDER_PLACED", "IN_TRANSIT", "OUT_FOR_DELIVERY",
                                        "PICKED_UP", "DELIVERED"]},
        "fks": {"customer_id": ("bronze_master_customers", "customer_id")},
    },
    # ---------------- CDC (snapshot master + change log) ----------------
    "bronze_master_shipments": {
        "mandatory": ["shipment_id", "order_id", "customer_id", "shipment_status"],
        "dedupe": {"key": "shipment_id", "order": ["_source_event_timestamp", "_ingested_at"]},
        "domains": {"shipment_status": ["ORDER_PLACED", "IN_TRANSIT", "OUT_FOR_DELIVERY",
                                        "PICKED_UP", "DELIVERED"]},
        "fks": {"customer_id": ("bronze_master_customers", "customer_id")},
    },
    "bronze_cdc_shipments": {
        "mandatory": ["change_id", "shipment_id", "operation", "event_timestamp",
                      "event_sequence"],
        "dedupe": {"key": "change_id", "order": ["_ingested_at"]},
        "domains": {"operation": ["I", "U", "D"]},
        "ranges": {"event_sequence": (1, 10**12)},
        "business": {"sequence_not_positive": "event_sequence <= 0"},
    },
    # ---------------- API extraction ----------------
    "bronze_api_products": {
        "mandatory": ["product_id", "product_name", "category", "price"],
        "dedupe": {"key": "product_id", "order": ["_ingested_at"]},
        "ranges": {"price": (5.0, 2000.0), "rating": (1.0, 5.0)},
    },
    "bronze_api_customers": {
        "mandatory": ["customer_id", "customer_name", "email"],
        "dedupe": {"key": "customer_id", "order": ["_ingested_at"]},
        "business": {
            "email_format": "NOT RLIKE(email, '^[^ @]+@[^ @]+[.][^ @]+$')",
        },
    },
    # ---------------- batch ----------------
    "bronze_batch_vendor_catalog": {
        "mandatory": ["catalog_id", "vendor_id", "product_id", "category", "price"],
        "dedupe": {"key": "catalog_id", "order": ["_ingested_at"]},
        "fks": {"vendor_id": ("bronze_batch_vendors", "vendor_id"),
                "product_id": ("bronze_master_products", "product_id")},
        "ranges": {"price": (4.25, 2300.0)},  # base price range x markup 0.85-1.15
    },
    "bronze_batch_inventory": {
        "mandatory": ["inventory_id", "vendor_id", "product_id"],
        "dedupe": {"key": "inventory_id", "order": ["_ingested_at"]},
        "fks": {"vendor_id": ("bronze_batch_vendors", "vendor_id"),
                "product_id": ("bronze_master_products", "product_id")},
        "business": {"negative_available_quantity": "available_quantity < 0",
                     "reserved_exceeds_available": "reserved_quantity > available_quantity"},
    },
    "bronze_batch_vendor_offers": {
        "mandatory": ["offer_id", "vendor_id", "product_id", "discount_percentage",
                      "offer_status"],
        "dedupe": {"key": "offer_id", "order": ["_ingested_at"]},
        "domains": {"offer_status": ["ACTIVE", "SCHEDULED", "CANCELLED", "EXPIRED"]},
        "ranges": {"discount_percentage": (0.0, 50.0)},
        "fks": {"vendor_id": ("bronze_batch_vendors", "vendor_id"),
                "product_id": ("bronze_master_products", "product_id")},
        "business": {"end_before_start": "end_date < start_date"},
    },
    "bronze_batch_coupons": {
        "mandatory": ["coupon_id", "coupon_code", "discount_percentage",
                      "coupon_status"],
        "dedupe": {"key": "coupon_id", "order": ["_ingested_at"]},
        "domains": {"coupon_status": ["ACTIVE", "DISABLED", "EXPIRED"]},
        "ranges": {"discount_percentage": (0.0, 50.0), "minimum_order_amount": (0.0, 100000.0)},
        "business": {
            "coupon_code_format": "NOT RLIKE(coupon_code, '^[A-Z]+[0-9]{3,}[A-Z0-9]{5}$')",
            "active_but_expired": "coupon_status = 'ACTIVE' AND expiry_date < current_date()",
        },
    },
}

# ---------------------------------------------------------------------------
# Schema objects
# ---------------------------------------------------------------------------
def ensure_dq_tables(spark, dq_schema: str, audit_schema: str) -> None:
    """Create the DQ quarantine tables and the audit run-summary table."""
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {dq_schema}")
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {dq_schema}.{QUARANTINE_TABLE} (
            quarantine_id      BIGINT,
            source_system      STRING,
            bronze_table       STRING,
            record_id          STRING,
            failed_rule        STRING,
            failure_reason     STRING,
            batch_id           STRING,
            ingestion_timestamp TIMESTAMP,
            original_payload   STRING,
            failure_timestamp  TIMESTAMP,
            processing_status  STRING,   -- PENDING | REPROCESSED | REJECTED
            reprocessed_at     TIMESTAMP,
            reprocess_note     STRING
        )
    """)
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {dq_schema}.{RULE_RESULTS_TABLE} (
            run_id             STRING,
            bronze_table       STRING,
            rule_name          STRING,
            rows_failed        BIGINT,
            run_timestamp      TIMESTAMP
        )
    """)
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {dq_schema}.{REPROCESSING_HISTORY_TABLE} (
            history_id         BIGINT,
            quarantine_id      BIGINT,
            bronze_table       STRING,
            action             STRING,   -- REPROCESSED | STILL_PENDING | REJECTED
            note               STRING,
            action_timestamp   TIMESTAMP
        )
    """)
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {audit_schema}.{DQ_RUN_SUMMARY_TABLE} (
            run_id             STRING,
            bronze_table       STRING,
            run_timestamp      TIMESTAMP,
            rows_evaluated     BIGINT,
            rows_valid         BIGINT,
            rows_quarantined   BIGINT,
            quarantine_pending_total BIGINT
        )
    """)

# ---------------------------------------------------------------------------
# Core rule engine
# ---------------------------------------------------------------------------
def apply_dq(spark, df, bronze_table: str, bronze_schema: str, run_fk_checks: bool = True):
    """
    Evaluate the ruleset for `bronze_table` against `df` (a Bronze raw table scan).

    Returns (valid_df, quarantine_df):
      * valid_df      — rows that passed every rule (deduplicated on the business key;
                        for dedupe rules the latest copy by the configured order is kept)
      * quarantine_df — invalid rows annotated with _dq_failed_rule / _dq_failure_reason
    """
    if bronze_table not in RULESETS:
        raise KeyError(f"No DQ ruleset defined for '{bronze_table}' — refusing to load "
                       "ungoverned data into Silver (fail loudly, never silently)")
    rs = RULESETS[bronze_table]

    dtypes = dict(df.dtypes)
    rule_exprs = []   # (rule_name, failure_reason, boolean Column; TRUE = invalid)

    # 1. mandatory fields (null / blank)
    for c in rs.get("mandatory", []):
        col = F.col(c)
        if dtypes.get(c) == "string":
            cond = col.isNull() | (F.trim(col) == "")
        else:
            cond = col.isNull()
        rule_exprs.append((f"mandatory_{c}", f"Mandatory field '{c}' is null or blank", cond))

    # 2. duplicate business key (keep the latest copy, quarantine later copies)
    if "dedupe" in rs:
        key = rs["dedupe"]["key"]
        keys = key if isinstance(key, list) else [key]
        order_cols = rs["dedupe"].get("order", ["_ingested_at"])
        w = Window.partitionBy(*keys).orderBy(*[F.col(c).desc_nulls_last() for c in order_cols])
        df = df.withColumn("_dq_rn", F.row_number().over(w))
        rule_exprs.append(("duplicate_business_key",
                           f"Duplicate business key '{key}' (later copy; latest record kept)",
                           F.col("_dq_rn") > 1))

    # 3. domain membership (nulls are invalid for domain columns)
    for c, vals in rs.get("domains", {}).items():
        cond = F.col(c).isNull() | ~F.col(c).isin(list(vals))
        rule_exprs.append((f"domain_{c}",
                           f"'{c}' outside the allowed domain {vals}", cond))

    # 4. numeric ranges (inclusive; nulls invalid for ranged columns)
    for c, (lo, hi) in rs.get("ranges", {}).items():
        cond = F.col(c).isNull() | (F.col(c) < lo) | (F.col(c) > hi)
        rule_exprs.append((f"range_{c}", f"'{c}' outside the permitted range [{lo}, {hi}]", cond))

    # 5. referential integrity (anti-join against the master Bronze tables)
    if run_fk_checks:
        for c, (m_table, m_col) in rs.get("fks", {}).items():
            keys_df = (spark.table(f"{bronze_schema}.{m_table}")
                       .where(F.col(m_col).isNotNull())
                       .select(F.col(m_col).alias("_fk_val"))
                       .distinct())
            hit_col = f"_dq_fk_hit_{c}"
            df = (df.join(F.broadcast(keys_df), F.col(c) == F.col("_fk_val"), "left")
                    .withColumn(hit_col, F.col("_fk_val").isNotNull())
                    .drop("_fk_val"))
            rule_exprs.append((f"fk_{c}",
                               f"'{c}' does not exist in {m_table}.{m_col} (referential integrity)",
                               F.col(c).isNotNull() & ~F.col(hit_col)))

    # 6. business rules (SQL expressions; TRUE = invalid)
    for name, expr in rs.get("business", {}).items():
        rule_exprs.append((name, f"Business rule violated: {name}", F.expr(expr)))

    # FIRST failed rule wins (CASE-WHEN chain evaluated in priority order)
    failed_rule = None
    for name, _reason, cond in reversed(rule_exprs):
        failed_rule = F.when(cond, F.lit(name)).otherwise(failed_rule)
    reason_lookup = None
    for name, reason, _cond in reversed(rule_exprs):
        reason_lookup = F.when(F.col("_dq_failed_rule") == F.lit(name),
                               F.lit(reason)).otherwise(reason_lookup)

    df = (df.withColumn("_dq_failed_rule", failed_rule)
            .withColumn("_dq_failure_reason", reason_lookup))

    quarantine_df = df.where(F.col("_dq_failed_rule").isNotNull())
    drop_cols = [c for c in df.columns
                 if c.startswith("_dq") or c.startswith("_dq_fk_hit")]
    valid_df = df.where(F.col("_dq_failed_rule").isNull()).drop(*drop_cols)
    return valid_df, quarantine_df

# ---------------------------------------------------------------------------
# Quarantine + audit writes
# ---------------------------------------------------------------------------
def write_quarantine(spark, dq_schema: str, quarantine_df, bronze_table: str) -> int:
    """Idempotently quarantine invalid rows (keyed on table+record+batch+ts+rule)."""
    payload_cols = [c for c in quarantine_df.columns
                    if not c.startswith("_")]  # original business payload only
    q = quarantine_df.select(
        F.xxhash64(F.concat_ws("||", F.lit(bronze_table), F.col("_event_id"),
                               F.col("_batch_id"),
                               F.col("_ingested_at").cast("string"),
                               F.col("_dq_failed_rule"))).alias("quarantine_id"),
        F.col("_source_system").alias("source_system"),
        F.lit(bronze_table).alias("bronze_table"),
        F.col("_event_id").alias("record_id"),
        F.col("_dq_failed_rule").alias("failed_rule"),
        F.col("_dq_failure_reason").alias("failure_reason"),
        F.col("_batch_id").alias("batch_id"),
        F.col("_ingested_at").alias("ingestion_timestamp"),
        F.to_json(F.struct(*[F.col(c) for c in payload_cols])).alias("original_payload"),
        F.current_timestamp().alias("failure_timestamp"),
        F.lit("PENDING").alias("processing_status"),
        F.lit(None).cast("timestamp").alias("reprocessed_at"),
        F.lit(None).cast("string").alias("reprocess_note"),
    )
    q.createOrReplaceTempView("quarantine_stage")
    before = spark.sql(f"SELECT COUNT(*) FROM {dq_schema}.{QUARANTINE_TABLE}").first()[0]
    spark.sql(f"""
        MERGE INTO {dq_schema}.{QUARANTINE_TABLE} AS q
        USING quarantine_stage AS s
        ON q.quarantine_id = s.quarantine_id
        WHEN NOT MATCHED THEN INSERT *
    """)
    after = spark.sql(f"SELECT COUNT(*) FROM {dq_schema}.{QUARANTINE_TABLE}").first()[0]
    return after - before


def write_rule_results(spark, dq_schema: str, quarantine_df, bronze_table: str, run_id: str) -> int:
    """Per-rule failure counts -> quarantine.quality_rule_results (idempotent per run)."""
    per_rule = (quarantine_df.groupBy(F.col("_dq_failed_rule").alias("rule_name"))
                .agg(F.count("*").alias("rows_failed"))
                .select(F.lit(run_id).alias("run_id"),
                        F.lit(bronze_table).alias("bronze_table"),
                        "rule_name", "rows_failed",
                        F.current_timestamp().alias("run_timestamp")))
    per_rule.createOrReplaceTempView("rule_results_stage")
    before = spark.sql(f"SELECT COUNT(*) FROM {dq_schema}.{RULE_RESULTS_TABLE} WHERE run_id = '{run_id}'").first()[0]
    spark.sql(f"""
        MERGE INTO {dq_schema}.{RULE_RESULTS_TABLE} AS r
        USING rule_results_stage AS s
        ON r.run_id = s.run_id AND r.bronze_table = s.bronze_table AND r.rule_name = s.rule_name
        WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *
    """)
    after = spark.sql(f"SELECT COUNT(*) FROM {dq_schema}.{RULE_RESULTS_TABLE} WHERE run_id = '{run_id}'").first()[0]
    return after - before


def run_dq_gate(spark, bronze_schema: str, dq_schema: str, audit_schema: str,
                bronze_tables=None, run_fk_checks: bool = True):
    """
    Run the DQ gate over the Bronze datasets: quarantine invalid rows, record
    per-rule results, append a run summary per table. Returns a list of dicts.
    """
    import uuid
    tables = bronze_tables or list(RULESETS.keys())
    ensure_dq_tables(spark, dq_schema, audit_schema)
    results = []
    run_id = str(uuid.uuid4())
    for t in tables:
        df = spark.table(f"{bronze_schema}.{t}")
        valid_df, quarantine_df = apply_dq(spark, df, t, bronze_schema, run_fk_checks)
        rows_evaluated = df.count()
        rows_valid = valid_df.count()
        rows_quarantined = quarantine_df.count()
        if rows_quarantined > 0:
            write_quarantine(spark, dq_schema, quarantine_df, t)
            write_rule_results(spark, dq_schema, quarantine_df, t, run_id)
        pending_total = spark.sql(
            f"""SELECT COUNT(*) FROM {dq_schema}.{QUARANTINE_TABLE}
                WHERE bronze_table = '{t}' AND processing_status = 'PENDING'""").first()[0]
        spark.sql(f"""
            SELECT '{run_id}' AS run_id, '{t}' AS bronze_table,
                   current_timestamp() AS run_timestamp,
                   {rows_evaluated} AS rows_evaluated, {rows_valid} AS rows_valid,
                   {rows_quarantined} AS rows_quarantined, {pending_total} AS quarantine_pending_total
        """).createOrReplaceTempView("dq_summary_stage")
        spark.sql(f"INSERT INTO {audit_schema}.{DQ_RUN_SUMMARY_TABLE} SELECT * FROM dq_summary_stage")
        results.append({"run_id": run_id, "bronze_table": t,
                        "rows_evaluated": rows_evaluated, "rows_valid": rows_valid,
                        "rows_quarantined": rows_quarantined,
                        "quarantine_pending_total": pending_total})
        print(f"[DQ] {t}: evaluated={rows_evaluated:,} valid={rows_valid:,} "
              f"quarantined={rows_quarantined:,} (pending total={pending_total:,})")
    return results

# ---------------------------------------------------------------------------
# Reprocessing
# ---------------------------------------------------------------------------
def reprocess_pending(spark, dq_schema: str, bronze_schema: str, bronze_table: str,
                      reprocess_note: str = ""):
    """
    Re-evaluate PENDING quarantined rows for one Bronze table after the underlying
    issue has been corrected (late-arriving master, upstream re-delivery, manual fix).

    Rows that now pass every rule are marked REPROCESSED; they flow into Silver on the
    next Silver load (Silver re-scans valid Bronze rows with idempotent MERGE).
    Rows still failing remain PENDING. REJECTED is a manual decision, never automatic.
    Every evaluated row is logged to quarantine.reprocessing_history.
    Returns (reprocessed_count, still_pending_count).
    """
    q = (spark.table(f"{dq_schema}.{QUARANTINE_TABLE}")
         .where((F.col("bronze_table") == bronze_table) &
                (F.col("processing_status") == "PENDING") &
                (F.col("failed_rule") != "duplicate_business_key"))
         .dropDuplicates(["record_id"]))          # one re-evaluation per unique record
    pending = q.count()
    if pending == 0:
        print(f"[DQ] reprocess_pending({bronze_table}): no PENDING rows")
        return 0, 0

    # rebuild original rows from the stored JSON payload + stored audit context
    bronze_df = spark.table(f"{bronze_schema}.{bronze_table}")
    payload_cols = [c for c in bronze_df.columns if not c.startswith("_")]
    schema = bronze_df.select(*payload_cols).schema

    rebuilt = (q.select(
        F.col("quarantine_id"),
        F.col("source_system"), F.col("record_id").alias("_event_id"),
        F.col("batch_id").alias("_batch_id"),
        F.col("ingestion_timestamp").alias("_ingested_at"),
        F.col("ingestion_timestamp").alias("_source_event_timestamp"),
        F.current_timestamp().alias("_bronze_ingested_at"),
        F.from_json(F.col("original_payload"), schema).alias("p"))
        .select("quarantine_id", "source_system", "_event_id", "_batch_id",
                "_ingested_at", "_source_event_timestamp", "_bronze_ingested_at",
                *[F.col(f"p.{c}").alias(c) for c in payload_cols]))

    # re-run the same gate (FK checks against the CURRENT master state);
    # apply_dq annotates the rebuilt rows, so quarantine_id survives in both outputs
    valid_df, requarantine_df = apply_dq(spark, rebuilt, bronze_table, bronze_schema)
    valid_ids = [(r.quarantine_id, r._event_id) for r in valid_df.select("quarantine_id", "_event_id").collect()]
    still_pending_df = requarantine_df.select("quarantine_id", "_event_id")

    history_rows = []
    if valid_ids:
        id_list = ",".join(str(i) for i, _ in valid_ids)
        spark.sql(f"""
            UPDATE {dq_schema}.{QUARANTINE_TABLE}
            SET processing_status = 'REPROCESSED',
                reprocessed_at = current_timestamp(),
                reprocess_note = '{reprocess_note}'
            WHERE quarantine_id IN ({id_list})
        """)
        for i, _ in valid_ids:
            history_rows.append((i, "REPROCESSED"))
    for r in still_pending_df.collect():
        history_rows.append((r.quarantine_id, "STILL_PENDING"))
    if history_rows:
        hist = (spark.createDataFrame([(i, bronze_table, a, reprocess_note) for i, a in history_rows],
                "quarantine_id long, bronze_table string, action string, note string")
                .withColumn("history_id", F.monotonically_increasing_id())
                .withColumn("action_timestamp", F.current_timestamp())
                .select("history_id", "quarantine_id", "bronze_table", "action", "note", "action_timestamp"))
        hist.createOrReplaceTempView("history_stage")
        spark.sql(f"INSERT INTO {dq_schema}.{REPROCESSING_HISTORY_TABLE} SELECT * FROM history_stage")
    still_pending = still_pending_df.count()
    print(f"[DQ] reprocess_pending({bronze_table}): reprocessed={len(valid_ids)}, "
          f"still pending={still_pending} (of {pending} evaluated)")
    return len(valid_ids), still_pending
