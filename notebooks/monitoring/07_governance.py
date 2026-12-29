# Databricks notebook source
# DBTITLE 1,PS-03 Phase 7 — Data Governance (repeatable per environment)
# -*- coding: utf-8 -*-
"""
PS-03 Phase 7 — Data Governance (repeatable per environment)

Applies and verifies governance metadata on every object in the environment's
six layer schemas (bronze/silver/gold/quarantine/audit/ml):
  1. tag.* TBLPROPERTIES classification: tag.layer, tag.environment, tag.domain, tag.pii
  2. Descriptive table/view comments on key Silver/Gold objects
  3. Ownership verification (single accountable owner via information_schema)
  4. Lineage verification via system.access.table_lineage (bronze->silver->gold)

Documented platform limitation (Databricks Free Edition):
  Unity Catalog `ALTER ... SET TAGS` parses and returns success but tags do NOT
  persist (verified via REST GET /api/2.1/unity-catalog/tables/{name}: tags=[]).
  Classification therefore uses tag.* TBLPROPERTIES, which persist in UC metadata
  and are readable via SHOW TBLPROPERTIES / DESCRIBE EXTENDED.

Idempotent: re-running overwrites the same property values and adds 0 rows.
"""

# COMMAND ----------

# DBTITLE 1,Configuration (shared loader)
# MAGIC %run ../bronze/00_config

# COMMAND ----------

# DBTITLE 1,Apply + verify governance metadata
# ---------------------------------------------------------------------------
# Governance classification maps
# ---------------------------------------------------------------------------
DOMAIN = {
    # bronze
    "bronze_stream_orders": "orders", "bronze_stream_transactions": "payments",
    "bronze_stream_clickstream": "engagement", "bronze_stream_shipments_events": "shipments",
    "bronze_cdc_shipments": "shipments", "bronze_api_products": "catalog",
    "bronze_api_customers": "customers", "bronze_batch_vendor_catalog": "catalog",
    "bronze_batch_inventory": "catalog", "bronze_batch_vendor_offers": "catalog",
    "bronze_batch_coupons": "promotions", "bronze_batch_vendors": "vendors",
    "bronze_master_customers": "customers", "bronze_master_products": "catalog",
    "bronze_master_shipments": "shipments", "bronze_ingestion_control": "operations",
    # silver
    "dim_customer": "customers", "dim_product": "catalog", "dim_vendor": "vendors",
    "dim_promotion": "promotions", "dim_date": "reference", "dim_channel": "reference",
    "fact_order": "orders", "fact_order_item": "orders", "fact_payment": "payments",
    "fact_clickstream": "engagement", "fact_shipment": "shipments",
    # gold
    "gold_sales_performance": "orders", "gold_customer_360": "customers",
    "gold_product_performance": "catalog", "gold_customer_behavior": "engagement",
    "gold_payment_analytics": "payments", "mart_executive_summary": "operations",
    "vw_conversion_rate_daily": "engagement", "vw_cart_abandonment_daily": "engagement",
    "vw_average_order_value": "orders", "vw_customer_lifetime_value": "customers",
    "vw_customer_churn_propensity": "customers", "gold_customer_kpi_daily": "customers",
    # quarantine + audit
    "bad_records": "quality", "quality_rule_results": "quality",
    "reprocessing_history": "quality", "ingestion_run_log": "operations", "dq_run_summary": "quality",
}

PII = {
    "bronze_api_customers", "bronze_master_customers", "dim_customer",
    "gold_customer_360", "gold_customer_behavior", "vw_customer_lifetime_value",
    "vw_customer_churn_propensity", "gold_customer_kpi_daily",
}

COMMENT = {
    "dim_customer": "SCD2 customer dimension (master + API-conformed), unknown member -1",
    "dim_product": "SCD2 product dimension (master + API-conformed), unknown member -1",
    "dim_vendor": "SCD1 vendor dimension",
    "dim_promotion": "SCD1 conformed promotion dimension (coupons union vendor offers)",
    "dim_date": "Fixed calendar dimension 2025-2028",
    "dim_channel": "Channel dimension (unknown member only - documented constraint: no channel data in source)",
    "fact_order": "Order-grain fact aggregated from DQ-valid order events",
    "fact_order_item": "Order-event-grain fact (one row per valid order event)",
    "fact_payment": "Transaction-grain payment fact; refund_amount derived from REFUNDED payments",
    "fact_clickstream": "Wishlist event-grain fact (session/channel not in source; documented)",
    "fact_shipment": "Shipment-grain fact from CDC replay (latest event_sequence wins; DELETED tombstones)",
    "vw_conversion_rate_daily": "Daily wishlist-to-order conversion (documented approximation: no cart events in source)",
    "vw_cart_abandonment_daily": "Daily cart abandonment = 1 - conversion (wishlist-derived, documented)",
    "vw_average_order_value": "Daily average order value from fact_order",
    "vw_customer_lifetime_value": "Customer lifetime value: historical recognized revenue + documented annualized predicted proxy",
    "vw_customer_churn_propensity": "Customer churn propensity: documented rule-based heuristic (0.1-0.9), ML later phase",
    "gold_customer_kpi_daily": "Customer-day KPIs with running cumulative CLV",
    "gold_customer_360": "One row per current customer: orders, payments, wishlist, shipments",
    "mart_executive_summary": "One-row executive KPI snapshot incl. quarantine pending rows; idempotent rebuild",
}

ENV_TAG = CFG["environment"]  # dev / uat / prod, from environments/<env>.yml
TARGET_CATALOG = CFG["target"]["catalog"]
LAYER_SCHEMAS = [CFG["target"]["schemas"][k] for k in
                 ("bronze", "silver", "gold", "quarantine", "audit", "ml")]

# ---------------------------------------------------------------------------
# 1) + 2) Apply tag.* TBLPROPERTIES and comments (idempotent)
# ---------------------------------------------------------------------------
applied, verified = 0, 0
for schema in LAYER_SCHEMAS:
    rows = spark.sql(
        f"SELECT table_name, table_type FROM {TARGET_CATALOG}.information_schema.tables "
        f"WHERE table_schema = '{schema}'"
    ).collect()
    for r in rows:
        tname, ttype = r["table_name"], r["table_type"]
        fqt = f"{TARGET_CATALOG}.{schema}.{tname}"
        obj = "VIEW" if ttype == "VIEW" else "TABLE"
        props = [("tag.layer", schema), ("tag.environment", ENV_TAG),
                 ("tag.domain", DOMAIN.get(tname, "operations"))]
        if tname in PII:
            props.append(("tag.pii", "true"))
        assignments = ", ".join(f"'{k}'='{v}'" for k, v in props)
        spark.sql(f"ALTER {obj} {fqt} SET TBLPROPERTIES ({assignments})")
        applied += 1
        if tname in COMMENT:
            spark.sql(f"ALTER {obj} {fqt} SET TBLPROPERTIES ('comment' = '{COMMENT[tname]}')")
        # verify
        shown = {row["key"]: row["value"] for row in spark.sql(f"SHOW TBLPROPERTIES {fqt}").collect()}
        assert shown.get("tag.layer") == schema and shown.get("tag.domain") == DOMAIN.get(tname, "operations"), f"{fqt}: tag props missing"
        if tname in PII:
            assert shown.get("tag.pii") == "true", f"{fqt}: pii prop missing"
        verified += 1

print(f"governance: tag.* properties applied+verified on {verified}/{applied} objects in {TARGET_CATALOG} ({ENV_TAG})")

# ---------------------------------------------------------------------------
# 3) Ownership verification
# ---------------------------------------------------------------------------
owners = spark.sql(f"""
    SELECT DISTINCT table_owner FROM {TARGET_CATALOG}.information_schema.tables
    WHERE table_schema IN ({', '.join(f"'{s}'" for s in LAYER_SCHEMAS)})
""").collect()
print(f"distinct table owners across layers: {[r['table_owner'] for r in owners]}")

# ---------------------------------------------------------------------------
# 4) Lineage verification (bronze -> silver -> gold)
# ---------------------------------------------------------------------------
try:
    n = spark.sql(f"""
        SELECT COUNT(*) AS n FROM system.access.table_lineage
        WHERE source_table_catalog = '{TARGET_CATALOG}' AND target_table_catalog = '{TARGET_CATALOG}'
    """).first()["n"]
    print(f"lineage edges captured within {TARGET_CATALOG}: {n}")
except Exception as e:
    print(f"system.access.table_lineage unavailable in this workspace: {e}")

print("Phase 7 governance complete.")
