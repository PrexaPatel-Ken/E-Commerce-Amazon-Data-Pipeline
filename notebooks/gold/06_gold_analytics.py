# Databricks notebook source
# MAGIC %md
# MAGIC # Phase 6 — Gold Analytics Layer (PS-03)
# MAGIC Consumption layer in the environment-scoped gold schema, built **exclusively from Silver**:
# MAGIC PS-03 daily KPI views (`vw_conversion_rate_daily`, `vw_cart_abandonment_daily`,
# MAGIC `vw_average_order_value`, `vw_customer_lifetime_value`, `vw_customer_churn_propensity`,
# MAGIC `gold_customer_kpi_daily`) plus Customer-360 views (`gold_sales_performance`,
# MAGIC `gold_customer_360`, `gold_product_performance`, `gold_customer_behavior`,
# MAGIC `gold_payment_analytics`) and the `mart_executive_summary` table refreshed on every run.
# MAGIC
# MAGIC **KPI dictionary:** gross_order_amount = Σ fact_order.gross_amount;
# MAGIC recognized_revenue = Σ net_amount excluding CANCELLED/RETURNED;
# MAGIC AOV = gross / orders; refund_rate = Σ refund_amount / recognized_revenue;
# MAGIC conversion (wishlist-derived, documented: source has no cart events) =
# MAGIC customers with wishlist ADDs who also ordered / customers with wishlist ADDs;
# MAGIC churn propensity = documented rule-based heuristic (ML prediction is a later phase);
# MAGIC predicted CLV = annualized run-rate proxy (documented; ML model later).

# COMMAND ----------

# DBTITLE 1,Configuration (shared loader)
%run ../bronze/00_config

# COMMAND ----------

import sys
sys.path.insert(0, f"{REPO_ROOT}/src/quality")

SILVER_SCHEMA = f"{CFG['target']['catalog']}.{CFG['target']['schemas']['silver']}"
GOLD_SCHEMA = f"{CFG['target']['catalog']}.{CFG['target']['schemas']['gold']}"
DQ_SCHEMA = f"{CFG['target']['catalog']}.{CFG['target']['schemas']['quarantine']}"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {GOLD_SCHEMA}")
print(f"environment={ENVIRONMENT} | silver={SILVER_SCHEMA} | dq={DQ_SCHEMA} | gold={GOLD_SCHEMA}")

# COMMAND ----------

# DBTITLE 1,PS-03 daily KPI views
# 1) conversion: customers with wishlist ADDs on a day who have >=1 order ever,
#    over customers with wishlist ADDs that day
spark.sql(f"""
CREATE OR REPLACE VIEW {GOLD_SCHEMA}.vw_conversion_rate_daily AS
SELECT
    d.calendar_date,
    w.customers_with_wishlist_adds,
    COALESCE(c.converted_customers, 0) AS converted_customers,
    ROUND(COALESCE(c.converted_customers, 0) / w.customers_with_wishlist_adds, 4) AS conversion_rate
FROM (
    SELECT event_date_key, COUNT(DISTINCT customer_key) AS customers_with_wishlist_adds
    FROM {SILVER_SCHEMA}.fact_clickstream
    WHERE event_type = 'ADD' AND customer_key != -1
    GROUP BY event_date_key
) w
JOIN {SILVER_SCHEMA}.dim_date d ON w.event_date_key = d.date_key
LEFT JOIN (
    SELECT fc.event_date_key,
           COUNT(DISTINCT fc.customer_key) AS converted_customers
    FROM {SILVER_SCHEMA}.fact_clickstream fc
    WHERE fc.event_type = 'ADD' AND fc.customer_key != -1
      AND fc.customer_key IN (SELECT DISTINCT customer_key FROM {SILVER_SCHEMA}.fact_order WHERE customer_key != -1)
    GROUP BY fc.event_date_key
) c ON w.event_date_key = c.event_date_key
""")

# 2) abandonment = 1 - conversion (wishlist-derived; documented approximation)
spark.sql(f"""
CREATE OR REPLACE VIEW {GOLD_SCHEMA}.vw_cart_abandonment_daily AS
SELECT calendar_date, customers_with_wishlist_adds, converted_customers,
       conversion_rate,
       ROUND(1 - conversion_rate, 4) AS cart_abandonment_rate
FROM {GOLD_SCHEMA}.vw_conversion_rate_daily
""")

# 3) daily AOV
spark.sql(f"""
CREATE OR REPLACE VIEW {GOLD_SCHEMA}.vw_average_order_value AS
SELECT
    d.calendar_date AS order_date,
    COUNT(*) AS total_orders,
    ROUND(SUM(fo.gross_amount), 2) AS gross_amount,
    ROUND(AVG(fo.gross_amount), 2) AS average_order_value
FROM {SILVER_SCHEMA}.fact_order fo
JOIN {SILVER_SCHEMA}.dim_date d ON fo.order_date_key = d.date_key
GROUP BY d.calendar_date
ORDER BY order_date
""")

# 4) CLV: historical value + naive annualized run-rate (documented proxy)
spark.sql(f"""
CREATE OR REPLACE VIEW {GOLD_SCHEMA}.vw_customer_lifetime_value AS
SELECT
    dc.customer_id,
    dc.customer_name,
    dc.customer_type,
    COUNT(fo.order_id) AS total_orders,
    ROUND(COALESCE(SUM(CASE WHEN fo.order_status NOT IN ('CANCELLED','RETURNED')
                           THEN fo.net_amount ELSE 0.0 END), 0), 2) AS historical_clv,
    ROUND(COALESCE(SUM(fo.gross_amount), 0), 2) AS lifetime_gross_amount,
    MIN(d.calendar_date) AS first_order_date,
    MAX(d.calendar_date) AS last_order_date,
    ROUND(COALESCE(SUM(CASE WHEN fo.order_status NOT IN ('CANCELLED','RETURNED')
                           THEN fo.net_amount ELSE 0.0 END), 0)
          / GREATEST(DATEDIFF(MAX(d.calendar_date), MIN(d.calendar_date)), 1) * 365, 2) AS predicted_clv_annualized
FROM {SILVER_SCHEMA}.dim_customer dc
JOIN {SILVER_SCHEMA}.fact_order fo ON dc.customer_key = fo.customer_key
JOIN {SILVER_SCHEMA}.dim_date d ON fo.order_date_key = d.date_key
WHERE dc.is_current AND dc.customer_id != 'UNKNOWN'
GROUP BY dc.customer_id, dc.customer_name, dc.customer_type
""")

# 5) churn propensity — documented rule-based heuristic (not ML):
#    0.9 inactive > 3x personal avg gap or no order in 180 days;
#    0.6 > 2x gap or 90+ days; 0.3 above avg gap; else 0.1
spark.sql(f"""
CREATE OR REPLACE VIEW {GOLD_SCHEMA}.vw_customer_churn_propensity AS
WITH ord AS (
    SELECT fo.customer_key, d.calendar_date
    FROM {SILVER_SCHEMA}.fact_order fo
    JOIN {SILVER_SCHEMA}.dim_date d ON fo.order_date_key = d.date_key
),
gaps_raw AS (
    SELECT customer_key, calendar_date,
           DATEDIFF(calendar_date, LAG(calendar_date) OVER (
               PARTITION BY customer_key ORDER BY calendar_date)) AS gap
    FROM ord
),
gaps AS (
    SELECT customer_key, COUNT(*) AS total_orders,
           MAX(calendar_date) AS last_order_date,
           CAST(AVG(gap) AS INT) AS avg_days_between_orders
    FROM gaps_raw GROUP BY customer_key
),
today AS (SELECT MAX(calendar_date) AS max_date FROM ord)
SELECT
    dc.customer_id, dc.customer_type,
    g.total_orders, g.last_order_date,
    DATEDIFF(t.max_date, g.last_order_date) AS days_since_last_order,
    g.avg_days_between_orders,
    ROUND(CASE
        WHEN DATEDIFF(t.max_date, g.last_order_date) > 180
          OR (g.avg_days_between_orders IS NOT NULL
              AND DATEDIFF(t.max_date, g.last_order_date) > 3 * g.avg_days_between_orders) THEN 0.9
        WHEN DATEDIFF(t.max_date, g.last_order_date) > 90
          OR (g.avg_days_between_orders IS NOT NULL
              AND DATEDIFF(t.max_date, g.last_order_date) > 2 * g.avg_days_between_orders) THEN 0.6
        WHEN g.avg_days_between_orders IS NOT NULL
             AND DATEDIFF(t.max_date, g.last_order_date) > g.avg_days_between_orders THEN 0.3
        ELSE 0.1
    END, 2) AS churn_propensity
FROM {SILVER_SCHEMA}.dim_customer dc
JOIN gaps g ON dc.customer_key = g.customer_key
CROSS JOIN today t
WHERE dc.is_current AND dc.customer_id != 'UNKNOWN'
""")

# 6) customer-day KPIs with running cumulative CLV
spark.sql(f"""
CREATE OR REPLACE VIEW {GOLD_SCHEMA}.gold_customer_kpi_daily AS
WITH daily AS (
    SELECT
        fo.customer_key, d.date_key AS date_key, d.calendar_date,
        COUNT(*) AS orders,
        ROUND(SUM(fo.gross_amount), 2) AS gross_amount,
        ROUND(SUM(CASE WHEN fo.order_status NOT IN ('CANCELLED','RETURNED')
                       THEN fo.net_amount ELSE 0.0 END), 2) AS recognized_revenue
    FROM {SILVER_SCHEMA}.fact_order fo
    JOIN {SILVER_SCHEMA}.dim_date d ON fo.order_date_key = d.date_key
    WHERE fo.customer_key != -1
    GROUP BY fo.customer_key, d.date_key, d.calendar_date
),
wl AS (
    SELECT customer_key, event_date_key,
           SUM(CASE WHEN event_type = 'ADD' THEN 1 ELSE 0 END) AS wishlist_adds,
           SUM(CASE WHEN event_type = 'REMOVE' THEN 1 ELSE 0 END) AS wishlist_removes
    FROM {SILVER_SCHEMA}.fact_clickstream
    WHERE customer_key != -1
    GROUP BY customer_key, event_date_key
)
SELECT
    dc.customer_id, dc.customer_type, dc.city, dc.state,
    a.calendar_date AS activity_date,
    a.orders, a.gross_amount, a.recognized_revenue,
    COALESCE(w.wishlist_adds, 0) AS wishlist_adds,
    COALESCE(w.wishlist_removes, 0) AS wishlist_removes,
    ROUND(SUM(a.recognized_revenue) OVER (
        PARTITION BY a.customer_key ORDER BY a.calendar_date
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), 2) AS cumulative_clv
FROM daily a
JOIN {SILVER_SCHEMA}.dim_customer dc ON a.customer_key = dc.customer_key
LEFT JOIN wl w ON a.customer_key = w.customer_key AND a.date_key = w.event_date_key
""")
print("PS-03 daily KPI views created")

# COMMAND ----------

# DBTITLE 1,Customer-360 gold views
spark.sql(f"""
CREATE OR REPLACE VIEW {GOLD_SCHEMA}.gold_sales_performance AS
SELECT
    fo.order_id,
    dc.customer_id, dc.customer_type, dc.city, dc.state, dc.country,
    dd.calendar_date AS order_date, dd.year, dd.quarter, dd.month, dd.month_name,
    dd.week_of_year, dd.day_name, dd.weekend_flag,
    fo.order_status, fo.order_item_count,
    fo.gross_amount, fo.discount_amount, fo.tax_amount, fo.shipping_amount,
    fo.net_amount,
    CASE WHEN fo.order_status IN ('CANCELLED', 'RETURNED') THEN 0.0
         ELSE fo.net_amount END AS recognized_revenue
FROM {SILVER_SCHEMA}.fact_order fo
JOIN {SILVER_SCHEMA}.dim_customer dc ON fo.customer_key = dc.customer_key
JOIN {SILVER_SCHEMA}.dim_date      dd ON fo.order_date_key = dd.date_key
""")

spark.sql(f"""
CREATE OR REPLACE VIEW {GOLD_SCHEMA}.gold_customer_360 AS
SELECT
    dc.customer_key, dc.customer_id, dc.customer_name, dc.customer_type,
    dc.city, dc.state, dc.country, dc.registration_date,
    COALESCE(o.total_orders, 0)         AS total_orders,
    COALESCE(o.gross_order_amount, 0)  AS gross_order_amount,
    COALESCE(o.recognized_revenue, 0)  AS recognized_revenue,
    d1.calendar_date                    AS first_order_date,
    d2.calendar_date                    AS last_order_date,
    CASE WHEN COALESCE(o.total_orders, 0) > 0
         THEN ROUND(o.gross_order_amount / o.total_orders, 2) END AS avg_order_value,
    COALESCE(p.payment_count, 0)        AS payment_count,
    COALESCE(p.refunded_amount, 0)     AS refunded_amount,
    COALESCE(w.add_events, 0)          AS wishlist_adds,
    COALESCE(w.remove_events, 0)       AS wishlist_removes,
    w.last_wishlist_at,
    COALESCE(s.delivered_shipments, 0) AS delivered_shipments
FROM {SILVER_SCHEMA}.dim_customer dc
LEFT JOIN (
    SELECT customer_key, COUNT(*) AS total_orders, SUM(gross_amount) AS gross_order_amount,
           SUM(CASE WHEN order_status NOT IN ('CANCELLED', 'RETURNED')
                    THEN net_amount ELSE 0.0 END) AS recognized_revenue,
           MIN(order_date_key) AS first_order_key, MAX(order_date_key) AS last_order_key
    FROM {SILVER_SCHEMA}.fact_order GROUP BY customer_key
) o  ON dc.customer_key = o.customer_key
LEFT JOIN (
    SELECT customer_key, COUNT(*) AS payment_count, SUM(refund_amount) AS refunded_amount
    FROM {SILVER_SCHEMA}.fact_payment GROUP BY customer_key
) p  ON dc.customer_key = p.customer_key
LEFT JOIN (
    SELECT customer_key, SUM(CASE WHEN event_type = 'ADD' THEN 1 ELSE 0 END) AS add_events,
           SUM(CASE WHEN event_type = 'REMOVE' THEN 1 ELSE 0 END) AS remove_events,
           MAX(event_timestamp) AS last_wishlist_at
    FROM {SILVER_SCHEMA}.fact_clickstream GROUP BY customer_key
) w  ON dc.customer_key = w.customer_key
LEFT JOIN (
    SELECT customer_key, COUNT(*) AS delivered_shipments
    FROM {SILVER_SCHEMA}.fact_shipment WHERE shipment_status = 'DELIVERED'
    GROUP BY customer_key
) s  ON dc.customer_key = s.customer_key
LEFT JOIN {SILVER_SCHEMA}.dim_date d1 ON o.first_order_key = d1.date_key
LEFT JOIN {SILVER_SCHEMA}.dim_date d2 ON o.last_order_key  = d2.date_key
WHERE dc.is_current AND dc.customer_id != 'UNKNOWN'
""")

spark.sql(f"""
CREATE OR REPLACE VIEW {GOLD_SCHEMA}.gold_product_performance AS
SELECT
    dp.product_id, dp.product_name, dp.category, dp.subcategory, dp.brand,
    dp.price, dp.rating, dp.stock_status,
    COALESCE(i.quantity_sold, 0)     AS quantity_sold,
    COALESCE(i.gross_revenue, 0)     AS gross_revenue,
    COALESCE(i.order_count, 0)       AS order_count,
    i.avg_unit_price,
    COALESCE(w.wishlist_adds, 0)    AS wishlist_adds,
    COALESCE(w.wishlist_removes, 0) AS wishlist_removes
FROM {SILVER_SCHEMA}.dim_product dp
LEFT JOIN (
    SELECT product_key, SUM(quantity) AS quantity_sold, SUM(line_total_amount) AS gross_revenue,
           COUNT(DISTINCT order_id) AS order_count, AVG(unit_price) AS avg_unit_price
    FROM {SILVER_SCHEMA}.fact_order_item GROUP BY product_key
) i  ON dp.product_key = i.product_key
LEFT JOIN (
    SELECT product_key, SUM(CASE WHEN event_type = 'ADD' THEN 1 ELSE 0 END) AS wishlist_adds,
           SUM(CASE WHEN event_type = 'REMOVE' THEN 1 ELSE 0 END) AS wishlist_removes
    FROM {SILVER_SCHEMA}.fact_clickstream GROUP BY product_key
) w  ON dp.product_key = w.product_key
WHERE dp.is_current AND dp.product_id != 'UNKNOWN'
""")

spark.sql(f"""
CREATE OR REPLACE VIEW {GOLD_SCHEMA}.gold_customer_behavior AS
SELECT
    dc.customer_id, dc.customer_type,
    COALESCE(w.add_events, 0)    AS wishlist_adds,
    COALESCE(w.remove_events, 0) AS wishlist_removes,
    CAST(w.first_add_ts AS DATE) AS first_add_date,
    COALESCE(o.order_count, 0)   AS order_count,
    o.first_order_date,
    (COALESCE(w.add_events, 0) > 0 AND COALESCE(o.order_count, 0) > 0) AS converted,
    CASE WHEN COALESCE(w.add_events, 0) > 0 AND COALESCE(o.order_count, 0) > 0
         THEN DATEDIFF(o.first_order_date, CAST(w.first_add_ts AS DATE)) END AS days_from_first_add_to_first_order
FROM {SILVER_SCHEMA}.dim_customer dc
LEFT JOIN (
    SELECT customer_key, SUM(CASE WHEN event_type = 'ADD' THEN 1 ELSE 0 END) AS add_events,
           SUM(CASE WHEN event_type = 'REMOVE' THEN 1 ELSE 0 END) AS remove_events,
           MIN(event_timestamp) AS first_add_ts
    FROM {SILVER_SCHEMA}.fact_clickstream GROUP BY customer_key
) w ON dc.customer_key = w.customer_key
LEFT JOIN (
    SELECT f.customer_key, COUNT(*) AS order_count, MIN(d.calendar_date) AS first_order_date
    FROM {SILVER_SCHEMA}.fact_order f
    JOIN {SILVER_SCHEMA}.dim_date d ON f.order_date_key = d.date_key
    GROUP BY f.customer_key
) o ON dc.customer_key = o.customer_key
WHERE dc.is_current AND dc.customer_id != 'UNKNOWN'
""")

spark.sql(f"""
CREATE OR REPLACE VIEW {GOLD_SCHEMA}.gold_payment_analytics AS
SELECT
    fp.transaction_id, fp.order_id,
    dc.customer_id, dc.customer_type, dc.city, dc.state,
    dd.calendar_date AS payment_date, dd.year, dd.month, dd.month_name,
    fp.payment_method, fp.payment_status,
    fp.transaction_amount, fp.refund_amount,
    fp.refund_amount > 0 AS is_refund
FROM {SILVER_SCHEMA}.fact_payment fp
JOIN {SILVER_SCHEMA}.dim_customer dc ON fp.customer_key = dc.customer_key
JOIN {SILVER_SCHEMA}.dim_date      dd ON fp.payment_date_key = dd.date_key
""")
print("Customer-360 gold views created")

# COMMAND ----------

# DBTITLE 1,Executive summary mart (idempotent rebuild)
MART_SQL = f"""
CREATE OR REPLACE TABLE {GOLD_SCHEMA}.mart_executive_summary AS
SELECT s.*, q.quarantine_pending_rows
FROM (
    SELECT
        SUM(gross_order_amount)  AS total_gross_order_amount,
        SUM(recognized_revenue)  AS total_recognized_revenue,
        SUM(total_orders)        AS total_orders,
        ROUND(SUM(gross_order_amount) / SUM(total_orders), 2) AS avg_order_value,
        SUM(refunded_amount)     AS total_refunded_amount,
        ROUND(SUM(refunded_amount) / SUM(recognized_revenue), 4) AS refund_rate,
        SUM(wishlist_adds)       AS total_wishlist_adds,
        SUM(CASE WHEN wishlist_adds > 0 THEN 1 ELSE 0 END) AS customers_with_wishlist_activity,
        SUM(CASE WHEN wishlist_adds > 0 AND total_orders > 0 THEN 1 ELSE 0 END) AS wishlisted_customers_with_orders,
        ROUND(SUM(CASE WHEN wishlist_adds > 0 AND total_orders > 0 THEN 1 ELSE 0 END)
              / SUM(CASE WHEN wishlist_adds > 0 THEN 1 ELSE 0 END), 4) AS wishlist_conversion_rate,
        COUNT(*) AS total_customers
    FROM {GOLD_SCHEMA}.gold_customer_360
) s
CROSS JOIN (
    SELECT COUNT(*) AS quarantine_pending_rows
    FROM {DQ_SCHEMA}.bad_records
    WHERE processing_status = 'PENDING'
) q
"""
spark.sql(MART_SQL)
display(spark.table(f"{GOLD_SCHEMA}.mart_executive_summary"))

# COMMAND ----------

# DBTITLE 1,Gold validation & idempotency
GOLD_VIEWS = ["vw_conversion_rate_daily", "vw_cart_abandonment_daily", "vw_average_order_value",
              "vw_customer_lifetime_value", "vw_customer_churn_propensity", "gold_customer_kpi_daily",
              "gold_sales_performance", "gold_customer_360", "gold_product_performance",
              "gold_customer_behavior", "gold_payment_analytics"]

print("=== Gold view counts ===")
for v in GOLD_VIEWS:
    n = spark.sql(f"SELECT COUNT(*) AS n FROM {GOLD_SCHEMA}.{v}").first()["n"]
    assert n > 0, f"{v} is empty"
    print(f"{v}: {n:,} rows")

print("\n=== KPI cross-checks ===")
v_rec = spark.sql(f"SELECT SUM(recognized_revenue) AS s FROM {GOLD_SCHEMA}.gold_sales_performance").first()["s"]
f_rec = spark.sql(f"SELECT SUM(net_amount) AS s FROM {SILVER_SCHEMA}.fact_order WHERE order_status NOT IN ('CANCELLED', 'RETURNED')").first()["s"]
assert abs(v_rec - f_rec) < 0.01, f"recognized_revenue mismatch: {v_rec} vs {f_rec}"
print(f"recognized_revenue = {f_rec:,.2f} (view matches independent fact_order computation)")

mart = spark.table(f"{GOLD_SCHEMA}.mart_executive_summary").first()
view_orders = spark.sql(f"SELECT SUM(total_orders) AS s FROM {GOLD_SCHEMA}.gold_customer_360").first()["s"]
assert mart["total_orders"] == view_orders, "order totals mismatch"
print(f"total_orders = {view_orders:,} (mart matches gold_customer_360)")

conv = spark.sql(f"SELECT MIN(conversion_rate) AS mn, MAX(conversion_rate) AS mx FROM {GOLD_SCHEMA}.vw_conversion_rate_daily").first()
assert 0 <= conv["mn"] and conv["mx"] <= 1, "conversion rate out of [0,1]"
print(f"conversion_rate daily in [{conv['mn']}, {conv['mx']}]")

clv_chk = spark.sql(f"""
    WITH last_day AS (
        SELECT customer_id, activity_date, cumulative_clv FROM {GOLD_SCHEMA}.gold_customer_kpi_daily
        QUALIFY ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY activity_date DESC) = 1
    )
    SELECT COUNT(*) AS mismatched FROM last_day l
    JOIN {GOLD_SCHEMA}.vw_customer_lifetime_value v ON l.customer_id = v.customer_id
    WHERE ABS(l.cumulative_clv - v.historical_clv) > 0.01
""").first()["mismatched"]
assert clv_chk == 0, f"{clv_chk} customers with cumulative_clv != historical_clv"
print("cumulative_clv matches historical_clv for every customer")

print("\n=== Mart idempotency (rebuild) ===")
spark.sql(MART_SQL)
mart2 = spark.table(f"{GOLD_SCHEMA}.mart_executive_summary")
assert mart2.count() == 1
assert mart2.first()["total_orders"] == mart["total_orders"], "mart rebuild changed totals"
print(f"mart rebuilt idempotently: 1 row, totals unchanged (orders={mart['total_orders']:,})")
print("Gold layer validation: PASSED")
