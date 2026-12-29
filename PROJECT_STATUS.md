# PROJECT STATUS - PS-03 E-commerce Customer 360 & Personalization Engine

Workspace: single Databricks Free Edition workspace (schema-suffix environment model).
Repo: https://github.com/PrexaPatel-Ken/E-Commerce-Amazon-Data-Pipeline
Branch mapping (standing rule): `develop`=DEV, `uat`=UAT, `main`=PROD.

## Phase tracker
| Phase | Scope | Status | Notes |
| --- | --- | --- | --- |
| 1 | Discovery | DONE (2026-12-29) | Sources verified in all 3 envs; 4 patterns confirmed; clickstream = wishlist events (Delta replay); Free Edition matrix compiled |
| 2 | Foundation | DONE (2026-12-29) | Catalogs `ecommerce_{dev,uat,prod}` x 6 schemas created + checkpoint volumes; repo seeded; environments/*.yml |
| 3 | Bronze (4 ingestion patterns) | PENDING | Streaming first: availableNow Delta replay w/ checkpoints |
| 4 | Quality gate + quarantine + reprocessing | PENDING | |
| 5 | Silver Galaxy Schema | PENDING | dim_customer SCD2, dim_product SCD2, dim_channel (constrained), dim_promotion, dim_date; fact_order, fact_payment, fact_clickstream |
| 6 | Gold KPIs | PENDING | vw_conversion_rate_daily, vw_cart_abandonment_daily, vw_customer_lifetime_value, vw_average_order_value, vw_customer_churn_propensity, gold_customer_kpi_daily |
| 7 | Governance + AI analytics | PENDING | UC permissions/tags/ownership, lineage, AI/BI dashboards, Genie where available |
| 8 | GitHub CI/CD | PARTIAL | Offline CI workflow in place (lint/YAML/pytest); deploy workflows are skeletons - full automation blocked pending PAT secrets (no service principals on Free Edition) |
| 9 | Validation (3 envs) | PENDING | |

## Key decisions (user-approved)
1. New dedicated repo `E-Commerce-Amazon-Data-Pipeline` (validated code migrated from `E-Commerce-Amazon` as the starting point).
2. Option B target layout: env catalogs `ecommerce_dev/_uat/_prod` with plain layer schemas bronze/silver/gold/quarantine/audit/ml.
3. Single-workspace schema-suffix environment model (new workspaces cannot be created from within Databricks Free Edition).
4. Branch mapping develop/uat/main = DEV/UAT/PROD.

## Free Edition compatibility (verified)
| Feature | Status |
| --- | --- |
| PySpark / Delta / Spark SQL / serverless | Working |
| Structured Streaming | Working with `availableNow` trigger only (no processingTime) |
| Unity Catalog (catalogs, schemas, volumes, governance, lineage) | Working |
| Lakeflow Jobs, DABs CLI, PAT tokens | Working |
| AI/BI dashboards, Genie | Available in workspace |
| Service principals / automated CD | NOT available - PAT secrets or documented manual deployment |
| External storage, materialized views, RLS/ABAC | Not used - documented workarounds/upgrade path |

## Known source facts (Phase 1)
* Clickstream = wishlist add/remove events only (no sessions/device/traffic) -> dim_channel constrained; conversion/cart-abandonment computed on the wishlist funnel and documented as such.
* Promotions are not linked to orders -> fact promotion_key = unknown member (-1).
* `source_shipments_events` is empty by design in all envs; CDC (`source_shipment_cdc_events`) is the shipment source of truth.
* Refund amounts are derived from `Refunded` transactions.


## Phase 3 — Bronze (DEV) — COMPLETE (2026-12-29)

* 12 Bronze tables in `ecommerce_dev.bronze`: bronze_stream_{orders,transactions,clickstream,shipments_events},
  bronze_cdc_shipments, bronze_api_{products,customers}, bronze_batch_{vendor_catalog,inventory,vendor_offers,coupons,vendors},
  bronze_ingestion_control; audit log in `ecommerce_dev.audit.ingestion_run_log`.
* Streaming = true Delta-to-Delta Structured Streaming, availableNow trigger, per-source checkpoints
  under /Volumes/ecommerce_dev/bronze/checkpoints (serverless-compatible).
* Validated in DEV: completeness (source ⊆ bronze, 12/12 tables, 0 missing),
  streaming restart idempotency (re-run +0 duplicates), CDC watermark idempotency (re-read 0 rows),
  sources untouched (read-only).
* Note: first run of CTAS-created tables reports load via rows_read; rows_merged metric
  corrected in committed notebooks (before-count taken pre-CTAS).
