# PROJECT STATUS - PS-03 E-commerce Customer 360 & Personalization Engine

Workspace: single Databricks Free Edition workspace (schema-suffix environment model).
Repo: https://github.com/PrexaPatel-Ken/E-Commerce-Amazon-Data-Pipeline
Branch mapping (standing rule): `develop`=DEV, `uat`=UAT, `main`=PROD.

## Phase tracker
| Phase | Scope | Status | Notes |
| --- | --- | --- | --- |
| 1 | Discovery | DONE (2026-12-29) | Sources verified in all 3 envs; 4 patterns confirmed; clickstream = wishlist events (Delta replay); Free Edition matrix compiled |
| 2 | Foundation | DONE (2026-12-29) | Catalogs `ecommerce_{dev,uat,prod}` x 6 schemas created + checkpoint volumes; repo seeded; environments/*.yml |
| 3 | Bronze (4 ingestion patterns) | DONE (2026-12-29) | Streaming first: availableNow Delta replay w/ checkpoints |
| 4 | Quality gate + quarantine + reprocessing | DONE (2026-12-29) | 15 rulesets; 317,033 evaluated / 297,788 valid / 19,245 quarantined; reprocess lifecycle proven |
| 5 | Silver Galaxy Schema | DONE (2026-12-29) | 6 dims (2x SCD2) + 5 facts; point-in-time keys; -1 unknown members; idempotent |
| 6 | Gold KPIs | DONE (2026-12-29) | 6 PS-03 KPI views + 5 Customer-360 views + mart_executive_summary; cross-checks passed |
| 7 | Governance + AI analytics | DONE (2026-12-29) | tag.* TBLPROPERTIES classification (44 objects), comments, ownership, lineage verified; AI/BI executive dashboard (2 pages, 11 data widgets, all verified). UC SET TAGS silently non-persistent on Free Edition — documented |
| 8 | GitHub CI/CD | DONE (2026-12-29) | CI offline quality gate + real unit tests; deploy workflows wired (repo sync + run-now + poll); DEV full-refresh job; PAT-secret one-time setup documented (.github/DEPLOYMENT.md) — workflows skip gracefully until secrets/vars are set |
| 9 | Validation (3 envs) | DONE (2026-12-30) | DEV 7/7 (run 189741889908781), UAT 7/7 (run 927477128284633), PROD 7/7 (run 669777530480296) — all job-triggered end-to-end; two fresh-environment bugs found and fixed (lazy `spark.table` existence check; master-table ingestion missing from notebook 02) |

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


## Phase 4 — DQ Gate & Quarantine (DEV) — COMPLETE (2026-12-29)

* `src/quality/dq_framework.py` ported and adapted (15 rulesets, new Bronze names) from the
  validated prior project; run via `notebooks/quality/03_dq_quarantine_gate.py`.
* Quarantine layer per PS-03: `quarantine.bad_records` (original JSON payload, first failed
  rule in priority order mandatory->dedupe->domain->range->FK->business, status PENDING),
  `quarantine.quality_rule_results` (per-run per-table per-rule failure counts, new),
  `quarantine.reprocessing_history` (every reprocess action, new),
  `audit.dq_run_summary` (run-level evaluated/valid/quarantined/pending).
* Added 3 master Bronze tables required by SCD2 dims / FK checks / CDC snapshot joins:
  bronze_master_customers (5,100), bronze_master_products (1,020), bronze_master_shipments (51,000) —
  full-fidelity watermark incremental ingestion, 0 missing vs source.
* Gate results (DEV): 317,033 rows evaluated / 297,788 valid (93.9%) / 19,245 quarantined —
  every injected discrepancy category caught: mandatory-null (customer_id across orders/
  transactions/clickstream), duplicate business keys (6,808), sentinel product FK violations
  (1,704), invalid payment methods (476), range violations (999), non-positive order amounts
  (954), negative transaction amounts (472), domain typos, out-of-order CDC duplicate changes.
* Reprocessing lifecycle proven: duplicate-key failures excluded (would trivially pass in
  isolation); reprocess run against unchanged masters re-evaluated 5,885 PENDING rows ->
  0 REPROCESSED / 5,885 STILL_PENDING, all logged in reprocessing_history.
* Gate idempotency proven: full re-run of a table added 0 quarantine rows.

---

## Phase 5 — Silver Galaxy Schema (DONE, DEV validated 2026-12-29)

**Notebooks:** `notebooks/silver/04_silver_dimensions.py`, `notebooks/silver/05_silver_facts.py`
(config via `%run ../bronze/00_config` → `environments/<env>.yml`; DQ framework from `src/quality/dq_framework.py`).

### Dimensions (`ecommerce_dev.silver`)
| Table | Type | Grain | Rows (DEV) |
|---|---|---|---|
| dim_date | static | calendar day | 1,461 (2025–2028) |
| dim_customer | SCD2 | customer version | 4,986 (master ∪ API-fill, unknown member) |
| dim_product | SCD2 | product version | 995 (master ∪ API-fill, unknown member) |
| dim_vendor | SCD1 | vendor | 192 |
| dim_promotion | SCD1 | promotion | 2,581 (coupons 715 ∪ vendor offers 1,865) |
| dim_channel | static | channel | 1 (unknown member only — documented constraint: wishlist-only clickstream, no sessions/channels in source) |

Surrogate keys `xxhash64`; **-1 = unknown member** present exactly once per dimension; every load is
MERGE-based, DQ-gated (`apply_dq`) and idempotent. SCD2 integrity: exactly one current row per business key.

### Facts (`ecommerce_dev.silver`)
| Table | Grain | Rows (DEV) | Notes |
|---|---|---|---|
| fact_order | order | 49,850 | aggregated from valid item events; discount/tax/shipping = 0 (not in source) |
| fact_order_item | order event | 94,115 | unit_price = order_amount/quantity |
| fact_payment | transaction | 48,025 | refund_amount derived from REFUNDED payments |
| fact_clickstream | wishlist event | 48,013 | session_id 'N/A' (no sessions in source) |
| fact_shipment | shipment | 19,455 | CDC replay (highest event_sequence wins); 'D' → DELETED tombstones (1,894); enriched from master snapshot |

Dimension keys resolve **point-in-time** against SCD2 dims (backdated → earliest version; unresolvable → -1;
unknown-member rates all <1%). Validated: business-key uniqueness (0 duplicates),
cross-fact consistency SUM(line_total)=SUM(gross)=282,907,851.09, idempotent re-runs (growth=0).

**Documented constraints:** no channel dimension in source (facts use channel_key=-1 → dim_channel unknown
member); promotions not linked to orders (promotion_key=-1); discount/tax/shipping not in order source.

---

## Phase 6 — Gold Analytics Layer (DONE, DEV validated 2026-12-29)

**Notebook:** `notebooks/gold/06_gold_analytics.py` — Gold reads **exclusively from Silver**.

### PS-03 daily KPI views (`ecommerce_dev.gold`)
| View | Grain | Rows (DEV) | Definition |
|---|---|---|---|
| vw_conversion_rate_daily | day | 365 | wishlist-ADD customers who also ordered / wishlist-ADD customers (documented: no cart events in source) |
| vw_cart_abandonment_daily | day | 365 | 1 − conversion (same approximation) |
| vw_average_order_value | day | 387 | Σ gross / orders from fact_order |
| vw_customer_lifetime_value | customer | 4,984 | historical_clv (recognized revenue) + predicted_clv_annualized (annualized run-rate proxy, documented; ML prediction later phase) |
| vw_customer_churn_propensity | customer | 4,984 | rule-based heuristic score 0.1–0.9 from inactivity vs personal avg order gap (documented; ML later) |
| gold_customer_kpi_daily | customer-day | 48,533 | daily orders/revenue/wishlist + running cumulative_clv |

### Customer-360 views + mart
gold_sales_performance (49,850), gold_customer_360 (4,985), gold_product_performance (994),
gold_customer_behavior (4,985), gold_payment_analytics (48,025);
mart_executive_summary (1-row KPI snapshot incl. quarantine_pending_rows; idempotent rebuild).

DEV executive snapshot: gross 281.97M / recognized 240.09M / 49,683 orders / AOV 5,675.41 /
refund_rate 2.41% / wishlist conversion 100% (synthetic data: every wishlist customer orders).
Validated: recognized_revenue equals independent fact_order computation; mart totals match views;
cumulative_clv == historical_clv for every customer; mart rebuild idempotent.

---

## Phase 7 — Governance + AI/BI Dashboard (DONE, DEV validated 2026-12-29)

**Notebook:** `notebooks/monitoring/07_governance.py` (repeatable per env via `%run ../bronze/00_config`)

### Governance (44 objects across bronze/silver/gold/quarantine/audit)
* **Classification:** every object carries `tag.layer`, `tag.environment`, `tag.domain` (orders/payments/engagement/shipments/catalog/customers/promotions/vendors/reference/quality/operations) and `tag.pii='true'` on the 8 customer-data tables/views — applied as **TBLPROPERTIES** and verified per object via `SHOW TBLPROPERTIES`.
* **Documented Free Edition limitation:** Unity Catalog `ALTER ... SET TAGS` parses and returns success but tags do NOT persist (verified via REST `GET /api/2.1/unity-catalog/tables/{name}` → `tags: []`, on both serverless Spark and the SQL warehouse). Classification therefore uses `tag.*` TBLPROPERTIES, which persist and are queryable. Upgrade path to native UC tags is a one-command re-apply when the workspace supports them.
* **Comments:** descriptive comments on all Silver dims/facts and Gold views + mart (SCD types, grains, documented constraints per object).
* **Ownership:** single owner (prexa.patel@kenexai.com) across all layer schemas, verified via `information_schema.tables.table_owner`.
* **Lineage:** `system.access.table_lineage` fully captures the bronze→silver→gold chain (e.g. dim_customer ← bronze_master_customers ∪ bronze_api_customers; bad_records ← all 15 bronze sources; 125 gold edges).

### AI/BI Executive Dashboard
`resources/dashboards/E-Commerce Customer 360 Executive Dashboard.lvdash.json` (git-tracked):
* **Page 1 — Executive Overview:** counters Recognized Revenue ($240.09M) / Total Orders (49,683) / AOV ($5,675) / Refund Rate (2.41%) from mart_executive_summary; drillable Recognized Revenue over Time (monthly default); Orders by Status donut.
* **Page 2 — Products, Churn & Payments:** Top-10 products by gross revenue (horizontal bar), wishlist adds by category, churn-propensity distribution (2,675/1,953/270/86 at 0.1/0.3/0.6/0.9), daily AOV trend, daily wishlist conversion trend, payment amount by method, refunded amount by status.
* **Datasets:** 4 local metric views over Gold views (sales/products/payments/churn) + 2 SQL datasets (daily KPIs, mart) — 6 datasets, 11 data widgets; every widget query verified SUCCESS with expected values on the workspace SQL warehouse.
* Note: dashboard refund counter uses mart (49,683 known-customer orders); payment-status chart uses gold_payment_analytics (48,025 transactions incl. unknown-customer orders) — scopes intentionally differ, matching Phase 6 definitions.

---

## Phase 8 — GitHub CI/CD Wiring (DONE 2026-12-29)

**Deployable unit:** workspace job `ecommerce-dev-full-refresh` (id 1021809656962940) — the whole
pipeline as 7 sequential notebook tasks (Bronze streaming → CDC/API/batch → DQ gate → Silver
dimensions → Silver facts → Gold analytics → Governance), each parameterized `environment=dev`
from `environments/dev.yml`. Runs inside the workspace with no secrets needed; everything is
idempotent so re-running an environment is always safe.

**CI (`ci.yml`, offline quality gate on every push/PR):** ruff lint, Python syntax, YAML validation
+ real unit tests in `tests/unit/`:
* `test_environments_config.py` — environments/*.yml invariants (env isolation: distinct catalogs/
schemas/suffixes; source read-only in `workspace` catalog; 6 layer schemas; checkpoint volume paths;
`environment=dev/uat/prod` job parameter; serverless `availableNow` trigger).
* `test_static_syntax.py` — all repo notebooks carry the Databricks notebook source header and parse
as valid Python after %magic stripping; every `%run` target exists; the executive dashboard JSON
is well-formed (named widgets on every page); the 8 PS-03 pipeline notebooks are present.

**Deploy workflows (`.github/workflows/deploy-{dev,uat,prod}.yml`):** branch mapping develop=DEV
(auto-deploy on push), uat=UAT and main=PROD (manual workflow_dispatch + GitHub environment
required reviewers = human promotion gates). Each deploy: sync the workspace Git folder to the
branch (`PATCH /api/2.0/repos/{id}`) → trigger that env's full-refresh job
(`POST /api/2.2/jobs/run-now`, idempotency token derived from commit SHA) → poll to TERMINATED and
fail unless `SUCCESS`.

**Free Edition constraint honored:** no service principals → deployment authenticates with a
user-scoped PAT stored as GitHub secrets. One-time setup (environments dev/uat/prod with approval
gates, secrets `DATABRICKS_HOST`/`DATABRICKS_TOKEN`, variables `DATABRICKS_REPO_ID`/`DEV_JOB_ID`)
is documented step-by-step in `.github/DEPLOYMENT.md`. Until configured, the deploy workflows skip
gracefully with an explanatory notice and the pipeline runs manually from the Jobs UI.

Validation: unit-test logic executed against the actual repo (all checks pass); full DEV pipeline
job run triggered end-to-end as the Phase 8 acceptance run — see Phase 9.

---

## Phase 9 — Validation & Promotion (ALL 3 ENVS COMPLETE 2026-12-30)

**DEV full-run validation — COMPLETE.** `ecommerce-dev-full-refresh` job (id 1021809656962940) run
189741889908781: all 7 tasks SUCCESS (Bronze streaming → CDC/API/batch → DQ gate → Silver
dimensions → Silver facts → Gold analytics → Governance), executing the committed repo code
end-to-end through the job the deploy workflows trigger. Governance task re-applied and re-verified
classification on all objects (hard asserts via SHOW TBLPROPERTIES).
Fix applied during acceptance: 07_governance was restructured into proper notebook cells
(`%run` in its own run-language cell, matching notebooks 01–06) — a single-cell file with `%run`
mid-cell silently fails with `CFG not defined` in job context.

**Two fresh-environment bugs found by UAT and fixed (both latent in DEV because DEV tables
pre-existed from interactive runs):**
1. `_table_exists()` used lazy `spark.table()` in try/except — on Spark Connect (serverless)
   it never raises for a missing table, so the check always returned True and the first run in a
   fresh catalog failed at the before-count with TABLE_OR_VIEW_NOT_FOUND. Replaced with eager
   `spark.catalog.tableExists` (commit ad7aaa1).
2. `bronze_master_{customers,products,shipments}` were created ad-hoc in DEV Phase 4 but never
   by a committed notebook — the DQ gate FK rules (and Silver dims/facts) require them. Added
   as three `master`-pattern entries to BRONZE_SOURCES in notebook 02 (commit dfd8341).

**UAT promotion — COMPLETE.** Branch `uat` created on GitHub and fast-forwarded
develop → uat (promotion = fast-forward). `ecommerce-uat-full-refresh` job (id 174039516323654)
run 927477128284633 (after 2 diagnostic/fix iterations): **7/7 tasks SUCCESS** (~10.5 min).
Validation vs 2.5x-DEV expectations — all exact:
* Bronze 15/15 tables exact: stream orders 255,000 / transactions 127,500 / clickstream 127,500 /
  CDC 65,065 / API 2,600+13,000 / batch 25,500+25,500+5,100+2,550+510 / masters 12,750+2,550+127,500.
* DQ: 792,625 evaluated / 744,356 valid (93.9% — same ratio as DEV) / 48,269 quarantined (PENDING).
* Silver: fact_order 124,570, fact_order_item 235,255, fact_payment 120,023, fact_clickstream
  120,076, fact_shipment 48,631, dim_customer 12,464, dim_product 2,481, dim_vendor 475,
  dim_promotion 6,446, dim_date 1,461.
* Gold: mart_executive_summary gross 703.72M / recognized 599.71M / 124,177 orders / AOV 5,667.05 /
  refund_rate 2.36% / 12,463 customers / quarantine_pending 48,269.
* Governance: tag.environment=uat + tag.layer/domain/PII verified (dim_customer customers/PII,
  mart operations, bronze_master_customers bronze/PII).

**PROD promotion — COMPLETE.** main fast-forwarded develop → main (1e6d35a → dfd8341).
`ecommerce-prod-full-refresh` job (id 407134960987071) run 669777530480296: **7/7 tasks SUCCESS**
(~9.5 min at 10x volume). Validation — all exact vs 10x-DEV expectations:
* Bronze 15/15 exact: stream orders 1,020,000 / transactions 510,000 / clickstream 510,000 /
  CDC 260,067 / API 10,400+52,000 / batch 102,000+102,000+20,400+10,200+2,040 /
  masters 51,000+10,200+510,000.
* DQ: 3,170,307 evaluated / 2,977,556 valid (93.9%) / 192,751 quarantined (PENDING).
* Silver: fact_order 498,304, fact_order_item 941,139, fact_payment 480,088, fact_clickstream
  480,185, fact_shipment 194,720, dim_customer 49,871, dim_product 9,908, dim_vendor 1,884,
  dim_promotion 25,906, dim_date 1,461.
* Gold: mart_executive_summary gross 2.82B / recognized 2.40B / 497,002 orders / AOV 5,675.74 /
  refund_rate 2.39% / 49,870 customers / quarantine_pending 192,751.
* Governance: tag.environment=prod + layer/domain/PII verified.

**Branch state at close:** develop == uat == main == dfd8341. Job ids for GitHub deploy vars
(optional, per .github/DEPLOYMENT.md): DEV_JOB_ID=1021809656962940,
UAT_JOB_ID=174039516323654, PROD_JOB_ID=407134960987071.
