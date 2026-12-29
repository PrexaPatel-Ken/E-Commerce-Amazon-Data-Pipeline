# E-Commerce-Amazon-Data-Pipeline
## PS-03: E-commerce Customer 360 & Personalization Engine

End-to-end e-commerce Customer 360 data platform on **Databricks Free Edition**
(Unity Catalog, PySpark, Delta Lake, GitHub CI/CD).

### Architecture
Four ingestion patterns (API, Batch, CDC, Streaming) land in **Bronze**, pass a
mandatory **data-quality gate** (valid rows to Silver, invalid rows to Quarantine with
reprocessing), form a **Galaxy Schema** in Silver, and feed KPI **Gold** views and marts.

```
workspace.ecommerce_source_{dev,uat,prod}  (sources, READ-ONLY)
        |
        v  API / Batch / CDC / Streaming(availableNow replay)
ecommerce_{dev,uat,prod}.bronze   (+ bronze.checkpoints volume)
        |
        v  quality gate (quarantine.bad_records, quality_rule_results, reprocessing_history)
ecommerce_{dev,uat,prod}.silver   (dim_* / fact_* Galaxy Schema, SCD2)
        |
        v
ecommerce_{dev,uat,prod}.gold     (vw_* KPI views, gold_customer_kpi_daily)
ecommerce_{dev,uat,prod}.audit    (pipeline monitoring)     ecommerce_* .ml (churn/CLV models)
```

### Environments (single workspace, schema-suffix model)
Databricks Free Edition provides one workspace per account. The three environments
are isolated by **catalog**: `ecommerce_dev`, `ecommerce_uat`, `ecommerce_prod`
(each with bronze/silver/gold/quarantine/audit/ml schemas), driven entirely by
`environments/<env>.yml` - no environment value is hardcoded in transformations.

| Environment | Catalog | Source schema | Data profile | Git branch |
| --- | --- | --- | --- | --- |
| DEV | `ecommerce_dev` | `workspace.ecommerce_source_dev` | 10% | `develop` |
| UAT | `ecommerce_uat` | `workspace.ecommerce_source_uat` | 25% | `uat` |
| PROD | `ecommerce_prod` | `workspace.ecommerce_source_prod` | 100% | `main` |

### Naming conventions
* Bronze tables: `bronze_<pattern>_<source>` (e.g. `bronze_stream_clickstream`)
* Silver: `dim_*` (SCD2) / `fact_*` (business grain)
* Gold: `vw_<kpi>_<grain>`, mart `gold_customer_kpi_daily`
* Quarantine: `bad_records`, `quality_rule_results`, `reprocessing_history`
* Audit metadata columns: `_source_system`, `_batch_id`, `_record_hash`, `_ingested_at`

### Repository structure
See `PROJECT_STATUS.md` for the phase plan and current status; `infra/README.md` for the
optional enterprise upgrade path (DABs/Terraform/service principals).

### Quickstart (DEV)
1. Run the Bronze notebooks (streaming first) with `environment=dev`.
2. Run the DQ gate, then Silver, then Gold notebooks.
3. All runs are idempotent (MERGE-based); re-runs must not duplicate rows.
