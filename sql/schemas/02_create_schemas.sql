-- PS-03 Phase 2: medallion layer schemas + checkpoint volumes (idempotent, executed 2026-12-29)
-- Repeat this block per environment catalog (ecommerce_dev / ecommerce_uat / ecommerce_prod).
{% for env in ['dev','uat','prod'] %}
CREATE SCHEMA IF NOT EXISTS ecommerce_{{env}}.bronze     COMMENT 'Raw ingestion zone: append-only source payloads + audit metadata.';
CREATE SCHEMA IF NOT EXISTS ecommerce_{{env}}.silver    COMMENT 'Conformed Galaxy Schema: SCD2 dims and business-grain facts.';
CREATE SCHEMA IF NOT EXISTS ecommerce_{{env}}.gold      COMMENT 'KPI layer built exclusively from Silver.';
CREATE SCHEMA IF NOT EXISTS ecommerce_{{env}}.quarantine COMMENT 'Data quality gate output: bad_records, quality_rule_results, reprocessing_history.';
CREATE SCHEMA IF NOT EXISTS ecommerce_{{env}}.audit    COMMENT 'Pipeline monitoring: volumes, lag, SLA status.';
CREATE SCHEMA IF NOT EXISTS ecommerce_{{env}}.ml        COMMENT 'ML feature store and model outputs for churn/CLV.';
CREATE VOLUME IF NOT EXISTS ecommerce_{{env}}.bronze.checkpoints
  COMMENT 'Streaming checkpoint state (UC-managed; Free Edition has no external locations).';
{% endfor %}
