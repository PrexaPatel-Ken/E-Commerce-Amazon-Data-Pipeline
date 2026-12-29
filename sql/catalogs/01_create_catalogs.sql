-- PS-03 Phase 2: environment catalogs (idempotent, executed 2026-12-29)
CREATE CATALOG IF NOT EXISTS ecommerce_dev
  COMMENT 'DEV target catalog for the E-commerce Customer 360 platform (PS-03). Sources remain read-only in workspace.ecommerce_source_dev.';
CREATE CATALOG IF NOT EXISTS ecommerce_uat
  COMMENT 'UAT target catalog for the E-commerce Customer 360 platform (PS-03). Sources remain read-only in workspace.ecommerce_source_uat.';
CREATE CATALOG IF NOT EXISTS ecommerce_prod
  COMMENT 'PROD target catalog for the E-commerce Customer 360 platform (PS-03). Sources remain read-only in workspace.ecommerce_source_prod.';
