# Databricks notebook source
# MAGIC %md
# MAGIC # PS-03 — Shared environment configuration loader
# MAGIC Single source of truth for ALL environment-specific values is
# MAGIC `environments/<env>.yml`. Transformations NEVER hardcode them.
# MAGIC Write-guards: source stays read-only (catalog `workspace`), target catalog
# MAGIC must be environment-scoped (`ecommerce_<env>`).

# COMMAND ----------

dbutils.widgets.dropdown("environment", "dev", ["dev", "uat", "prod"], "Environment")
ENVIRONMENT = dbutils.widgets.get("environment")

# COMMAND ----------

import yaml

REPO_ROOT = "/Workspace/Repos/prexa.patel@kenexai.com/E-Commerce-Amazon-Data-Pipeline"

def load_config(environment: str, repo_root: str = REPO_ROOT) -> dict:
    """Load environments/<env>.yml and enforce write-guards (fail fast)."""
    with open(f"{repo_root}/environments/{environment}.yml", "r") as f:
        cfg = yaml.safe_load(f)
    assert cfg["environment"] == environment, f"environment mismatch: {cfg['environment']} != {environment}"
    assert cfg["target"]["catalog"] == f"ecommerce_{environment}", "target catalog must be env-scoped"
    assert cfg["source"]["catalog"] == "workspace", "source catalog is the read-only generation platform"
    return cfg

CFG = load_config(ENVIRONMENT)

SRC_SCHEMA    = f"{CFG['source']['catalog']}.{CFG['source']['schema']}"          # READ-ONLY
BRONZE_SCHEMA = f"{CFG['target']['catalog']}.{CFG['target']['schemas']['bronze']}"
AUDIT_SCHEMA  = f"{CFG['target']['catalog']}.{CFG['target']['schemas']['audit']}"
CKPT_ROOT     = CFG["storage"]["checkpoint_root"]
CONTROL_TABLE = f"{BRONZE_SCHEMA}.bronze_ingestion_control"
RUN_LOG       = f"{AUDIT_SCHEMA}.ingestion_run_log"

print(f"environment={ENVIRONMENT} | source={SRC_SCHEMA} (READ-ONLY) | bronze={BRONZE_SCHEMA} | checkpoints={CKPT_ROOT}")
