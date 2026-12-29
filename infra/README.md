# Infrastructure (optional enterprise path)

The core project runs on Databricks Free Edition with notebooks + Lakeflow Jobs and
does NOT depend on anything below. These are documented future enterprise enhancements:

* **Databricks Asset Bundles / Terraform**: supported by the CLI for this workspace, kept optional so the core project never depends on them.
* **Service principals**: not available on Free Edition; automated CD uses PAT-based secrets (`DATABRICKS_HOST`/`DATABRICKS_TOKEN`) or the documented manual deployment procedure.
* **External storage / Unity Catalog locations**: unavailable; all data is UC-managed.
* **Materialized views, RLS/column masking, ABAC**: unavailable; ordinary views + documented governance are used instead.

Decisions about adopting any of these belong to the enterprise upgrade, not this repo.
