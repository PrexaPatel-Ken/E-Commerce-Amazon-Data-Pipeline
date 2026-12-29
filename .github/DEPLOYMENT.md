# PS-03 CI/CD — Deployment Setup & Operation

## Pipeline (per environment)

GitHub push/PR → **CI** (`ci.yml`: ruff, Python syntax, YAML validation, unit
config/syntax tests) → **Deploy DEV** (every push to `develop`) → **Deploy UAT**
(manual dispatch, `uat` branch) → **Deploy PROD** (manual dispatch, `main` branch,
approval required).

Branch mapping (standing rule): `develop` = DEV, `uat` = UAT, `main` = PROD.

Each deploy workflow:
1. syncs the Databricks Git folder to the branch (`PATCH /api/2.0/repos/{id}`),
2. triggers that environment's full-refresh job (`POST /api/2.2/jobs/run-now`;
   `idempotency_token` derived from the commit SHA so re-runs don't double-fire),
3. polls the run (`GET /api/2.2/jobs/runs/get`) and fails the deploy unless the
   run ends `SUCCESS`.

The DEV full-refresh job `ecommerce-dev-full-refresh` runs the whole pipeline as
seven sequential notebook tasks (Bronze streaming → CDC/API/batch → DQ gate →
Silver dimensions → Silver facts → Gold analytics → Governance), each parameterized
with `environment=dev` from `environments/dev.yml`. Everything is idempotent, so
re-running an environment is always safe.

> Databricks Free Edition has no service principals, so the workflow
> authenticates with a user-scoped personal access token (PAT) stored as a
> GitHub secret. Without the one-time setup below, the deploy workflows skip
> gracefully and the pipeline can always be run manually from the Jobs UI.

## One-time setup (GitHub repo settings)

1. **Environments** (Settings → Environments): create `dev`, `uat`, `prod`.
   On `uat` and `prod`, add **Required reviewers** — these are the human
   promotion gates (UAT/PROD deploys wait for approval before running).
2. **Secrets** (Settings → Secrets and variables → Actions → Secrets):
   - `DATABRICKS_HOST` = workspace URL, e.g. `https://dbc-f7b67507-c9e6.cloud.databricks.com`
   - `DATABRICKS_TOKEN` = a Databricks **personal access token** you generate
     (User Settings → Developer → Access tokens). It is user-scoped: it carries
     your workspace permissions, so treat it like a password and rotate it on
     personnel changes. Never commit it to the repo.
3. **Variables** (Settings → Secrets and variables → Actions → Variables):
   - `DATABRICKS_REPO_ID` = `2558714183707256` (workspace Git folder ID of this repo)
   - `DEV_JOB_ID` = `1021809656962940` (`ecommerce-dev-full-refresh`)
   - `UAT_JOB_ID` / `PROD_JOB_ID` = set at Phase 9, after the UAT/PROD
     full-refresh jobs are created during environment promotion.

## Operating it

- **DEV**: automatic — every merge/push to `develop` that passes CI deploys.
  Force a deploy from the Actions tab (`Deploy DEV` → Run workflow) if needed.
- **UAT/PROD**: Actions tab → `Deploy UAT` / `Deploy PROD` → Run workflow →
  approve in the environment gate. Deploy logs link the workspace run page.
- **Manual fallback** (no GitHub setup at all): open the Databricks Jobs UI and
  run `ecommerce-dev-full-refresh` directly — the job reads the notebooks from
  the Git folder, so pull the branch in the Repos UI first if it changed.

## Troubleshooting

- Deploy skipped with `::notice::` → a secret/variable from the setup above is
  missing; the log names exactly which one.
- `403` on the deploy step → the PAT lacks permissions or was revoked; create a
  fresh token and update the `DATABRICKS_TOKEN` secret.
- Job run failed → open the run URL printed in the deploy log; each failed task
  shows the notebook and the failing cell (DQ/quarantine expectations are
  reported in `quarantine.quality_rule_results` and `audit.dq_run_summary`).
