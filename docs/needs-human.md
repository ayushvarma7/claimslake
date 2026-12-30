# Steps only you can do

Done on 2026-12-30: account, CLI login, capability probe, bundle deploy (dev), data upload, job run, masks, metric view. What is left:

- Create groups `claims_steward` and `claims_analyst`, add yourself to steward, run `governance/masks.sql`, and query as each.
- Open the dashboard, check both pages render, screenshot them into `docs/img/`; take the lineage screenshot.
- On a dev target, build the dashboard with your schema prefix (`scripts/build_dashboard.py --prefix ...`) before deploying.
- Kill-task and withheld-file drills on Databricks, the benchmark on serverless, GitHub Actions deploy secrets, demo.

The full original steps follow.

## 1. Databricks account and login
1. Sign up for Databricks Free Edition: https://www.databricks.com/learn/free-edition
2. Install the CLI: `brew tap databricks/tap && brew install databricks`
3. Log in: `databricks auth login --host https://<your-workspace>` (never commit the URL).

## 2. Capability probe (M0)
Import `scripts/probe/capability_probe.py` as a notebook, run it, and fill in `docs/capability-probe.md`.

## Note on downloads
`make download` needs no login. It fetches about 500 MB from data.cms.gov, cms.gov and api.fda.gov.

## 3. Load data and deploy (M2 to M5)
1. `make download generate` on the laptop.
2. `export BUNDLE_VAR_warehouse_id=<SQL warehouse id>` then `databricks bundle deploy -t dev`.
3. `python scripts/upload.py --volume /Volumes/workspace/claimslake_dev_bronze/files`
4. `databricks bundle run -t dev weekly`
If the job client version or pipeline settings are rejected, record the error in `docs/capability-probe.md`.
Note: `mode: development` prefixes resource names and may also prefix schema names; check the names in the catalog and pass the same ones to steps 3 and 6.

## 4. Confirm on Databricks (all pending)
- Row counts, gate and totals match `results/defect_scores.json`.
- Kill a task mid-run and confirm the retry; withhold a file and follow the runbook.
- Run `governance/masks.sql` or `governance/dynamic_view.sql`; query as analyst and steward.
- Take the lineage screenshot.
- Create the metric view from `governance/claims_metrics.metric_view.sql`.
- Add your email to job failure notifications in the UI.

## 5. GitHub (M6)
1. Create the repository and push.
2. Add environment `demo` with required reviewers and secrets `DATABRICKS_HOST`, `DATABRICKS_TOKEN`, `DATABRICKS_WAREHOUSE_ID`; then set repository variable `DEPLOY_ENABLED=true`.
3. Open a pull request with a broken transform and confirm CI blocks it (branch protection: require `checks`).

## 6. Dashboard, benchmark, demo (M7)
1. `python scripts/build_dashboard.py --prefix <your schema prefix>`, deploy, open both pages, take screenshots into `docs/img/`.
2. Check each dashboard number against `analysis/` SQL run in the SQL editor.
3. Benchmark on serverless with result caching off (`SET use_cached_result = false`), using the query profile for files and bytes read.
4. Record the demo (3 to 5 minutes): bad file, failed gate, alert, quarantine, fixed file, totals reconcile, one finance answer.
