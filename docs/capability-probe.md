# Capability probe

Run on a Free Edition workspace on 2026-12-30 with `scripts/probe/capability_probe.py` and a real bundle deploy.
The documented limits page was rechecked on 2026-12-29: serverless only, one SQL warehouse, 5 concurrent job tasks, one active pipeline per type, restricted internet, non-commercial.

| Feature | Result | Date | Error text | Fallback |
|---|---|---|---|---|
| Auto Loader from a volume | pass | 2026-12-30 |  | COPY INTO |
| AUTO CDC | not tested |  |  | not used by the design; see decision log |
| Column masks | pass | 2026-12-30 |  | dynamic view with user-to-role table (governance/dynamic_view.sql) |
| Lineage | partial | 2026-12-30 | REST API shows table lineage; UI screenshot in docs/img/lineage_graph.png | hand-made diagram in docs/architecture.md |
| Metric views | pass | 2026-12-30 |  | SQL view (governance/claims_metrics_view.sql) |
| Personal access token | not tested |  |  | CLI OAuth login from the laptop |
| CLI bundle deploy | pass | 2026-12-30 | after renaming a duplicate resource key | import notebooks by hand |
| GitHub Actions deploy | pending |  |  | validate in CI, deploy from laptop |
| Groups | pass | 2026-12-30 | is_account_group_member runs; group membership not set up | role mapping table |
| System tables | fail | 2026-12-30 | TABLE_OR_VIEW_NOT_FOUND: system.access.table_lineage | ops.pipeline_runs written by the job |
| Dashboard in a bundle | pass | 2026-12-30 | deploys; page rendering not yet checked | import the .lvdash.json in the UI |
