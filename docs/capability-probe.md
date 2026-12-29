# Capability probe

Not run yet: it needs a Free Edition account. Run `scripts/probe/capability_probe.py` and fill this in.
The documented limits page was rechecked on 2026-12-29: serverless only, one SQL warehouse, 5 concurrent job tasks, one active pipeline per type, restricted internet, non-commercial.

| Feature | Result | Date | Error text | Fallback |
|---|---|---|---|---|
| Auto Loader from a volume | pending | | | COPY INTO |
| AUTO CDC | pending | | | not used by the design; see decision log |
| Column masks | pending | | | dynamic view with user-to-role table (governance/dynamic_view.sql) |
| Lineage | pending | | | hand-made diagram in docs/architecture.md |
| Metric views | pending | | | SQL view (governance/claims_metrics_view.sql) |
| Personal access token | pending | | | CLI OAuth login from the laptop |
| CLI bundle deploy | pending | | | import notebooks by hand |
| GitHub Actions deploy | pending | | | validate in CI, deploy from laptop |
| Groups | pending | | | role mapping table |
| System tables | pending | | | ops.pipeline_runs written by the job |
| Dashboard in a bundle | pending | | | import the .lvdash.json in the UI |
