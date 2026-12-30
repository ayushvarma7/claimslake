# Architecture

```mermaid
flowchart LR
  A[CMS, openFDA, ICD-10 downloads on laptop] --> B[generator: weekly drops + control files]
  B -->|databricks fs cp| C[(volume /landing)]
  C -->|Auto Loader text mode| D[bronze: raw lines]
  D --> E[silver.records_*: one disposition per record]
  E --> Q[silver.quarantine]
  E --> F[silver: claim versions, header, line, drug events, coverage]
  F --> G[candidate gold star schema]
  G --> H{reconcile + publish gate}
  H -->|all checks pass| I[published gold -> metric view -> dashboard]
  H -->|any check fails| J[job fails and alerts; previous gold stays]
  E --> O[ops: file_audit, reconciliation, dq_results, pipeline_runs]
```

Job order: `check_landing -> run_pipeline -> reconcile -> publish_gate -> refresh_dashboard`.

Logic is in pure functions (`src/claimslake/transforms`, `quality`). Two thin shells call them: `pipelines/claims_pipeline.py` (Lakeflow, run on Databricks) and `local.py` (local Spark + Delta, used for every measured result here).

The picture above is hand-made. A Unity Catalog lineage screenshot is in the README.
