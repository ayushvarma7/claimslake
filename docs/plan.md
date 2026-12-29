# Plan

1. M0: probe notebook for unconfirmed Free Edition features; results stay pending until run in a workspace.
2. M1: download and profile CMS, openFDA, ICD-10; seeded generator with drops, control files, answer key.
3. M2 to M4: bronze, silver, gold, reconciliation and gate as pure PySpark functions with a local Delta runner and thin Lakeflow wrappers.
4. M5: job, alerts, masking, runbook. M6: CI and deploy workflows. M7: analysis, benchmark, dashboard, memo.
5. Every number in docs comes from `results/`; local measurements are labelled local Spark, not Databricks.

## What looks wrong or risky in the brief

- AUTO CDC cannot retract a version that a later delivery proves conflicting. Silver recomputes the current version instead (see decision log).
- A CSV reader silently fills short rows with nulls, so "wrong field count" needs raw text parsing.
- A gate across several gold tables is not atomic on Delta; publish copies one table at a time.
