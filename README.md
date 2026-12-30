# ClaimsLake

A payer receives claim files every week; some are late, duplicated or malformed, and some claims are later corrected or cancelled. Finance needs a paid amount it can trust, and operations needs to know which files failed and why. ClaimsLake turns weekly files into reconciled tables where every rejected record has a reason and every dollar ties back to a file.

**Start here:** [docs/EXPLAIN.md](docs/EXPLAIN.md), a plain walkthrough of the data's journey and each fundamental.

**Status:** the bundle deploys and the weekly job runs on Databricks Free Edition. Paid totals and row counts match the local Spark run, a rerun leaves gold unchanged, and a wrong control total blocks publishing (`results/databricks.json`). Timings, drills and benchmark below are from **local Spark 3.5 and Delta**. Still pending: group membership for the steward role, deploy from GitHub Actions (`docs/needs-human.md`).

Architecture and job order: [docs/architecture.md](docs/architecture.md).

## Screenshots (Databricks)

Taken before the latest changes to resend handling, beneficiary checks and reconciliation, so the data operations page, job run, pipeline and lineage pictures show the earlier version (for example, no `beneficiary_records` table and fewer disposition types).

| Finance | Data operations |
|---|---|
| ![Finance page](docs/img/dashboard_finance.png) | ![Data operations page](docs/img/dashboard_operations.png) |
| ![Diagnoses and stays](docs/img/dashboard_clinical.png) | ![Pharmacy and members](docs/img/dashboard_pharmacy.png) |

![Job run](docs/img/job_run.png)
![Pipeline](docs/img/pipeline.png)
![Lineage of fct_claim](docs/img/lineage_graph.png)

## Checks on Databricks

| Check | Result |
|---|---|
| Delivery withheld | job fails at `check_landing` |
| Control file present, data file missing | job fails at `check_landing` |
| Run cancelled mid pipeline, then rerun | gold unchanged, rerun succeeds |
| Liquid clustering, files read per query (4.17M rows, 5 runs; 12 files unclustered, 9 clustered) | 12 down to 4 to 7 |
| Bytes read, three queries | 27% to 63% lower |
| Query time | no meaningful change (0.21 to 0.27 s either way) |

Both benchmark tables were compacted to the same target file size before measuring.

Raw data: `results/databricks_drills.json`, `results/databricks_benchmark.csv`. Reprocess a range with `scripts/backfill.py`.

## Results (measured, local)

| Measure | Value | Source |
|---|---|---|
| Records in weekly files | 1,191,925 in 265 deliveries | `results/drills.json` |
| Gold paid against expected, all three sources | difference 0.00 | `results/defect_scores.json` |
| Injected defects (7 types) | precision 1.0, recall 1.0 | `results/defect_scores.json` |
| Claims in gold | 416,836, plus 510,880 drug events | `results/defect_scores.json` |
| Full run on a laptop | 91 to 114 s | `results/run_times.json` |
| Failure drills | 9 of 9 passed | `results/drills.md` |
| Layout test, 4.17M rows | files read 14 to 4 or 5 | `results/benchmark_summary.csv` |
| Drug events with a known package code | 14.1% | `results/run_times.json` |
| Claims with a 2023 ICD-10 diagnosis code | 96.9% | `results/run_times.json` |

The perfect defect scores reflect rules written for the defect types that were injected. They show nothing is lost or misclassified, not that unknown kinds of error would be caught.

## Run it

Needs Python 3.12, Java 11 or 17, about 2 GB of disk.

```bash
make setup
```
```bash
make download
```
```bash
make generate
```
```bash
make run
```
```bash
make score drills analysis test
```

## Data
- CMS Synthetic Medicare Enrollment, Fee-for-Service Claims and Prescription Drug Event files. Released for public use. The claims are synthetic, and defects, denials, replacements and voids are injected by `generator/`.
- openFDA NDC directory, CC0.
- ICD-10-CM 2023 code descriptions, CMS.

## Five decisions
1. Bronze keeps raw text, so truncated records are seen.
2. A claim is accepted or rejected whole.
3. The current version is the highest version number, recomputed, not applied as CDC.
4. Gold is published only when reconciliation passes.
5. Header amounts live only at claim grain.

Details: [decision log](docs/decision-log.md), [data dictionary](docs/data-dictionary.md), [metrics](docs/metric-definitions.md), [runbook](docs/runbook.md), [findings](analysis/findings_memo.md).

## Next
Test the masks as steward and analyst users, record the demo, then add carrier claims.
