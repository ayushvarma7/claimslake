# ClaimsLake

A payer receives claim files every week; some are late, duplicated or malformed, and some claims are later corrected or cancelled. Finance needs a paid amount it can trust, and operations needs to know which files failed and why. ClaimsLake turns weekly files into reconciled tables where every rejected record has a reason and every dollar ties back to a file.

**Start here:** [docs/EXPLAIN.md](docs/EXPLAIN.md), a plain walkthrough of the data's journey and each fundamental.

**Status:** the bundle deploys and the weekly job runs on Databricks Free Edition. Paid totals and row counts match the local Spark run, a rerun leaves gold unchanged, and a wrong control total blocks publishing (`results/databricks.json`). The three failure drills and the clustering benchmark in the next section also ran on Databricks; the timings and local drills further down are from **local Spark 3.5 and Delta**. Still pending: group membership for the steward role, deploy from GitHub Actions (`docs/needs-human.md`).

Architecture and job order: [docs/architecture.md](docs/architecture.md).

## What it looks like on Databricks

Captured on Databricks Free Edition. Email addresses are replaced with "owner".

### The job: five tasks in order

check_landing, run_pipeline, reconcile, publish_gate, refresh_dashboard.

![The five tasks, close up](docs/img/job_graph.png)

![The job: five tasks in order](docs/img/job_run.png)

### Run history

The red and cancelled runs are deliberate failure drills; the green ones are normal runs.

![Run history](docs/img/job_runs.png)

### The Lakeflow pipeline

Bronze, silver and gold tables and how they depend on each other.

The same graph, simplified so it can be read:

```mermaid
flowchart TB
  F["Landing volume: weekly files"] --> B1["bronze: claims_institutional_raw"]
  F --> B2["bronze: pde_raw"]
  F --> B3["bronze: beneficiary_raw"]
  B3 --> S3["silver: beneficiary_records, beneficiary"]
  B1 --> S1["silver: records_institutional"]
  B2 --> S2["silver: records_pde"]
  S3 --> S1
  S3 --> S2
  S1 --> C["silver: claim_version, claim_header, claim_line"]
  S2 --> D["silver: drug_event"]
  S3 --> M["silver: member_month, member_coverage"]
  S1 --> Q["silver: quarantine"]
  S2 --> Q
  S3 --> Q
  C --> GF["candidate gold facts: fct_claim, fct_claim_line, fct_claim_change"]
  D --> GF2["candidate gold facts: fct_drug_event"]
  M --> GF3["candidate gold facts: fct_member_month"]
  C --> GD["candidate gold dimensions: member, date, diagnosis, drug, provider"]
  S3 --> GD
```

Click any image to open it full size.

**Ingest: files to bronze to per-record verdicts**

![Pipeline ingest, close up](docs/img/pipeline_ingest.png)

**Silver to candidate gold**

![Pipeline silver to gold, close up](docs/img/pipeline_gold.png)

**Whole graph**

![The Lakeflow pipeline](docs/img/pipeline.png)

### Landing volume

Weekly files and control files as uploaded, one folder per source.

![Landing volume](docs/img/volume_landing.png)

### Catalog: published gold

Star schema, metric views and mask functions in Unity Catalog.

![Catalog: published gold](docs/img/catalog_gold.png)

### A gold table

Columns of fct_claim, with the column mask on member_id.

![A gold table](docs/img/table_fct_claim.png)

### Quarantine

Rejected records kept with their source file.

![Quarantine](docs/img/table_quarantine.png)

### Lineage

From the candidate table to published fct_claim and both metric views.

![Lineage](docs/img/lineage_graph.png)

### Lineage, list view

Upstream and downstream jobs, tables and the dashboard.

![Lineage, list view](docs/img/lineage.png)

### Dashboard: finance

![Dashboard: finance](docs/img/dashboard_finance.png)

### Dashboard: data operations

Freshness, rows per week, rejects by reason, reconciliation and failed checks.

![Dashboard: data operations](docs/img/dashboard_operations.png)

### Dashboard: diagnoses and stays

![Dashboard: diagnoses and stays](docs/img/dashboard_clinical.png)

### Dashboard: pharmacy and members

![Dashboard: pharmacy and members](docs/img/dashboard_pharmacy.png)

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
