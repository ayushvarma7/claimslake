# ClaimsLake explained

One page to read before explaining the project to someone else.

## The problem in one line

Claim files arrive every week, some late, broken or repeated, and finance needs one paid amount that can be trusted.

## The journey of the data

```mermaid
flowchart LR
  A[Weekly files + control files] --> B[Landing check]
  B --> C[Bronze: raw lines]
  C --> D[Silver: one verdict per record]
  D --> E[Quarantine]
  D --> F[Silver: current claims, members]
  F --> G[Candidate gold: star schema]
  G --> H{Reconcile}
  H -->|pass| I[Published gold, metrics, dashboard]
  H -->|fail| J[Job fails, old gold stays]
```

1. **Files arrive.** Each sender drops a file with a small control file: row count, claim count, paid total and checksum.
2. **Landing check.** Is any file overdue, damaged, unannounced or missing its data? If so the job stops here.
3. **Bronze.** Every line is stored exactly as received. Nothing is fixed or dropped.
4. **Silver verdicts.** Lines are split into columns, typed and checked. Each record gets exactly one verdict: ACCEPTED, QUARANTINED (with reasons), DUPLICATE or SUPERSEDED.
5. **Silver tables.** Accepted records become claim versions, then the current version of each claim. Member files become monthly enrolment and plan history.
6. **Candidate gold.** Facts and dimensions are built into a holding schema.
7. **Reconcile.** Totals are compared with what the senders declared, and gold is compared with the accepted records.
8. **Publish.** Only if every check passes is candidate gold copied over the published gold.

The same transform code runs on a laptop ([local.py](../src/claimslake/local.py)) and on Databricks ([claims_pipeline.py](../src/claimslake/pipelines/claims_pipeline.py)).

## Fundamentals

### Grain
- **What:** what one row of a table means.
- **Why:** if you do not know it, sums double count. The paid amount repeats on every claim line.
- **Where:** [data-dictionary.md](data-dictionary.md), [gold.py](../src/claimslake/transforms/gold.py).
- **Say:** "The header amount lives only in `fct_claim`, one row per claim. `fct_claim_line` has line charges only, so nobody can sum paid across lines by mistake."

### Star schema
- **What:** fact tables (events with amounts) joined to dimension tables (descriptions).
- **Why:** analysts write simple joins and get the same answer.
- **Where:** `gold_tables` in [model.py](../src/claimslake/model.py).
- **Say:** "Claims, lines, drug events and member months are facts; member, date, diagnosis, drug and provider are dimensions. A missing match points to an UNKNOWN row, so no fact row disappears in a join."

### SCD1 and SCD2
- **What:** SCD1 keeps only the latest value. SCD2 keeps every version with from and to dates.
- **Why:** a claim needs its latest state; a member needs the state on the day of service.
- **Where:** `claim_header` in [claims.py](../src/claimslake/transforms/claims.py) (SCD1), `dim_member` and `member_coverage` in [coverage.py](../src/claimslake/transforms/coverage.py) (SCD2).
- **Say:** "Claims are SCD1: the highest version number wins. Members are SCD2: a fact joins the member version whose date range contains the service date."

### Idempotency
- **What:** running twice gives the same result as running once.
- **Why:** jobs get retried and files get sent twice.
- **Where:** Auto Loader checkpoints skip files already read; duplicates are detected in [classify.py](../src/claimslake/transforms/classify.py); drills in [drills.py](../scripts/drills.py).
- **Say:** "Ingest skips files it has read, and everything after bronze is recomputed from bronze. I tested it by killing runs halfway and comparing a hash of gold with an uninterrupted run."

### Incremental load and full recompute
- **What:** incremental handles only new data; full recompute rebuilds from all of it.
- **Why:** incremental is cheaper, recompute is simpler and cannot drift.
- **Where:** [autoloader.py](../src/claimslake/ingest/autoloader.py) is incremental; silver and gold are recomputed.
- **Say:** "Only bronze is incremental. A late file can change the verdict on an earlier record, so I recompute silver and gold; at 100 times the size the first change would be MERGE on the affected claims."

### Deduplication
- **What:** recognising the same thing sent twice.
- **Why:** otherwise paid is counted twice.
- **Where:** [classify.py](../src/claimslake/transforms/classify.py).
- **Say:** "A repeated line, or a claim version resent with identical content, is marked DUPLICATE. It is kept and counted, not silently deleted."

### Late and corrected data
- **What:** records that arrive after their week, or replace earlier ones.
- **Why:** past months change, and reports have to say so.
- **Where:** `claim_header` and `claim_change` in [claims.py](../src/claimslake/transforms/claims.py); resend rules in [classify.py](../src/claimslake/transforms/classify.py).
- **Say:** "Order of arrival does not matter: the highest version wins, and a corrected resend of a rejected claim repairs it. `fct_claim_change` records what each arrival changed, so I can show how a month moved."

### Data quality and quarantine
- **What:** rules applied to each record; failures are set aside with a reason.
- **Why:** bad rows must not reach finance and must not vanish.
- **Where:** [rules.py](../src/claimslake/quality/rules.py), [classify.py](../src/claimslake/transforms/classify.py).
- **Say:** "A claim is accepted or held whole, because paying half a claim is wrong. Every rejected record is in a quarantine table with its reason and file, so the sender can fix it."

### Reconciliation
- **What:** independent totals that must agree.
- **Why:** rules check rows one by one; reconciliation catches what is missing or doubled.
- **Where:** [reconciliation.py](../src/claimslake/quality/reconciliation.py).
- **Say:** "For each file's latest delivery, rows, claims and paid must match the control file. Gold must also match the accepted records on counts and paid, lose no claim, keep keys unique and find a member for every fact; any failure blocks publishing."

### Orchestration
- **What:** tasks run in order, with retries, stopping on failure.
- **Why:** publishing must never run after a failed check.
- **Where:** [job.yml](../resources/job.yml), [jobs.py](../src/claimslake/jobs.py).
- **Say:** "One Lakeflow job: check landing, run pipeline, reconcile, publish gate, refresh dashboard. Each task retries once, and a failed gate fails the job."

### CI/CD
- **What:** every push is tested automatically; deployment is defined in code.
- **Why:** a broken transform should not reach the workspace.
- **Where:** [ci.yml](../.github/workflows/ci.yml), [databricks.yml](../databricks.yml), [deploy.yml](../.github/workflows/deploy.yml).
- **Say:** "Each push runs lint, type checks, tests and a secret scan, and the whole workspace setup is an asset bundle. I deploy from my laptop; the deploy workflow is written but switched off."

### Governance
- **What:** who can see what, and where data came from.
- **Why:** member identifiers and birth dates are sensitive.
- **Where:** [masks.sql](../governance/masks.sql), [dynamic_view.sql](../governance/dynamic_view.sql), [claims_metrics.metric_view.sql](../governance/claims_metrics.metric_view.sql).
- **Say:** "Unity Catalog column masks hash the member ID and reduce birth date to the year for anyone outside the steward group. The hash is unsalted, so this is pseudonymous, not anonymous."

### Partitioning and clustering
- **What:** arranging files so a query reads fewer of them.
- **Why:** less reading is faster and cheaper at scale.
- **Where:** [benchmark.py](../scripts/benchmark.py), [databricks_benchmark.py](../scripts/databricks_benchmark.py).
- **Say:** "I did not partition: the tables are too small, and partitions would make many tiny files. On a copy ten times larger, liquid clustering cut the files read per query from all 12 to between 4 and 7 (of 9), with no real change in query time, and I have not applied it to the gold tables."

### Monitoring
- **What:** knowing a run failed, was late or looks different.
- **Why:** silent failure is worse than a loud one.
- **Where:** `ops` tables written in [jobs.py](../src/claimslake/jobs.py), the data operations dashboard page, [runbook.md](runbook.md).
- **Say:** "Every run records file audit, checks, rule failures and its result, and the job has a duration rule. Email alerts and reject-rate thresholds are not set up."

## Likely questions

**Why keep bronze as raw text?** A CSV reader fills short rows with nulls, which hides truncation.

**Why not AUTO CDC or MERGE?** A later file can show that an accepted record was wrong. Recomputing handles that; an applied change does not undo itself.

**What happens if a sender stops sending?** The landing check compares the schedule with today's date (or `--as-of`) and fails after three weeks.

**The sender's control total is wrong. Now what?** The gate fails and the old gold stays. They resend under a new week, and the newer delivery replaces the failing one.

**How do you know the numbers are right?** Defects are injected with a hidden answer key that the pipeline never reads. A scoring script compares against it.

**Perfect precision and recall: is that believable?** Only because the rules were written for those defect types. It shows nothing is lost or misfiled, not that new kinds of error would be caught.

**What would you change at 100 times the volume?** MERGE only the affected claims, apply clustering to the large facts, and publish by swapping views so all tables change together.

## Honest limits

- The data is a public CMS sample with injected problems, so the findings say little about real healthcare.
- Silver and gold are fully recomputed each run.
- Publishing copies one table at a time, so it is not atomic across tables.
- Masks were not tested with real steward and analyst users.
- CI does not deploy; timings come from a laptop and a small free warehouse.
- There is no streaming here: files are loaded in batches (Auto Loader uses the streaming API only to remember which files it has read). Kafka and streaming belong to the other project, CartToCash, where they are being added.

## Job requirements and evidence

The share is the data engineering column in [portfolio-projects-overview.md](../../portfolio-projects-overview.md): how many of the sampled company postings mention the term.

| Term | Share % | Evidence here |
|---|---|---|
| Python | 79 | `src/claimslake`, typed and tested |
| SQL | 75 | `analysis/`, `governance/` |
| ETL / ELT | 69 | bronze, silver, gold |
| Data quality | 55 | rules, quarantine, scoring |
| Orchestration | 55 | Lakeflow job, five tasks |
| SLA / reliability | 52 | publish gate, freshness, drills, runbook |
| Testing | 48 | `tests/unit`, `tests/integration` |
| Monitoring / alerting | 48 | ops tables and dashboard; no alert addresses configured |
| Data modeling | 45 | star schema, SCD1 and SCD2 |
| Warehouse / lakehouse | 45 | Delta medallion tables, SQL warehouse |
| APIs / services | 41 | partial: openFDA client for one download; no service of its own |
| Documentation | 37 | this page, decision log, data dictionary |
| Tuning | 34 | clustering benchmark |
| Snowflake | 32 | not covered |
| Spark | 31 | PySpark transforms |
| Governance / lineage | 31 | column masks, metric view, Unity Catalog lineage |
| Security / access | 30 | masks, secret scan, no secrets in the repo |
| CI/CD | 30 | tests in CI, asset bundle; deploy workflow not enabled |
| dbt | 28 | not covered (in CartToCash) |
| Agents / LLM | 27 | not covered |
| Airflow | 24 | not covered (in CartToCash) |
| Streaming | 18 | not covered (being added to CartToCash) |
| CDC / incremental | 6 | versioned claims, incremental ingest |
| Medallion | 4 | bronze, silver, gold |
