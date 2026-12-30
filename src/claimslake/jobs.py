"""Job tasks around the pipeline: check_landing, reconcile, publish_gate (Databricks).

reconcile writes ops tables; publish_gate fails the job, and so alerts, if any check failed.
The previously published gold stays in place when it fails.
"""
from __future__ import annotations

import argparse
import uuid
from datetime import UTC, date, datetime
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from claimslake.quality import reconciliation as rec
from claimslake.quality.landing import check_landing, read_controls

GOLD = ["dim_member", "dim_date", "dim_diagnosis", "dim_drug", "dim_provider", "fct_claim",
        "fct_claim_line", "fct_drug_event", "fct_member_month", "fct_claim_change"]
CONTROL_KEYS = ("source", "arrival_week", "process_week", "file_name", "row_count",
                "distinct_claims", "paid_sum", "sha256")


def reconcile(spark: SparkSession, args: argparse.Namespace) -> None:
    columns = ["source", "delivery", "claim_id", "version", "paid", "disposition", "reasons",
               "rescued", "field_count_ok"]
    records = spark.table(f"{args.silver}.records_institutional").select(*columns).unionByName(
        spark.table(f"{args.silver}.records_pde").select(*columns))
    bene = spark.table(f"{args.silver}.beneficiary_records").select("source", "reasons",
                                                                   "disposition")
    control = rec.typed_control(spark.createDataFrame(
        [{k: c[k] for k in CONTROL_KEYS} for c in read_controls(Path(args.landing))],
        rec.CONTROL_SCHEMA))
    (rec.file_audit(records, control).write.mode("overwrite").option("overwriteSchema", "true")
     .saveAsTable(f"{args.ops}.file_audit"))
    gold = {n: spark.table(f"{args.candidate}.{n}") for n in GOLD}
    checks = rec.delivery_checks(spark.table(f"{args.ops}.file_audit")).unionByName(
        rec.gold_checks(records, gold))
    (checks.write.mode("overwrite").option("overwriteSchema", "true")
     .saveAsTable(f"{args.ops}.reconciliation"))
    rec.dq_results(records.select("source", "reasons", "disposition")
                   .unionByName(bene)).withColumn("run_at", F.current_timestamp()).write.mode(
        "append").saveAsTable(f"{args.ops}.dq_results")


def publish_gate(spark: SparkSession, args: argparse.Namespace) -> None:
    failed = spark.table(f"{args.ops}.reconciliation").filter("NOT passed")
    n = failed.count()

    def log_run() -> None:
        spark.createDataFrame(
            [(uuid.uuid4().hex[:8], datetime.now(UTC), n == 0, n)],
            "run_id string, finished_at timestamp, gate_passed boolean, failed_checks long",
        ).write.mode("append").saveAsTable(f"{args.ops}.pipeline_runs")

    if n:
        log_run()
        failed.show(20, truncate=False)
        raise SystemExit(f"publish gate failed: {n} checks. Published gold was not changed.")
    for name in GOLD:  # one table at a time; not atomic across tables
        spark.sql(f"CREATE OR REPLACE TABLE {args.published}.{name} AS "
                  f"SELECT * FROM {args.candidate}.{name}")
    log_run()  # only after every table is copied, so a half publish never reads as success


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("task", choices=["check_landing", "reconcile", "publish_gate"])
    for name in ("landing", "silver", "candidate", "published", "ops"):
        ap.add_argument(f"--{name}", default="")
    ap.add_argument("--as-of", type=date.fromisoformat, help="freshness date, default today")
    args = ap.parse_args()
    if args.task == "check_landing":
        problems = check_landing(Path(args.landing), as_of=args.as_of)
        print(problems)
        if any(problems.values()):
            raise SystemExit(f"landing check failed: {problems}")
        return
    spark = SparkSession.builder.getOrCreate()
    {"reconcile": reconcile, "publish_gate": publish_gate}[args.task](spark, args)


if __name__ == "__main__":
    main()
