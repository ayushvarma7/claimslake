"""Run the whole pipeline on local Spark + Delta. This is not Databricks.

Bronze is a Structured Streaming text ingest with checkpoints (the local stand-in for Auto
Loader). Silver and gold are recomputed from bronze. Gold is written to candidate/ and copied
to published/ only if every reconciliation check passes.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
import time
import uuid
from datetime import UTC, datetime
from pathlib import Path

from delta import configure_spark_with_delta_pip
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from claimslake import model
from claimslake.quality import reconciliation as rec
from claimslake.quality.landing import read_controls

STREAMS = {
    "claims_institutional_raw": ["inpatient/*/*.txt", "outpatient/*/*.txt"],
    "pde_raw": ["pde/*/*.txt"],
    "beneficiary_raw": ["beneficiary/*.csv"],
}
RAW = Path(__file__).resolve().parents[2] / "data" / "raw"


def session(app: str = "claimslake") -> SparkSession:
    os.environ["PYSPARK_PYTHON"] = sys.executable  # workers must match the driver
    builder = (
        SparkSession.builder.appName(app).master("local[8]")
        .config("spark.driver.memory", "7g")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.sql.shuffle.partitions", "24")
        .config("spark.sql.ansi.enabled", "true")  # as on serverless
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def ingest(spark: SparkSession, landing: Path, work: Path, run_id: str) -> None:
    for table, patterns in STREAMS.items():
        for pattern in patterns:
            if not list(landing.glob(pattern)):
                continue
            (spark.readStream.format("text").load(str(landing / pattern))
             .select(F.col("value").alias("raw_line"),
                     F.col("_metadata.file_path").alias("source_file"),
                     F.current_timestamp().alias("load_time"),
                     F.lit(run_id).alias("run_id"))
             .writeStream.format("delta")
             .option("checkpointLocation",
                     str(work / "checkpoint" / table / pattern.split("/")[0]))
             .trigger(availableNow=True)
             .start(str(work / "bronze" / table))
             .awaitTermination())


def read(spark: SparkSession, work: Path, layer: str, name: str) -> DataFrame:
    return spark.read.format("delta").load(str(work / layer / name))


def write(df: DataFrame, work: Path, layer: str, name: str) -> None:
    (df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
     .save(str(work / layer / name)))


def reference(spark: SparkSession, raw: Path) -> tuple[DataFrame, DataFrame]:
    """NDC names and ICD-10 descriptions, or empty tables if not downloaded."""
    ndc_schema = ("ndc11 string, brand_name string, generic_name string, labeler_name string, "
                  "dosage_form string")
    ndc_path = raw / "openfda" / "ndc_packages.jsonl"
    ndc = (spark.read.schema(ndc_schema).json(str(ndc_path)) if ndc_path.exists()
           else spark.createDataFrame([], ndc_schema))
    icd_path = raw / "icd10cm_codes_2023.txt"
    icd_schema = "diagnosis_code string, description string"
    if icd_path.exists():
        icd = spark.read.text(str(icd_path)).select(
            F.regexp_extract("value", r"^(\S+)\s+(.*)$", 1).alias("diagnosis_code"),
            F.regexp_extract("value", r"^(\S+)\s+(.*)$", 2).alias("description"))
    else:
        icd = spark.createDataFrame([], icd_schema)
    return ndc, icd


def build(spark: SparkSession, work: Path, landing: Path, raw: Path) -> bool:
    """Silver, candidate gold, checks. Returns True if the gate passed and gold was published."""
    write(model.beneficiary_records(read(spark, work, "bronze", "beneficiary_raw")),
          work, "silver", "beneficiary_records")
    bene_records = read(spark, work, "silver", "beneficiary_records")
    write(model.beneficiaries(bene_records), work, "silver", "beneficiary")
    bene = read(spark, work, "silver", "beneficiary")
    members = bene.select(F.col("BENE_ID").alias("member_id"))
    inst = model.institutional_records(
        read(spark, work, "bronze", "claims_institutional_raw"), members)
    pde = model.pde_records(read(spark, work, "bronze", "pde_raw"), members)
    write(inst, work, "silver", "records_institutional")
    write(pde, work, "silver", "records_pde")
    inst = read(spark, work, "silver", "records_institutional")
    pde = read(spark, work, "silver", "records_pde")

    silver = model.silver(inst, pde, bene_records)
    for name, df in silver.items():
        write(df, work, "silver", name)
    silver = {n: read(spark, work, "silver", n) for n in silver}

    ndc, icd = reference(spark, raw)
    gold = model.gold_tables(silver, bene, ndc, icd)
    for name, df in gold.items():
        write(df, work, "candidate", name)
    gold = {n: read(spark, work, "candidate", n) for n in gold}

    common = ["source", "delivery", "claim_id", "version", "paid", "disposition", "reasons",
              "rescued", "field_count_ok"]
    records = inst.select(*common).unionByName(pde.select(*common))
    control = rec.typed_control(spark.createDataFrame(
        [{k: c[k] for k in ("source", "arrival_week", "process_week", "file_name", "row_count",
                            "distinct_claims", "paid_sum", "sha256")}
         for c in read_controls(landing)], rec.CONTROL_SCHEMA))
    write(rec.file_audit(records, control), work, "ops", "file_audit")
    checks = rec.delivery_checks(read(spark, work, "ops", "file_audit")).unionByName(
        rec.gold_checks(records, gold))
    write(checks, work, "ops", "reconciliation")
    quality = records.select("source", "reasons", "disposition").unionByName(
        bene_records.select("source", "reasons", "disposition"))
    write(rec.dq_results(quality).withColumn("run_at", F.current_timestamp()), work, "ops",
          "dq_results")

    passed = read(spark, work, "ops", "reconciliation").filter("NOT passed").count() == 0
    if passed:
        for name, df in gold.items():
            write(df, work, "published", name)
    return passed


def run(spark: SparkSession, landing: Path, work: Path, raw: Path = RAW) -> dict[str, object]:
    run_id, start = uuid.uuid4().hex[:8], time.time()
    ingest(spark, landing, work, run_id)
    ingested = time.time()
    passed = build(spark, work, landing, raw)
    failed = read(spark, work, "ops", "reconciliation").filter("NOT passed").count()
    finished = datetime.now(UTC)
    info = {"run_id": run_id, "finished_at": finished, "gate_passed": passed,
            "failed_checks": failed, "ingest_seconds": round(ingested - start, 1),
            "total_seconds": round(time.time() - start, 1)}
    (spark.createDataFrame([info]).write.format("delta").mode("append")
     .option("mergeSchema", "true").save(str(work / "ops" / "pipeline_runs")))
    return {**info, "finished_at": finished.isoformat(timespec="seconds")}


def gold_hash(spark: SparkSession, work: Path, exclude: tuple[str, ...] = ()) -> str:
    """Order-independent hash of every published gold table."""
    digest = hashlib.sha256()
    for path in sorted((work / "published").iterdir()):
        df = spark.read.format("delta").load(str(path))
        cols = sorted(c for c in df.columns if c not in exclude)
        row = (df.select(F.xxhash64(*cols).cast("decimal(38,0)").alias("h"))
               .agg(F.count("*"), F.sum("h")).first())
        assert row is not None
        digest.update(f"{path.name}:{row[0]}:{row[1]}".encode())
    return digest.hexdigest()


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("command", choices=["run", "hash"])
    ap.add_argument("--landing", type=Path, default=Path("data/drops/landing"))
    ap.add_argument("--work", type=Path, default=Path("data/warehouse"))
    args = ap.parse_args()
    spark = session()
    if args.command == "run":
        print(json.dumps(run(spark, args.landing.resolve(), args.work.resolve())))
    else:
        print(gold_hash(spark, args.work.resolve()))


if __name__ == "__main__":
    main()
