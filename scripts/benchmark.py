"""Layout benchmark on a scaled copy of fct_claim: unclustered against liquid clustering.

Local Spark and open-source Delta, not Databricks. Members are replicated with new keys.
Writes one row per run to results/benchmark.csv and medians to results/benchmark_summary.csv.
"""
from __future__ import annotations

import argparse
import csv
import shutil
import statistics
import time
from collections import defaultdict
from datetime import date
from pathlib import Path
from typing import Any

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from claimslake import local

FILE_BYTES = 8 * 1024 * 1024


def queries(table: str, member: str) -> dict[str, str]:
    return {
        "one_member_history": f"SELECT * FROM delta.`{table}` WHERE member_id = '{member}'",
        "one_month_by_type": (
            f"SELECT claim_type, sum(paid) FROM delta.`{table}` WHERE service_date BETWEEN "
            "DATE'2022-03-01' AND DATE'2022-03-31' GROUP BY claim_type"),
        "quarter_top_providers": (
            f"SELECT provider_number, sum(paid) AS p FROM delta.`{table}` WHERE service_date "
            "BETWEEN DATE'2021-01-01' AND DATE'2021-03-31' GROUP BY provider_number "
            "ORDER BY p DESC LIMIT 10"),
    }


def scan_metrics(node: Any, out: dict[str, int]) -> None:
    """Files and bytes actually read, from the executed plan's scan operators."""
    metrics = node.metrics()
    for key, name in (("numFiles", "files_read"), ("filesSize", "bytes_read")):
        if metrics.contains(key):
            out[name] += metrics.apply(key).value()
    children = node.children()
    for i in range(children.size()):
        scan_metrics(children.apply(i), out)


def run(spark: SparkSession, sql: str) -> tuple[float, dict[str, int]]:
    df = spark.sql(sql)
    start = time.perf_counter()
    df.collect()
    seconds = time.perf_counter() - start
    seen: dict[str, int] = defaultdict(int)
    scan_metrics(df._jdf.queryExecution().executedPlan(), seen)
    return seconds, seen


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--work", type=Path, default=Path("data/warehouse"))
    ap.add_argument("--scale", type=int, default=10)
    ap.add_argument("--runs", type=int, default=5)
    args = ap.parse_args()
    spark = local.session("benchmark")
    spark.conf.set("spark.sql.adaptive.enabled", "false")
    spark.conf.set("spark.databricks.delta.optimize.maxFileSize", str(FILE_BYTES))
    spark.conf.set("spark.databricks.delta.optimize.minFileSize", str(FILE_BYTES))
    base = local.read(spark, args.work.resolve(), "published", "fct_claim")
    copies = spark.range(args.scale).withColumnRenamed("id", "copy")
    scaled = base.crossJoin(F.broadcast(copies)).withColumn(
        "member_id", F.concat_ws("_", "member_id", "copy")).withColumn(
        "claim_id", F.concat_ws("_", "claim_id", "copy")).drop("copy")
    root = Path("data/bench").resolve()
    shutil.rmtree(root, ignore_errors=True)
    plain, clustered = str(root / "plain"), str(root / "clustered")
    scaled.repartition(48).write.format("delta").save(plain)
    spark.sql(f"CREATE TABLE delta.`{clustered}` USING delta CLUSTER BY "
              f"(service_date, member_id) AS SELECT * FROM delta.`{plain}`")
    spark.sql(f"OPTIMIZE delta.`{clustered}`").collect()
    # Same file count in both layouts, so only the arrangement of rows differs.
    files = spark.sql(f"DESCRIBE DETAIL delta.`{clustered}`").first()["numFiles"]
    spark.read.format("delta").load(plain).repartition(files).write.format("delta") \
        .mode("overwrite").save(plain)
    rows = spark.read.format("delta").load(plain).count()
    member = base.filter("member_id <> 'UNKNOWN'").agg(F.min("member_id")).first()[0] + "_0"

    raw: list[dict[str, Any]] = []
    for layout, table in (("unclustered", plain), ("liquid_clustered", clustered)):
        detail = spark.sql(f"DESCRIBE DETAIL delta.`{table}`").first()
        assert detail is not None
        for name, sql in queries(table, member).items():
            run(spark, sql)  # warm up, not recorded
            for n in range(args.runs):
                spark.catalog.clearCache()
                seconds, seen = run(spark, sql)
                raw.append({"date": date.today().isoformat(), "engine": "local Spark",
                            "rows": rows, "scale": args.scale, "layout": layout,
                            "table_files": detail.numFiles, "table_bytes": detail.sizeInBytes,
                            "query": name, "run": n + 1, "seconds": round(seconds, 4),
                            **seen})
    summary = []
    for layout in ("unclustered", "liquid_clustered"):
        for name in queries("x", "y"):
            group = [r for r in raw if r["layout"] == layout and r["query"] == name]
            summary.append({
                "query": name, "layout": layout, "rows": rows,
                "files_read": group[-1]["files_read"], "table_files": group[-1]["table_files"],
                "size_of_files_read": group[-1]["bytes_read"],
                "median_seconds": round(statistics.median(r["seconds"] for r in group), 4)})
    for path, data in (("results/benchmark.csv", raw),
                       ("results/benchmark_summary.csv", summary)):
        with open(path, "w", newline="") as fh:
            w = csv.DictWriter(fh, fieldnames=list(data[0]), lineterminator="\n")
            w.writeheader()
            w.writerows(data)
    for r in summary:
        print(r)
    shutil.rmtree(root)


if __name__ == "__main__":
    main()
