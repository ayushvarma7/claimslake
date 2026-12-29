"""Run analysis/*.sql on the local warehouse and save each result to results/.

The same files run on Databricks after replacing ${gold}, ${silver} and ${ops}.
"""
from __future__ import annotations

import argparse
import csv
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from claimslake import local

ROOT = Path(__file__).resolve().parents[1]


def statements(path: Path, **names: str) -> list[str]:
    text = path.read_text()
    for key, value in names.items():
        text = text.replace("${" + key + "}", value)
    body = "\n".join(x for x in text.splitlines() if not x.strip().startswith("--"))
    return [s for s in body.split(";") if s.strip()]


def save(df: DataFrame, path: Path) -> None:
    with path.open("w", newline="") as fh:
        w = csv.writer(fh, lineterminator="\n")
        w.writerow(df.columns)
        w.writerows([["" if v is None else v for v in row] for row in df.collect()])


def register(spark: SparkSession, work: Path) -> None:
    for schema, layer in (("gold", "published"), ("silver", "silver"), ("ops", "ops")):
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {schema}")
        for path in sorted((work / layer).iterdir()):
            spark.sql(f"CREATE TABLE IF NOT EXISTS {schema}.{path.name} "
                      f"USING delta LOCATION '{path}'")
    for stmt in statements(ROOT / "governance" / "claims_metrics_view.sql", schema="gold"):
        spark.sql(stmt)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--work", type=Path, default=Path("data/warehouse"))
    ap.add_argument("--out", type=Path, default=Path("results/analysis"))
    args = ap.parse_args()
    spark = local.session("analysis")
    register(spark, args.work.resolve())
    args.out.mkdir(parents=True, exist_ok=True)
    for path in sorted((ROOT / "analysis").glob("q*.sql")):
        for stmt in statements(path, gold="gold", silver="silver", ops="ops"):
            save(spark.sql(stmt), args.out / f"{path.stem}.csv")
        print(path.stem)
    for name, df in {
        "claims_metrics_by_month": spark.table("gold.claims_metrics").orderBy("month"),
        "reconciliation_summary": spark.table("ops.reconciliation")
        .groupBy("layer", "check_name", "passed").count().orderBy("layer", "check_name"),
        "rejects_by_rule": spark.table("ops.dq_results").orderBy("source", "rule"),
    }.items():
        save(df, args.out / f"{name}.csv")


if __name__ == "__main__":
    main()
