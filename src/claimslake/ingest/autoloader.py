"""Auto Loader definitions (Databricks only). Text mode keeps each record as received.

CSV mode would fill short rows with nulls and hide truncated records, so parsing and the
rescued column are done in claimslake.transforms.parse.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

PATTERNS = {
    "claims_institutional_raw": "{inpatient,outpatient}/*/*.txt",
    "pde_raw": "pde/*/*.txt",
    "beneficiary_raw": "beneficiary/*.csv",
}


def stream(spark: SparkSession, landing: str, pattern: str) -> DataFrame:
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "text")
        .option("pathGlobFilter", pattern.rsplit("/", 1)[-1])
        .load(f"{landing}/{pattern.rsplit('/', 1)[0]}")
        .select(
            F.col("value").alias("raw_line"),
            F.col("_metadata.file_path").alias("source_file"),
            F.current_timestamp().alias("load_time"),
            F.lit(spark.conf.get("pipelines.id", "manual")).alias("run_id"),
        )
    )
