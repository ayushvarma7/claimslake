"""Claim versions and the current version of each claim.

The current version is the highest version number received, whatever order it arrived in.
"""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

HEADER_FIELDS = [
    "member_id", "service_date", "thru_date", "admit_date", "discharge_date", "process_date",
    "paid", "charged",
]


def claim_version(records: DataFrame) -> DataFrame:
    accepted = records.filter(F.col("disposition") == "ACCEPTED")
    return accepted.groupBy("source", "claim_id", "version").agg(
        *[F.max(c).alias(c) for c in HEADER_FIELDS],
        F.max("PRVDR_NUM").alias("provider_number"),
        F.max("PRNCPAL_DGNS_CD").alias("diagnosis_code"),
        F.max("CLM_FREQ_CD").alias("frequency_code"),
        F.max("CLM_STATUS").alias("status_flag"),
        F.min("arrival_week").alias("arrival_week"),
        F.count("*").alias("line_count"),
    ).withColumn(
        "claim_status",
        F.when(F.col("frequency_code") == "8", "VOIDED")
        .when(F.col("status_flag") == "D", "DENIED")
        .otherwise("PAID"),
    )


def claim_header(versions: DataFrame) -> DataFrame:
    latest = Window.partitionBy("source", "claim_id").orderBy(F.col("version").desc())
    return (versions.withColumn("rn", F.row_number().over(latest))
            .filter("rn = 1").drop("rn", "status_flag"))


def claim_line(records: DataFrame, header: DataFrame) -> DataFrame:
    accepted = records.filter(F.col("disposition") == "ACCEPTED")
    current = header.select("source", "claim_id", "version")
    return accepted.join(current, ["source", "claim_id", "version"]).select(
        "source", "claim_id", "version", "line_num",
        F.col("REV_CNTR").alias("revenue_center"),
        F.col("HCPCS_CD").alias("hcpcs_code"),
        "line_charge",
    )


def claim_change(versions: DataFrame) -> DataFrame:
    """How each arrival changed the paid amount, as seen at the time it arrived.

    A version that arrives after a higher one changes nothing.
    """
    order = Window.partitionBy("source", "claim_id").orderBy("arrival_week", "version")
    seen = order.rowsBetween(Window.unboundedPreceding, 0)
    best = F.max(F.struct("version", "paid")).over(seen)
    df = versions.withColumn("effective_paid", best["paid"])
    previous = F.coalesce(F.lag("effective_paid").over(order), F.lit(0))
    return df.select(
        "source", "claim_id", "version", "arrival_week", "service_date", "claim_status",
        "effective_paid", (F.col("effective_paid") - previous).cast("decimal(14,2)")
        .alias("paid_change"),
        (F.row_number().over(order) == 1).alias("is_first_arrival"),
    )


def drug_event(records: DataFrame) -> DataFrame:
    return records.filter(F.col("disposition") == "ACCEPTED").select(
        F.col("claim_id").alias("pde_id"), "member_id", "service_date", "process_date",
        "arrival_week", "paid", F.col("charged").alias("total_cost"),
        F.expr("try_cast(PTNT_PAY_AMT as decimal(12,2))").alias("patient_paid"),
        F.col("PROD_SRVC_ID").alias("ndc_code"),
        F.col("PRSCRBR_ID").alias("prescriber_id"),
        F.expr("try_cast(QTY_DSPNSD_NUM as decimal(12,3))").alias("quantity"),
        F.expr("try_cast(DAYS_SUPLY_NUM as int)").alias("days_supply"),
    )
