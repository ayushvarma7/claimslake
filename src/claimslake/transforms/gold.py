"""Star schema. Facts join the member version valid on the service date."""
from __future__ import annotations

from typing import Any

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from claimslake.schema import HISTORY_WEEK

UNKNOWN = "UNKNOWN"
UNKNOWN_KEY = -1


def or_unknown(name: str) -> Column:
    return F.when(F.col(name).isNull() | (F.col(name) == ""), UNKNOWN).otherwise(F.col(name))


def with_member_key(fact: DataFrame, members: DataFrame, date_col: str) -> DataFrame:
    m = members.select(F.col("member_id").alias("m_id"), "member_key", "valid_from", "valid_to")
    cond = (fact["member_id"] == m["m_id"]) & fact[date_col].between(m["valid_from"],
                                                                     m["valid_to"])
    return (
        fact.join(m, cond, "left")
        .withColumn("member_key", F.coalesce("member_key", F.lit(UNKNOWN_KEY)))
        .drop("m_id", "valid_from", "valid_to")
    )


def days_late() -> Column:
    """Days between the week a record was processed and the week its file arrived."""
    late = F.datediff("arrival_week", F.date_trunc("week", "process_date").cast("date"))
    return F.when(F.col("arrival_week") == F.lit(HISTORY_WEEK).cast("date"), 0).otherwise(
        F.greatest(late, F.lit(0)))


def fct_claim(header: DataFrame, members: DataFrame) -> DataFrame:
    return with_member_key(header, members, "service_date").select(
        F.col("source").alias("claim_type"), "claim_id", "member_id", "member_key",
        "service_date", "thru_date", "admit_date", "discharge_date", "process_date",
        "arrival_week",
        or_unknown("provider_number").alias("provider_number"),
        or_unknown("diagnosis_code").alias("diagnosis_code"),
        "claim_status", "version", "line_count", "paid", "charged",
        days_late().alias("days_late"),
    )


def fct_claim_line(lines: DataFrame, claims: DataFrame) -> DataFrame:
    """Line grain holds line measures only. Header amounts stay on fct_claim."""
    keys = claims.select(F.col("claim_type").alias("source"), "claim_id", "member_key",
                         "service_date")
    return lines.join(keys, ["source", "claim_id"]).select(
        F.col("source").alias("claim_type"), "claim_id", "line_num", "member_key",
        "service_date", "revenue_center", "hcpcs_code", "line_charge")


def dim_drug(events: DataFrame, ndc: DataFrame) -> DataFrame:
    used = events.select(F.col("ndc_code").alias("ndc11")).distinct()
    matched = used.join(ndc, "ndc11").select(
        F.col("ndc11").alias("drug_key"), "brand_name", "generic_name", "labeler_name",
        "dosage_form")
    unknown = matched.sparkSession.createDataFrame(
        [(UNKNOWN, "Unknown drug", "Unknown drug", None, None)], matched.schema)
    return matched.unionByName(unknown)


def fct_drug_event(events: DataFrame, members: DataFrame, drugs: DataFrame) -> DataFrame:
    known = drugs.select(F.col("drug_key").alias("ndc_code")).filter(
        F.col("ndc_code") != UNKNOWN).withColumn("drug_key", F.col("ndc_code"))
    df = events.join(F.broadcast(known), "ndc_code", "left")
    df = df.withColumn("drug_key", F.coalesce("drug_key", F.lit(UNKNOWN)))
    return with_member_key(df, members, "service_date").select(
        "pde_id", "member_id", "member_key", "service_date", "process_date", "arrival_week",
        "drug_key", "ndc_code", "quantity", "days_supply", "paid", "total_cost", "patient_paid")


def fct_member_month(months: DataFrame, members: DataFrame) -> DataFrame:
    return with_member_key(months, members, "month").select(
        "member_id", "member_key", "month",
        F.coalesce("plan_id", F.lit("NONE")).alias("plan_id"))


def dim_date(spark: SparkSession) -> DataFrame:
    days = spark.sql(
        "SELECT explode(sequence(DATE'2015-01-01', DATE'2025-12-31', INTERVAL 1 DAY)) AS date")
    return days.select(
        "date", F.year("date").alias("year"), F.month("date").alias("month_no"),
        F.trunc("date", "month").alias("month"),
        F.date_trunc("week", "date").cast("date").alias("week"))


def dim_diagnosis(claims: DataFrame, icd: DataFrame) -> DataFrame:
    used = claims.select("diagnosis_code").distinct().filter(
        F.col("diagnosis_code") != UNKNOWN)
    matched = used.join(icd, "diagnosis_code", "left").select(
        "diagnosis_code", "description",
        F.col("description").isNotNull().alias("in_icd10_2023"),
        F.substring("diagnosis_code", 1, 3).alias("diagnosis_group"))
    unknown = matched.sparkSession.createDataFrame(
        [(UNKNOWN, "Unknown diagnosis", False, UNKNOWN)], matched.schema)
    return matched.unionByName(unknown)


def dim_provider(claims: DataFrame) -> DataFrame:
    used = claims.select("provider_number").distinct().filter(
        F.col("provider_number") != UNKNOWN)
    unknown = used.sparkSession.createDataFrame([(UNKNOWN,)], used.schema)
    return used.unionByName(unknown)


def with_unknown_member(members: DataFrame) -> DataFrame:
    row: dict[str, Any] = {f.name: None for f in members.schema.fields}
    row.update(member_key=UNKNOWN_KEY, member_id=UNKNOWN, is_current=True)
    values = [tuple(row[f.name] for f in members.schema.fields)]
    return members.unionByName(members.sparkSession.createDataFrame(values, members.schema))
