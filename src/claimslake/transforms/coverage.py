"""Monthly enrolment from the yearly beneficiary files, and its history (SCD2)."""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from claimslake.quality.rules import to_date
from claimslake.schema import MONTHS

MEMBER_ATTRS = ["birth_date", "death_date", "sex_code", "race_code", "state_code",
                "county_code", "zip_code"]


def member_month(bene: DataFrame) -> DataFrame:
    """One row per member per covered month (Part A/B buy-in not '0', or a Part D plan)."""
    months = F.array(*[
        F.struct(
            F.lit(int(m)).alias("month_no"),
            F.col(f"MDCR_ENTLMT_BUYIN_IND_{m}").alias("buyin"),
            F.col(f"PTD_CNTRCT_ID_{m}").alias("contract"),
            F.col(f"PTD_PBP_ID_{m}").alias("pbp"),
        ) for m in MONTHS
    ])
    long = bene.select(
        F.col("BENE_ID").alias("member_id"),
        F.expr("try_cast(BENE_ENROLLMT_REF_YR as int)").alias("year"),
        F.explode(months).alias("m"),
    )
    has_contract = F.col("m.contract").isNotNull() & ~F.col("m.contract").isin("", "0", "N")
    plan = F.when(has_contract, F.concat_ws("-", "m.contract",
                                            F.when(F.col("m.pbp") != "", F.col("m.pbp"))))
    has_buyin = F.col("m.buyin").isNotNull() & ~F.col("m.buyin").isin("", "0")
    return (
        long.withColumn("plan_id", plan)
        .filter(has_buyin | F.col("plan_id").isNotNull())
        .select("member_id", F.make_date("year", "m.month_no", F.lit(1)).alias("month"),
                "plan_id")
        .dropDuplicates(["member_id", "month"])
    )


def member_coverage(months: DataFrame) -> DataFrame:
    """Gaps and islands: one row per unbroken run of months on one plan."""
    idx = F.year("month") * 12 + F.month("month")
    order = Window.partitionBy("member_id", "plan_id").orderBy("month")
    return (
        months.filter(F.col("plan_id").isNotNull())
        .withColumn("island", idx - F.row_number().over(order))
        .groupBy("member_id", "plan_id", "island")
        .agg(F.min("month").alias("valid_from"), F.last_day(F.max("month")).alias("valid_to"))
        .drop("island")
    )


def dim_member(bene: DataFrame) -> DataFrame:
    """Member versions: a new one starts when an attribute changes or a year is missing."""
    yearly = bene.select(
        F.col("BENE_ID").alias("member_id"),
        F.expr("try_cast(BENE_ENROLLMT_REF_YR as int)").alias("year"),
        to_date("BENE_BIRTH_DT").alias("birth_date"),
        to_date("BENE_DEATH_DT").alias("death_date"),
        F.col("SEX_IDENT_CD").alias("sex_code"),
        F.col("BENE_RACE_CD").alias("race_code"),
        F.col("STATE_CODE").alias("state_code"),
        F.col("COUNTY_CD").alias("county_code"),
        F.col("ZIP_CD").alias("zip_code"),
    ).dropDuplicates(["member_id", "year"])
    order = Window.partitionBy("member_id").orderBy("year")
    signature = F.sha2(F.concat_ws("|", *[F.coalesce(F.col(c).cast("string"), F.lit(""))
                                          for c in MEMBER_ATTRS]), 256)
    df = yearly.withColumn("sig", signature)
    changed = (F.lag("sig").over(order) != F.col("sig")) | (
        F.lag("year").over(order) != F.col("year") - 1)
    df = df.withColumn("starts", F.coalesce(changed, F.lit(True)).cast("int"))
    df = df.withColumn("version_no", F.sum("starts").over(order))
    versions = df.groupBy("member_id", "version_no").agg(
        F.make_date(F.min("year"), F.lit(1), F.lit(1)).alias("valid_from"),
        F.make_date(F.max("year"), F.lit(12), F.lit(31)).alias("valid_to"),
        *[F.max(c).alias(c) for c in MEMBER_ATTRS],
    )
    newest = Window.partitionBy("member_id")
    return versions.select(
        F.xxhash64("member_id", "valid_from").alias("member_key"),
        "member_id", "valid_from", "valid_to",
        (F.col("version_no") == F.max("version_no").over(newest)).alias("is_current"),
        *MEMBER_ATTRS,
    )
