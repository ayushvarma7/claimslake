"""Typing and record-level rules. try_* functions keep this valid under ANSI mode."""
from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

SPARK_DATE = "dd-MMM-yyyy"
MONEY = "decimal(12,2)"


def to_date(name: str) -> Column:
    return F.try_to_timestamp(F.col(name), F.lit(SPARK_DATE)).cast("date")


def to_money(name: str) -> Column:
    return F.expr(f"try_cast(`{name}` as {MONEY})")


def blank(name: str) -> Column:
    return F.col(name).isNull() | (F.col(name) == "")


def bad_date(*names: str) -> Column:
    cond = F.lit(False)
    for n in names:
        cond = cond | (~blank(n) & to_date(n).isNull())
    return cond


def type_institutional(df: DataFrame) -> DataFrame:
    return df.select(
        "*",
        F.col("CLM_ID").alias("claim_id"),
        F.expr("try_cast(CLM_VERSION as int)").alias("version"),
        F.expr("try_cast(CLM_LINE_NUM as int)").alias("line_num"),
        F.col("BENE_ID").alias("member_id"),
        to_date("CLM_FROM_DT").alias("service_date"),
        to_date("CLM_THRU_DT").alias("thru_date"),
        to_date("CLM_ADMSN_DT").alias("admit_date"),
        to_date("NCH_BENE_DSCHRG_DT").alias("discharge_date"),
        to_date("NCH_WKLY_PROC_DT").alias("process_date"),
        to_money("CLM_PMT_AMT").alias("paid"),
        to_money("CLM_TOT_CHRG_AMT").alias("charged"),
        to_money("REV_CNTR_TOT_CHRG_AMT").alias("line_charge"),
    )


def type_pde(df: DataFrame) -> DataFrame:
    return df.select(
        "*",
        F.col("PDE_ID").alias("claim_id"),
        F.lit(1).alias("version"),
        F.lit(1).alias("line_num"),
        F.col("BENE_ID").alias("member_id"),
        to_date("SRVC_DT").alias("service_date"),
        F.coalesce(to_date("PD_DT"), to_date("SRVC_DT")).alias("process_date"),
        (to_money("CVRD_D_PLAN_PD_AMT") + to_money("NCVRD_PLAN_PD_AMT")).cast(MONEY)
        .alias("paid"),
        to_money("TOT_RX_CST_AMT").alias("charged"),
    )


def institutional_rules() -> dict[str, Column]:
    return {
        "MALFORMED_DATE": bad_date("CLM_FROM_DT", "CLM_THRU_DT", "CLM_ADMSN_DT",
                                   "NCH_BENE_DSCHRG_DT", "NCH_WKLY_PROC_DT")
        | F.col("service_date").isNull() | F.col("process_date").isNull(),
        "MALFORMED_AMOUNT": F.col("paid").isNull() | F.col("charged").isNull(),
        "DISCHARGE_BEFORE_ADMISSION": F.coalesce(
            F.col("thru_date") < F.col("service_date"), F.lit(False))
        | F.coalesce(F.col("discharge_date") < F.col("admit_date"), F.lit(False)),
        "NEGATIVE_CHARGE": F.coalesce(F.col("charged") < 0, F.lit(False))
        | F.coalesce(F.col("line_charge") < 0, F.lit(False)),
    }


def pde_rules() -> dict[str, Column]:
    return {
        "MALFORMED_DATE": bad_date("SRVC_DT", "PD_DT") | F.col("service_date").isNull(),
        "MALFORMED_AMOUNT": F.col("paid").isNull() | F.col("charged").isNull(),
        "NEGATIVE_CHARGE": F.coalesce(F.col("charged") < 0, F.lit(False)),
    }
