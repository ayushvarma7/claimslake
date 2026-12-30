"""File audit, reconciliation checks and rule results. The answer key is never read here."""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

CONTROL_SCHEMA = ("source string, arrival_week string, process_week string, file_name string, "
                  "row_count long, distinct_claims long, paid_sum string, sha256 string")
MONEY = "decimal(18,2)"


def typed_control(control: DataFrame) -> DataFrame:
    return control.withColumn(
        "delivery", F.concat_ws("/", "source", "arrival_week", "file_name")
    ).select(
        "delivery", "source", F.to_date("arrival_week").alias("arrival_week"),
        F.to_date("process_week").alias("process_week"), "file_name", "row_count",
        "distinct_claims", F.col("paid_sum").cast(MONEY).alias("paid_sum"), "sha256")


def file_audit(records: DataFrame, control: DataFrame) -> DataFrame:
    """One row per delivery: what the sender said against what arrived and where it went."""
    per_claim = (records.filter("field_count_ok")
                 .groupBy("delivery", "claim_id", "version")
                 .agg(F.max("paid").alias("paid"))
                 .groupBy("delivery")
                 .agg(F.countDistinct("claim_id").alias("actual_claims"),
                      F.sum(F.coalesce("paid", F.lit(0))).cast(MONEY).alias("actual_paid")))

    def count(disposition: str) -> F.Column:
        return F.sum(F.when(F.col("disposition") == disposition, 1).otherwise(0))

    counts = records.groupBy("delivery").agg(
        F.count("*").alias("received"), count("ACCEPTED").alias("accepted"),
        count("QUARANTINED").alias("quarantined"), count("DUPLICATE").alias("duplicates"),
        count("SUPERSEDED").alias("superseded"),
        F.sum(F.when(F.col("rescued").isNotNull(), 1).otherwise(0)).alias("rescued_rows"))
    same_file = Window.partitionBy("source", "sha256").orderBy("arrival_week")
    return (
        control.join(counts, "delivery", "left").join(per_claim, "delivery", "left")
        .fillna(0, ["received", "accepted", "quarantined", "duplicates", "superseded",
                    "rescued_rows", "actual_claims", "actual_paid"])
        .withColumn("is_redelivery", F.row_number().over(same_file) > 1)
        .withColumn("is_current", F.row_number().over(
            Window.partitionBy("source", "file_name").orderBy(F.col("arrival_week").desc())) == 1)
    )


def _check(df: DataFrame, layer: str, name: str, expected: str, actual: str) -> DataFrame:
    return df.select(
        "arrival_week", "source", "delivery", F.lit(layer).alias("layer"),
        F.lit(name).alias("check_name"),
        F.col(expected).cast("string").alias("expected"),
        F.col(actual).cast("string").alias("actual"),
        F.coalesce(F.col(expected) == F.col(actual), F.lit(False)).alias("passed"))


def delivery_checks(audit: DataFrame) -> DataFrame:
    """What the sender declared against what arrived, for the latest delivery of each file.

    Catches truncated or altered files and wrong control totals. A corrected resend under a
    later arrival week replaces the failing delivery, so the gate can pass again.
    """
    a = audit.filter("is_current")
    return (_check(a, "bronze", "row_count", "row_count", "received")
            .unionByName(_check(a, "bronze", "distinct_claims", "distinct_claims",
                                "actual_claims"))
            .unionByName(_check(a, "bronze", "paid_sum", "paid_sum", "actual_paid")))


def gold_checks(records: DataFrame, gold: dict[str, DataFrame]) -> DataFrame:
    """Gold against the accepted records, computed here again rather than read from silver.

    Catches a wrong current version, a lost or repeated claim, and a fact that found no
    member version on its service date.
    """
    spark = gold["fct_claim"].sparkSession

    def total(df: DataFrame) -> tuple[int, object]:
        r = df.agg(F.count("*"), F.sum("paid").cast(MONEY)).first()
        assert r is not None
        return r[0], r[1]

    latest = (records.filter("disposition = 'ACCEPTED'")
              .groupBy("source", "claim_id", "version").agg(F.max("paid").alias("paid"))
              .groupBy("source", "claim_id").agg(F.max_by("paid", "version").alias("paid")))
    in_gold = gold["fct_claim"].select(F.col("claim_type").alias("source"), "claim_id").unionByName(
        gold["fct_drug_event"].select(F.lit("pde").alias("source"),
                                      F.col("pde_id").alias("claim_id")))
    rejected = records.filter("disposition = 'QUARANTINED'").select("source", "claim_id")
    lost = (records.filter("field_count_ok").select("source", "claim_id").distinct()
            .join(in_gold, ["source", "claim_id"], "left_anti")
            .join(rejected, ["source", "claim_id"], "left_anti").count())

    out = []
    pairs = [("fct_claim", total(latest.filter("source != 'pde'")), total(gold["fct_claim"])),
             ("fct_drug_event", total(latest.filter("source = 'pde'")),
              total(gold["fct_drug_event"]))]
    for name, (n_exp, paid_exp), (n_got, paid_got) in pairs:
        out.append((name, "row_count", str(n_exp), str(n_got), n_exp == n_got))
        out.append((name, "paid_total", str(paid_exp), str(paid_got), paid_exp == paid_got))
        unknown = gold[name].filter("member_key = -1").count()
        out.append((name, "member_version_found", "0", str(unknown), unknown == 0))
    out.append(("all", "no_claim_lost", "0", str(lost), lost == 0))
    keys = {"fct_claim": ["claim_type", "claim_id"],
            "fct_claim_line": ["claim_type", "claim_id", "line_num"],
            "fct_drug_event": ["pde_id"], "fct_member_month": ["member_id", "month"],
            "dim_member": ["member_key"], "dim_drug": ["drug_key"],
            "dim_diagnosis": ["diagnosis_code"], "dim_provider": ["provider_number"]}
    for name, cols in keys.items():
        dupes = gold[name].groupBy(*cols).count().filter("count > 1").count()
        out.append((name, "unique_key", "0", str(dupes), dupes == 0))
    rows = [(None, src, None, "gold", check, exp, act, ok) for src, check, exp, act, ok in out]
    schema = ("arrival_week date, source string, delivery string, layer string, "
              "check_name string, expected string, actual string, passed boolean")
    return spark.createDataFrame(rows, schema)


def dq_results(records: DataFrame) -> DataFrame:
    """Rows failing each rule, per source."""
    rejected = records.filter("disposition = 'QUARANTINED'").select(
        "source", F.explode("reasons").alias("rule"))
    dupes = records.filter("disposition = 'DUPLICATE'").select(
        "source", F.lit("DUPLICATE_RECORD").alias("rule"))
    return rejected.unionByName(dupes).groupBy("source", "rule").agg(
        F.count("*").alias("rows_failed"))
