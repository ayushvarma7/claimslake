"""Give every received record exactly one disposition: ACCEPTED, QUARANTINED or DUPLICATE."""
from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

CLAIM_KEY = ["source", "claim_id", "version"]


def classify(typed: DataFrame, known_members: DataFrame, rules: dict[str, Column]) -> DataFrame:
    # An identical record seen before (same file twice, or a repeated line) is a duplicate.
    first = Window.partitionBy("source", "record_hash").orderBy("arrival_week", "file_name")
    df = typed.withColumn("copy_no", F.row_number().over(first))
    members = known_members.select("member_id").distinct().withColumn("known", F.lit(True))
    df = df.join(F.broadcast(members), "member_id", "left")

    rules = {**rules, "UNKNOWN_BENEFICIARY": F.col("known").isNull()}
    ok = F.col("field_count_ok")
    reasons = F.array_compact(F.array(
        F.when(~ok, F.lit("MALFORMED_FIELD_COUNT")),
        *[F.when(ok & cond, F.lit(code)) for code, cond in rules.items()],
    ))
    df = df.withColumn("reasons", reasons)

    # Two different records for one line of one claim version: neither can be trusted.
    line = Window.partitionBy(*CLAIM_KEY, "line_num")
    usable = F.when((F.col("copy_no") == 1) & ok, F.col("record_hash"))
    df = df.withColumn("variants", F.size(F.collect_set(usable).over(line)))
    df = df.withColumn(
        "reasons",
        F.when((F.col("variants") > 1) & ok,
               F.concat("reasons", F.array(F.lit("CONFLICTING_KEY")))).otherwise(F.col("reasons")),
    )

    # A claim is adjudicated whole: one bad record holds the rest of that version.
    claim = Window.partitionBy(*CLAIM_KEY)
    dirty = F.max(F.when((F.col("copy_no") == 1) & (F.size("reasons") > 0), 1)
                  .otherwise(0)).over(claim)
    df = df.withColumn(
        "reasons",
        F.when((F.size("reasons") == 0) & (dirty == 1), F.array(F.lit("CLAIM_HELD")))
        .otherwise(F.col("reasons")),
    )
    return df.withColumn(
        "disposition",
        F.when(F.col("copy_no") > 1, "DUPLICATE")
        .when(F.size("reasons") > 0, "QUARANTINED")
        .otherwise("ACCEPTED"),
    ).drop("known", "variants", "copy_no")


def quarantine(records: DataFrame) -> DataFrame:
    """One row per rejected record per reason. `is_primary` marks the one used for counting."""
    return records.filter(F.col("disposition") == "QUARANTINED").select(
        "source", "arrival_week", "file_name", "delivery", "record_hash", "claim_id", "version",
        "line_num", "paid",
        F.posexplode("reasons").alias("reason_no", "reason"),
    ).withColumn("is_primary", F.col("reason_no") == 0)
