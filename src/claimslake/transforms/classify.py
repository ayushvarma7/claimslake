"""Give every received record one disposition: ACCEPTED, QUARANTINED, DUPLICATE or SUPERSEDED."""
from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from claimslake.quality.rules import bad_date, blank

CLAIM_KEY = ["source", "claim_id", "version"]


def classify(typed: DataFrame, known_members: DataFrame, rules: dict[str, Column]) -> DataFrame:
    """Judge each claim version as one delivery sent it, then pick the delivery that wins.

    DUPLICATE: a repeated line, or a claim version resent with identical content.
    QUARANTINED: a rule failed; the rest of that claim version in that delivery is held.
    ACCEPTED: the latest clean content. A corrected resend therefore repairs a rejected claim.
    SUPERSEDED: clean content that a later clean resend replaced.
    """
    members = known_members.select("member_id").distinct().withColumn("known", F.lit(True))
    df = typed.join(F.broadcast(members), "member_id", "left")

    rules = {**rules, "UNKNOWN_BENEFICIARY": F.col("known").isNull()}
    ok = F.col("field_count_ok")
    df = df.withColumn("reasons", F.array_compact(F.array(
        F.when(~ok, F.lit("MALFORMED_FIELD_COUNT")),
        *[F.when(ok & cond, F.lit(code)) for code, cond in rules.items()],
    )))

    sent = Window.partitionBy(*CLAIM_KEY, "delivery")
    copy = Window.partitionBy(*CLAIM_KEY, "delivery", "record_hash").orderBy("record_hash")
    df = df.withColumn("copy_no", F.row_number().over(copy))

    # Two different records for one line in one delivery: neither can be trusted.
    line = Window.partitionBy(*CLAIM_KEY, "delivery", "line_num")
    df = df.withColumn("variants", F.size(F.collect_set(F.when(ok, F.col("record_hash")))
                                          .over(line)))
    df = df.withColumn(
        "reasons",
        F.when((F.col("variants") > 1) & ok,
               F.concat("reasons", F.array(F.lit("CONFLICTING_KEY")))).otherwise(F.col("reasons")),
    )

    # A claim is adjudicated whole: one bad record holds the rest of that version.
    df = df.withColumn("dirty", F.max((F.size("reasons") > 0).cast("int")).over(sent))
    df = df.withColumn(
        "reasons",
        F.when((F.size("reasons") == 0) & (F.col("dirty") == 1), F.array(F.lit("CLAIM_HELD")))
        .otherwise(F.col("reasons")),
    )

    # The same content sent again changes nothing. Among clean contents, the newest wins.
    df = df.withColumn("content", F.sha2(F.concat_ws(
        ",", F.sort_array(F.collect_set("record_hash").over(sent))), 256))
    order = F.struct("arrival_week", "delivery")
    df = df.withColumn("first_sent", F.min(order).over(Window.partitionBy(*CLAIM_KEY, "content")))
    repeat = order != F.col("first_sent")
    newest = F.max(F.when(F.col("dirty") == 0, F.col("first_sent"))).over(
        Window.partitionBy(*CLAIM_KEY))
    df = df.withColumn("winner", newest)
    return df.withColumn(
        "disposition",
        F.when(repeat | (F.col("copy_no") > 1), "DUPLICATE")
        .when(F.size("reasons") > 0, "QUARANTINED")
        .when(order == F.col("winner"), "ACCEPTED")
        .otherwise("SUPERSEDED"),
    ).drop("known", "variants", "copy_no", "dirty", "content", "first_sent", "winner")


def classify_beneficiaries(parsed: DataFrame) -> DataFrame:
    """Beneficiary files have no control totals, so records are checked one by one.

    One record per member and year: conflicting rows inside a file are quarantined, and a
    later file (by name) replaces an earlier one.
    """
    year = F.expr("try_cast(BENE_ENROLLMT_REF_YR as int)")
    df = parsed.withColumn("claim_id", F.col("BENE_ID")).withColumn("version", year)
    ok = F.col("field_count_ok")
    df = df.withColumn("reasons", F.array_compact(F.array(
        F.when(~ok, F.lit("MALFORMED_FIELD_COUNT")),
        F.when(ok & (blank("BENE_ID") | F.col("version").isNull()), F.lit("MISSING_KEY")),
        F.when(ok & bad_date("BENE_BIRTH_DT", "BENE_DEATH_DT"), F.lit("MALFORMED_DATE")),
    )))
    key = ["claim_id", "version"]
    copy = Window.partitionBy(*key, "record_hash").orderBy("delivery")
    df = df.withColumn("copy_no", F.row_number().over(copy))
    in_file = Window.partitionBy(*key, "delivery")
    df = df.withColumn("variants", F.size(F.collect_set("record_hash").over(in_file)))
    df = df.withColumn(
        "reasons",
        F.when(F.col("variants") > 1,
               F.concat("reasons", F.array(F.lit("CONFLICTING_KEY")))).otherwise(F.col("reasons")))
    df = df.withColumn("winner", F.max(F.when(
        (F.size("reasons") == 0) & (F.col("copy_no") == 1), F.col("delivery")))
        .over(Window.partitionBy(*key)))
    return df.withColumn(
        "disposition",
        F.when(F.col("copy_no") > 1, "DUPLICATE")
        .when(F.size("reasons") > 0, "QUARANTINED")
        .when(F.col("delivery") == F.col("winner"), "ACCEPTED")
        .otherwise("SUPERSEDED"),
    ).withColumn("line_num", F.lit(None).cast("int")).withColumn(
        "paid", F.lit(None).cast("decimal(12,2)")
    ).drop("copy_no", "variants", "winner")


def quarantine(records: DataFrame) -> DataFrame:
    """One row per rejected record per reason. `is_primary` marks the one used for counting."""
    return records.filter(F.col("disposition") == "QUARANTINED").select(
        "source", "arrival_week", "file_name", "delivery", "record_hash", "claim_id", "version",
        "line_num", "paid",
        F.posexplode("reasons").alias("reason_no", "reason"),
    ).withColumn("is_primary", F.col("reason_no") == 0)
