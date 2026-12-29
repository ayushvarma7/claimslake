"""Raw text lines to string columns. Bronze keeps each record exactly as received.

A CSV reader fills short rows with nulls, which would hide truncated records, so the
split happens here and the field count is checked against the file's own header.
"""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

DELIVERY_COLS = ["source", "arrival_week", "file_name", "delivery"]


def with_delivery(df: DataFrame) -> DataFrame:
    """Derive source, arrival week and file name from .../landing/{source}/{week}/{file}."""
    parts = F.split("source_file", "/")
    return (
        df.withColumn("source", F.get(parts, F.size(parts) - 3))  # not used for beneficiaries
        .withColumn("arrival_week", F.try_to_timestamp(F.get(parts, F.size(parts) - 2),
                                                       F.lit("yyyy-MM-dd")).cast("date"))
        .withColumn("file_name", F.get(parts, F.size(parts) - 1))
        .withColumn("delivery", F.concat_ws("/", "source", F.col("arrival_week").cast("string"),
                                            "file_name"))
    )


def parse_records(bronze: DataFrame, columns: list[str]) -> DataFrame:
    """One row per data record with every contract column as text.

    Extra columns are kept as JSON in `rescued`; `field_count_ok` is False when the record
    does not have as many fields as its file header.
    """
    is_header = F.col("raw_line").startswith(columns[0] + "|")
    headers = (
        bronze.filter(is_header)
        .select("source_file", F.split("raw_line", r"\|", -1).alias("header"))
        .dropDuplicates(["source_file"])
    )
    rows = bronze.filter(~is_header).join(headers, "source_file", "left")
    rows = rows.withColumn("values", F.split("raw_line", r"\|", -1))

    def column(name: str):
        pos = f"cast(array_position(header, '{name}') as int)"
        return F.expr(f"CASE WHEN {pos} > 0 THEN get(values, {pos} - 1) END").alias(name)

    known = ", ".join(f"'{c}'" for c in columns)
    extra = f"filter(header, h -> NOT array_contains(array({known}), h))"
    rescued = F.expr(
        f"CASE WHEN size({extra}) > 0 THEN to_json(map_from_arrays({extra}, "
        f"transform({extra}, h -> get(values, cast(array_position(header, h) as int) - 1)))) END")
    return with_delivery(rows).select(
        *DELIVERY_COLS,
        F.sha2("raw_line", 256).alias("record_hash"),
        (F.size("values") == F.size("header")).alias("field_count_ok"),
        rescued.alias("rescued"),
        *[column(c) for c in columns],
    )
