"""The 30 day readmission rule, as defined in governance/claims_metrics_view.sql."""
from pathlib import Path

from scripts.run_analysis import statements

ROOT = Path(__file__).resolve().parents[2]


def test_transfers_merge_and_only_returns_within_30_days_count(spark, tmp_path):
    spark.sql(f"CREATE DATABASE IF NOT EXISTS rd LOCATION '{tmp_path}'")
    stays = [("a", "2022-01-01", "2022-01-05"),
             ("a", "2022-01-05", "2022-01-08"),   # same day transfer: still one stay
             ("a", "2022-02-01", "2022-02-03"),   # 24 days later: a readmission
             ("b", "2022-01-01", "2022-01-02"),
             ("b", "2022-03-15", "2022-03-16")]   # 72 days later: not one
    rows = ", ".join(f"('{m}', DATE'{a}', DATE'{b}')" for m, a, b in stays)
    spark.sql(f"""CREATE TABLE rd.fct_claim USING delta AS
        SELECT m AS member_id, 'inpatient' AS claim_type, 'PAID' AS claim_status,
               a AS admit_date, a AS service_date, b AS discharge_date, b AS thru_date,
               CAST(1 AS DECIMAL(12,2)) AS paid
        FROM VALUES {rows} AS t(m, a, b)""")
    spark.sql("CREATE TABLE rd.fct_drug_event (service_date DATE, paid DECIMAL(12,2)) USING delta")
    spark.sql("CREATE TABLE rd.fct_member_month (month DATE) USING delta")
    for stmt in statements(ROOT / "governance" / "claims_metrics_view.sql", schema="rd"):
        spark.sql(stmt)
    total = spark.sql("SELECT sum(index_stays), sum(readmitted) FROM rd.claims_metrics").first()
    # b's second stay ends the data, so it has no 30 day follow up and is not an index stay.
    assert (total[0], total[1]) == (3, 1)
    spark.sql("DROP DATABASE rd CASCADE")
