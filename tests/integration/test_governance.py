"""The fallback masked view, tested on local Spark (not Unity Catalog)."""
from pathlib import Path

from scripts.run_analysis import statements

ROOT = Path(__file__).resolve().parents[2]


def test_analyst_sees_masked_values_and_steward_sees_raw(spark, tmp_path):
    spark.sql(f"CREATE DATABASE IF NOT EXISTS gov LOCATION '{tmp_path}'")
    spark.sql("CREATE TABLE gov.dim_member USING delta AS SELECT 1L AS member_key, "
              "DATE'2020-01-01' AS valid_from, DATE'2020-12-31' AS valid_to, "
              "true AS is_current, '1' AS sex_code, '1' AS race_code, '05' AS state_code, "
              "'100' AS county_code, '-42' AS member_id, '02115' AS zip_code, "
              "DATE'1950-06-15' AS birth_date, CAST(NULL AS DATE) AS death_date")
    for stmt in statements(ROOT / "governance" / "dynamic_view.sql", schema="gov"):
        spark.sql(stmt)

    def row():
        return spark.table("gov.dim_member_secure").first()

    analyst = row()
    assert analyst.member_id != "-42" and analyst.zip_code == "*****"
    assert str(analyst.birth_date) == "1950-01-01"
    spark.sql("INSERT INTO gov.user_roles SELECT current_user(), 'steward'")
    steward = row()
    assert (steward.member_id, steward.zip_code, str(steward.birth_date)) == (
        "-42", "02115", "1950-06-15")
    spark.sql("DROP DATABASE gov CASCADE")
