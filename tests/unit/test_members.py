"""Member history (SCD2) and the point-in-time join."""
from datetime import date

from claimslake.schema import BENEFICIARY
from claimslake.transforms.coverage import dim_member
from claimslake.transforms.gold import with_member_key


def test_a_move_starts_a_new_version_and_facts_join_the_one_valid_that_day(spark):
    rows = []
    for year, state in ((2021, "05"), (2022, "05"), (2023, "22")):
        record = {c: "" for c in BENEFICIARY}
        record.update(BENE_ID="-1", BENE_ENROLLMT_REF_YR=str(year), STATE_CODE=state,
                      BENE_BIRTH_DT="01-Jan-1950")
        rows.append(tuple(record.values()))
    members = dim_member(spark.createDataFrame(rows, ", ".join(f"{c} string"
                                                               for c in BENEFICIARY)))
    versions = members.orderBy("valid_from").collect()
    assert [(v.state_code, v.valid_from.year, v.valid_to.year, v.is_current)
            for v in versions] == [("05", 2021, 2022, False), ("22", 2023, 2023, True)]

    facts = spark.createDataFrame(
        [("-1", date(2022, 6, 1)), ("-1", date(2023, 6, 1)), ("-1", date(2019, 1, 1))],
        "member_id string, service_date date")
    keys = {r.service_date.year: r.member_key
            for r in with_member_key(facts, members, "service_date").collect()}
    assert keys == {2022: versions[0].member_key, 2023: versions[1].member_key, 2019: -1}
