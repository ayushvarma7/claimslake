"""What happens to a claim when the sender resends it."""
from claimslake import model
from claimslake.schema import INSTITUTIONAL

HEADER = "|".join(INSTITUTIONAL)


def line(paid: str = "10.00", from_date: str = "03-Jan-2022", hcpcs: str = "99213") -> str:
    record = {c: "" for c in INSTITUTIONAL}
    record.update(BENE_ID="-1", CLM_ID="-c1", CLM_VERSION="1", CLM_LINE_NUM="1",
                  CLM_FROM_DT=from_date, CLM_THRU_DT="04-Jan-2022",
                  NCH_WKLY_PROC_DT="07-Jan-2022", CLM_PMT_AMT=paid, CLM_TOT_CHRG_AMT="20.00")
    record["HCPCS_CD"] = hcpcs
    return "|".join(record.values())


def judge(spark, deliveries: dict[str, list[str]]) -> dict[str, list[tuple[str, str]]]:
    rows = []
    for week, lines in deliveries.items():
        path = f"/landing/inpatient/{week}/f.txt"
        rows += [(text, path) for text in [HEADER, *lines]]
    bronze = spark.createDataFrame(rows, "raw_line string, source_file string")
    members = spark.createDataFrame([("-1",)], "member_id string")
    out: dict[str, list[tuple[str, str]]] = {}
    for r in model.institutional_records(bronze, members).collect():
        out.setdefault(str(r.arrival_week), []).append(
            (r.disposition, r.reasons[0] if r.reasons else ""))
    return {k: sorted(v) for k, v in out.items()}


def test_corrected_resend_repairs_a_rejected_claim(spark):
    got = judge(spark, {"2022-01-10": [line(from_date="31-Feb-2022")], "2022-01-17": [line()]})
    assert got["2022-01-10"] == [("QUARANTINED", "MALFORMED_DATE")]
    assert got["2022-01-17"] == [("ACCEPTED", "")]


def test_identical_resend_is_a_duplicate(spark):
    got = judge(spark, {"2022-01-10": [line()], "2022-01-17": [line()]})
    assert got == {"2022-01-10": [("ACCEPTED", "")], "2022-01-17": [("DUPLICATE", "")]}


def test_two_values_in_one_delivery_are_both_rejected(spark):
    got = judge(spark, {"2022-01-10": [line(), line(hcpcs="X1")]})
    assert got["2022-01-10"] == [("QUARANTINED", "CONFLICTING_KEY")] * 2


def test_newer_content_wins_and_an_old_resend_does_not_revert_it(spark):
    got = judge(spark, {"2022-01-10": [line("10.00")], "2022-01-17": [line("12.00")],
                        "2022-01-24": [line("10.00")]})
    assert got["2022-01-10"] == [("SUPERSEDED", "")]
    assert got["2022-01-17"] == [("ACCEPTED", "")]
    assert got["2022-01-24"] == [("DUPLICATE", "")]


def test_a_bad_resend_does_not_undo_a_good_claim(spark):
    got = judge(spark, {"2022-01-10": [line()], "2022-01-17": [line(from_date="31-Feb-2022")]})
    assert got["2022-01-10"] == [("ACCEPTED", "")]
    assert got["2022-01-17"] == [("QUARANTINED", "MALFORMED_DATE")]
