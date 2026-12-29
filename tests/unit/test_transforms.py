from datetime import date
from decimal import Decimal

from pyspark.sql import functions as F

from claimslake import schema
from claimslake.quality import rules
from claimslake.transforms import claims, coverage
from claimslake.transforms.classify import classify, quarantine
from claimslake.transforms.parse import parse_records

HEADER = "|".join(schema.INSTITUTIONAL)


def line(**kw):
    rec = {c: "" for c in schema.INSTITUTIONAL}
    rec.update(BENE_ID="-1", CLM_ID="-10", CLM_LINE_NUM="1", CLM_VERSION="1", CLM_FREQ_CD="1",
               CLM_STATUS="P", CLM_FROM_DT="01-Mar-2022", CLM_THRU_DT="02-Mar-2022",
               NCH_WKLY_PROC_DT="04-Mar-2022", CLM_PMT_AMT="100.00", CLM_TOT_CHRG_AMT="120.00")
    rec.update(kw)
    return "|".join(rec.values())


def bronze(spark, files):
    """files: {(week, name): [lines]}"""
    rows = []
    for (week, name), lines in files.items():
        path = f"file:/x/landing/inpatient/{week}/{name}"
        rows += [(HEADER, path), *[(x, path) for x in lines]]
    return spark.createDataFrame(rows, "raw_line string, source_file string")


def records(spark, files):
    members = spark.createDataFrame([("-1",)], "member_id string")
    typed = rules.type_institutional(parse_records(bronze(spark, files), schema.INSTITUTIONAL))
    return classify(typed, members, rules.institutional_rules())


def outcome(df):
    return sorted((r.claim_id, r.disposition, ",".join(r.reasons)) for r in df.collect())


def test_each_rule(spark):
    bad = [
        line(CLM_ID="-1", CLM_FROM_DT="31-Feb-2022"),
        line(CLM_ID="-2", CLM_PMT_AMT="abc"),
        line(CLM_ID="-3", BENE_ID="-999"),
        line(CLM_ID="-4", CLM_THRU_DT="01-Feb-2022"),
        line(CLM_ID="-5", CLM_TOT_CHRG_AMT="-5.00"),
        "|".join(line(CLM_ID="-6").split("|")[:-2]),
        line(CLM_ID="-7"),
    ]
    got = {r.claim_id: r.reasons[0] if r.reasons else None
           for r in records(spark, {("2022-03-07", "a.txt"): bad}).collect()}
    assert got == {"-1": "MALFORMED_DATE", "-2": "MALFORMED_AMOUNT",
                   "-3": "UNKNOWN_BENEFICIARY", "-4": "DISCHARGE_BEFORE_ADMISSION",
                   "-5": "NEGATIVE_CHARGE", "-6": "MALFORMED_FIELD_COUNT", "-7": None}


def test_duplicate_conflict_and_hold(spark):
    files = {("2022-03-07", "a.txt"): [
        line(CLM_ID="-1"), line(CLM_ID="-1"),                      # exact duplicate
        line(CLM_ID="-2"), line(CLM_ID="-2", HCPCS_CD="X"),        # conflicting
        line(CLM_ID="-3"), line(CLM_ID="-3", CLM_LINE_NUM="2", CLM_TOT_CHRG_AMT="-1"),
    ]}
    got = outcome(records(spark, files))
    assert got == [
        ("-1", "ACCEPTED", ""), ("-1", "DUPLICATE", ""),
        ("-2", "QUARANTINED", "CONFLICTING_KEY"), ("-2", "QUARANTINED", "CONFLICTING_KEY"),
        ("-3", "QUARANTINED", "CLAIM_HELD"), ("-3", "QUARANTINED", "NEGATIVE_CHARGE"),
    ]


def test_primary_reason_counts_a_record_once(spark):
    both = line(BENE_ID="-999", CLM_TOT_CHRG_AMT="-1")
    q = quarantine(records(spark, {("2022-03-07", "a.txt"): [both]}))
    assert q.count() == 2 and q.filter("is_primary").count() == 1


def test_replacement_arriving_first_stays_current(spark):
    files = {
        ("2022-03-14", "new.txt"): [line(CLM_VERSION="2", CLM_FREQ_CD="7", CLM_PMT_AMT="80.00")],
        ("2022-04-11", "old.txt"): [line()],
    }
    versions = claims.claim_version(records(spark, files))
    header = claims.claim_header(versions).collect()
    assert [(h.version, h.paid) for h in header] == [(2, Decimal("80.00"))]
    changes = {r.version: r.paid_change for r in claims.claim_change(versions).collect()}
    assert changes == {2: Decimal("80.00"), 1: Decimal("0.00")}


def test_void_and_denial_status(spark):
    files = {("2022-03-07", "a.txt"): [
        line(CLM_ID="-1"),
        line(CLM_ID="-1", CLM_VERSION="2", CLM_FREQ_CD="8", CLM_PMT_AMT="0.00"),
        line(CLM_ID="-2", CLM_STATUS="D", CLM_PMT_AMT="0.00"),
    ]}
    header = claims.claim_header(claims.claim_version(records(spark, files)))
    assert {h.claim_id: h.claim_status for h in header.collect()} == {
        "-1": "VOIDED", "-2": "DENIED"}


def test_header_paid_summed_over_lines_is_wrong(spark):
    files = {("2022-03-07", "a.txt"): [line(CLM_LINE_NUM=str(n)) for n in (1, 2, 3)]}
    recs = records(spark, files)
    over_lines = recs.agg(F.sum("paid")).first()[0]
    per_claim = claims.claim_header(claims.claim_version(recs)).agg(F.sum("paid")).first()[0]
    assert per_claim == Decimal("100.00")
    assert over_lines == Decimal("300.00")


def test_added_column_is_rescued(spark):
    path = "file:/x/landing/inpatient/2022-03-07/a.txt"
    df = spark.createDataFrame([(HEADER + "|PAYER_NOTE", path), (line() + "|hello", path)],
                               "raw_line string, source_file string")
    rec = parse_records(df, schema.INSTITUTIONAL).first()
    assert rec.field_count_ok and rec.rescued == '{"PAYER_NOTE":"hello"}'
    assert rec.arrival_week == date(2022, 3, 7)
    assert rec.delivery == "inpatient/2022-03-07/a.txt"


def test_coverage_gaps_and_islands(spark):
    months = [("m", date(2022, m, 1), plan) for m, plan in
              [(1, "A"), (2, "A"), (4, "A"), (5, "B"), (6, "B"), (7, "A")]]
    df = spark.createDataFrame(months, "member_id string, month date, plan_id string")
    got = sorted((r.plan_id, r.valid_from, r.valid_to)
                 for r in coverage.member_coverage(df).collect())
    assert got == [
        ("A", date(2022, 1, 1), date(2022, 2, 28)),
        ("A", date(2022, 4, 1), date(2022, 4, 30)),
        ("A", date(2022, 7, 1), date(2022, 7, 31)),
        ("B", date(2022, 5, 1), date(2022, 6, 30)),
    ]
