"""Precision and recall per injected defect, against the answer key.

A record is identified by (delivery, hash of the raw line). Only this script and the tests
read the answer key. CLAIM_HELD records are reported but not scored: they are clean records
held because a sibling line of the same claim failed.
"""
from __future__ import annotations

import argparse
import csv
import json
from collections import Counter
from datetime import date
from decimal import Decimal
from pathlib import Path

from pyspark.sql import SparkSession

from claimslake import local

REASON = {
    "exact_duplicate": "DUPLICATE",
    "conflicting_key": "CONFLICTING_KEY",
    "malformed_field_count": "MALFORMED_FIELD_COUNT",
    "malformed_date": "MALFORMED_DATE",
    "unknown_beneficiary": "UNKNOWN_BENEFICIARY",
    "discharge_before_admission": "DISCHARGE_BEFORE_ADMISSION",
    "negative_charge": "NEGATIVE_CHARGE",
}


def score(spark: SparkSession, work: Path, drops: Path) -> dict[str, object]:
    truth: dict[str, Counter] = {d: Counter() for d in REASON}
    with (drops / "answer_key" / "defects.csv").open() as fh:
        for r in csv.DictReader(fh):
            truth[r["defect"]][(r["path"], r["record_hash"])] += 1
    expected = json.loads((drops / "answer_key" / "expected.json").read_text())

    quarantine = local.read(spark, work, "silver", "quarantine").filter("reason != 'CLAIM_HELD'")
    redeliveries = [r.delivery for r in local.read(spark, work, "ops", "file_audit")
                    .filter("is_redelivery").collect()]
    flagged: dict[str, Counter] = {r: Counter() for r in REASON.values()}
    for row in quarantine.select("delivery", "record_hash", "reason").toLocalIterator():
        flagged[row.reason][(row.delivery, row.record_hash)] += 1
    for name in ("records_institutional", "records_pde"):
        dupes = (local.read(spark, work, "silver", name).filter("disposition = 'DUPLICATE'")
                 .select("delivery", "record_hash"))
        for row in dupes.toLocalIterator():
            if row.delivery not in redeliveries:
                flagged["DUPLICATE"][(row.delivery, row.record_hash)] += 1

    results = {}
    for defect, reason in REASON.items():
        want, got = truth[defect], flagged[reason]
        hit, n_want, n_got = sum((want & got).values()), sum(want.values()), sum(got.values())
        results[defect] = {
            "injected": n_want, "flagged": n_got, "true_positives": hit,
            "precision": round(hit / n_got, 4) if n_got else None,
            "recall": round(hit / n_want, 4) if n_want else None,
        }

    totals = {}
    for source, want in expected["expected"].items():
        if source == "pde":
            df = local.read(spark, work, "published", "fct_drug_event")
        else:
            df = local.read(spark, work, "published", "fct_claim").filter(
                f"claim_type = '{source}'")
        row = df.selectExpr("count(*) n", "sum(paid) paid").first()
        assert row is not None
        totals[source] = {
            "expected_claims": want["current_claims"], "gold_claims": row.n,
            "expected_net_paid": want["net_paid"], "gold_net_paid": str(row.paid),
            "difference": str(row.paid - Decimal(want["net_paid"])),
        }
    held = local.read(spark, work, "silver", "quarantine").filter("reason = 'CLAIM_HELD'").count()
    return {"date": date.today().isoformat(), "engine": "local Spark, not Databricks",
            "seed": expected["seed"], "defects": results, "records_held_with_claim": held,
            "totals": totals}


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--work", type=Path, default=Path("data/warehouse"))
    ap.add_argument("--drops", type=Path, default=Path("data/drops"))
    ap.add_argument("--out", type=Path, default=Path("results/defect_scores.json"))
    args = ap.parse_args()
    result = score(local.session(), args.work.resolve(), args.drops.resolve())
    args.out.write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result, indent=1))


if __name__ == "__main__":
    main()
