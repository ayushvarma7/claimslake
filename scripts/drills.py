"""Failure drills and acceptance checks on the full local run. Not Databricks.

Writes results/drills.json and results/drills.md. Needs data/drops and data/warehouse.
"""
from __future__ import annotations

import json
import os
import shutil
import signal
import subprocess
import sys
import time
from datetime import date
from pathlib import Path

from pyspark.sql import functions as F

from claimslake import local
from claimslake.quality.landing import check_landing, read_controls

DATA = Path("data").resolve()
DRILL = DATA / "drill"
ARRIVAL_DEPENDENT = ("arrival_week", "days_late", "effective_paid", "paid_change",
                     "is_first_arrival")
results: list[dict[str, object]] = []


def record(drill: str, passed: bool, detail: object) -> None:
    results.append({"drill": drill, "passed": bool(passed), "detail": detail})
    print(f"{'PASS' if passed else 'FAIL'} {drill}: {detail}", flush=True)


def bronze_rows(spark, wh: Path) -> int:
    return sum(local.read(spark, wh, "bronze", t).count() for t in local.STREAMS)


def kill_when(landing: Path, wh: Path, marker: Path) -> int:
    """Start a run, kill its whole process group once `marker` exists."""
    proc = subprocess.Popen(
        [sys.executable, "-m", "claimslake.local", "run", "--landing", str(landing),
         "--work", str(wh)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        start_new_session=True)
    while proc.poll() is None and not marker.exists():
        time.sleep(0.2)
    if proc.poll() is None:
        os.killpg(proc.pid, signal.SIGKILL)
    return proc.wait()


def main() -> None:
    shutil.rmtree(DRILL, ignore_errors=True)
    landing = DRILL / "landing"
    shutil.copytree(DATA / "drops" / "landing", landing)
    wh = DRILL / "wh"

    # Killed runs first, on an empty work folder, so the retry has real work to resume.
    code = kill_when(landing, wh, wh / "bronze" / "claims_institutional_raw" / "_delta_log")
    partial = (wh / "published").exists()
    code2 = kill_when(landing, wh, wh / "silver" / "records_pde" / "_delta_log")
    spark = local.session("drills")
    baseline = local.gold_hash(spark, DATA / "warehouse")
    info = local.run(spark, landing, wh)
    record("killed during ingest, then during silver, then retried",
           info["gate_passed"] and local.gold_hash(spark, wh) == baseline and not partial,
           {"exit_codes": [code, code2], "published_after_first_kill": partial,
            "gold_hash_equals_uninterrupted_run": local.gold_hash(spark, wh) == baseline})
    record("full refresh into a scratch folder gives identical gold",
           local.gold_hash(spark, wh) == baseline, {"hash": baseline[:16]})

    expected = sum(c["row_count"] for c in read_controls(landing))
    raw_rows = sum(
        local.read(spark, wh, "bronze", t)
        .filter(~F.col("raw_line").startswith("BENE_ID|") & ~F.col("raw_line")
                .startswith("PDE_ID|")).count()
        for t in ("claims_institutional_raw", "pde_raw"))
    audit = local.read(spark, wh, "ops", "file_audit")
    bad = audit.filter("received != row_count OR received != accepted+quarantined+duplicates")
    record("every delivery accounted for", raw_rows == expected and bad.count() == 0,
           {"deliveries": audit.count(), "control_rows": expected, "bronze_data_rows": raw_rows,
            "unaccounted_deliveries": bad.count(),
            "rescued_rows": audit.agg(F.sum("rescued_rows")).first()[0]})

    before = bronze_rows(spark, wh)
    local.run(spark, landing, wh)
    added = bronze_rows(spark, wh) - before
    record("rerun with no new files adds no rows",
           added == 0 and local.gold_hash(spark, wh) == baseline, {"bronze_rows_added": added})

    cov = local.read(spark, wh, "silver", "member_coverage")
    cov.createOrReplaceTempView("cov")
    overlaps = spark.sql(
        "SELECT count(*) FROM cov a JOIN cov b ON a.member_id = b.member_id "
        "AND a.valid_from < b.valid_from AND b.valid_from <= a.valid_to").first()[0]
    record("coverage periods never overlap", overlaps == 0,
           {"periods": cov.count(), "overlaps": overlaps})

    source = sorted((landing / "outpatient").glob("2022-0*/outpatient_*.txt"))[0]
    again = landing / "outpatient" / "2023-06-05"
    again.mkdir()
    shutil.copy(source, again / source.name)
    control = json.loads((source.parent / f"{source.name}.control.json").read_text())
    control["arrival_week"] = "2023-06-05"
    (again / f"{source.name}.control.json").write_text(json.dumps(control))
    info = local.run(spark, landing, wh)
    record("redelivered file changes nothing in gold",
           info["gate_passed"] and local.gold_hash(spark, wh) == baseline,
           {"file": source.name, "rows_redelivered": control["row_count"]})

    path = sorted((landing / "inpatient").glob("2022-*/*.control.json"))[0]
    original = path.read_text()
    broken = json.loads(original)
    broken["paid_sum"] = str(float(broken["paid_sum"]) + 100)
    path.write_text(json.dumps(broken))
    info = local.run(spark, landing, wh)
    failed = [r.asDict() for r in local.read(spark, wh, "ops", "reconciliation")
              .filter("NOT passed").select("delivery", "check_name", "expected", "actual")
              .collect()]
    record("corrupted control total fails the gate and leaves published gold unchanged",
           not info["gate_passed"] and local.gold_hash(spark, wh) == baseline,
           {"failed_checks": failed})
    path.write_text(original)

    # Late file: withhold one weekly file, run, then deliver it and catch up.
    late = sorted((landing / "pde").glob("2023-01-*/pde_*.txt"))[0]
    control_path = late.parent / f"{late.name}.control.json"
    held = DRILL / "held"
    held.mkdir()
    shutil.move(late, held / late.name)
    shutil.move(control_path, held / control_path.name)
    scratch = DRILL / "late_wh"
    alert = check_landing(landing, as_of=date(2023, 3, 6))["missing"]
    local.run(spark, landing, scratch)
    short = local.gold_hash(spark, scratch, ARRIVAL_DEPENDENT)
    want = local.gold_hash(spark, DATA / "warehouse", ARRIVAL_DEPENDENT)
    record("withheld file raises a freshness alert",
           alert == [f"pde/{late.name}"] and short != want, {"missing": alert})
    arrive = landing / "pde" / "2023-03-13"
    arrive.mkdir(exist_ok=True)
    control = json.loads((held / control_path.name).read_text())
    control["arrival_week"] = "2023-03-13"
    (arrive / control_path.name).write_text(json.dumps(control))
    shutil.move(held / late.name, arrive / late.name)
    start = time.time()
    info = local.run(spark, landing, scratch)
    record("late file is correct after catch-up",
           info["gate_passed"] and local.gold_hash(spark, scratch, ARRIVAL_DEPENDENT) == want
           and not check_landing(landing, as_of=date(2023, 3, 13))["missing"],
           {"recovery_seconds": round(time.time() - start, 1),
            "compared_without": list(ARRIVAL_DEPENDENT)})

    out = {"date": date.today().isoformat(), "engine": "local Spark, not Databricks",
           "results": results}
    Path("results/drills.json").write_text(json.dumps(out, indent=2) + "\n")
    md = ["# Failure drills (local Spark, not Databricks)", "", f"Run {out['date']}.", "",
          "| Drill | Result | Detail |", "|---|---|---|"]
    md += [f"| {r['drill']} | {'pass' if r['passed'] else 'FAIL'} | "
           f"`{json.dumps(r['detail'])[:220]}` |" for r in results]
    Path("results/drills.md").write_text("\n".join(md) + "\n")
    shutil.rmtree(DRILL)
    sys.exit(0 if all(r["passed"] for r in results) else 1)


if __name__ == "__main__":
    main()
