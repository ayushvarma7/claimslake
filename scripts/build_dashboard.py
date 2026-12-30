"""Write dashboards/claimslake.lvdash.json with the same SQL the analysis uses.

Usage: python scripts/build_dashboard.py --catalog workspace --prefix claimslake_dev
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
NOTE = ("**Defects, denials, replacements and voids are injected.**")
DEFINITIONS = ("Paid PMPM: institutional plus drug plan paid, divided by covered member-months. "
               "Denial rate: denied over non-voided claims. Readmission: see q5 SQL.")


def analysis(name: str, schemas: dict[str, str]) -> str:
    text = (ROOT / "analysis" / f"{name}.sql").read_text()
    for key, value in schemas.items():
        text = text.replace("${" + key + "}", value)
    return text.strip().rstrip(";")


def datasets(s: dict[str, str]) -> dict[str, str]:
    g, o = s["gold"], s["ops"]
    return {
        "pmpm": (f"SELECT month, paid_pmpm FROM {g}.claims_metrics "
                 f"WHERE month > (SELECT min(month) FROM {g}.claims_metrics) "
                 f"AND month < (SELECT max(month) FROM {g}.claims_metrics) ORDER BY month"),
        "service": (f"SELECT date_trunc('MONTH', service_date) AS month, claim_type, sum(paid) "
                    f"AS paid FROM {g}.fct_claim GROUP BY ALL UNION ALL SELECT "
                    f"date_trunc('MONTH', service_date), 'pde', sum(paid) FROM "
                    f"{g}.fct_drug_event GROUP BY ALL"),
        "restatement": analysis("q1_restatement", s),
        "concentration": analysis("q4_concentration", s),
        "denials": (f"SELECT * FROM ({analysis('q3_denials', s)}) "
                    "WHERE dimension = 'provider' ORDER BY denial_rate DESC LIMIT 15"),
        "freshness": (f"SELECT max(arrival_week) AS last_arrival_week, "
                      f"max(finished_at) AS last_refresh FROM {o}.file_audit CROSS JOIN "
                      f"(SELECT max(finished_at) AS finished_at FROM {o}.pipeline_runs "
                      "WHERE gate_passed)"),
        "rows": (f"SELECT arrival_week, stack(4, 'loaded', sum(accepted), 'rejected', "
                 f"sum(quarantined), 'duplicate', sum(duplicates), 'superseded', sum(superseded)) "
                 f"AS (outcome, records) "
                 f"FROM {o}.file_audit WHERE arrival_week > "
                 f"(SELECT min(arrival_week) FROM {o}.file_audit) GROUP BY arrival_week"),
        "rejects": f"SELECT rule, sum(rows_failed) AS rows_failed FROM {o}.dq_results "
                   f"WHERE run_at = (SELECT max(run_at) FROM {o}.dq_results) GROUP BY rule",
        "recon": (f"SELECT layer, check_name, count_if(passed) AS passed, "
                  f"count_if(NOT passed) AS failed FROM {o}.reconciliation GROUP BY ALL"),
        "diagnosis": analysis("q8_diagnosis_spend", s),
        "drugs": analysis("q9_drug_spend", s),
        "stays": analysis("q10_length_of_stay", s),
        "ages": analysis("q11_members_by_age", s),
        "duration": (f"SELECT finished_at, failed_checks FROM {o}.pipeline_runs "
                     "ORDER BY finished_at"),
    }


def widget(name: str, kind: str, title: str, fields: list[str], pos: tuple[int, int, int, int],
           x: str = "", y: str = "", color: str = "", grouped: bool = False) -> dict:
    spec: dict = {"widgetType": kind, "frame": {"showTitle": True, "title": title}}
    if kind == "table":
        spec |= {"version": 2, "encodings": {"columns": [{"fieldName": f, "displayName": f}
                                              for f in fields]}}
    else:
        temporal = x in ("month", "arrival_week", "finished_at")
        enc = {"x": {"fieldName": x, "scale": {"type": "temporal" if temporal else
                                                "categorical"}},
               "y": {"fieldName": y, "scale": {"type": "quantitative"}}}
        if color:
            enc["color"] = {"fieldName": color, "scale": {"type": "categorical"}}
        spec |= {"version": 3, "encodings": enc}
        if grouped:
            spec["mark"] = {"layout": "group"}
    return {
        "widget": {"name": name, "spec": spec, "queries": [{"name": "main_query", "query": {
            "datasetName": name, "disaggregated": True,
            "fields": [{"name": f, "expression": f"`{f}`"} for f in fields]}}]},
        "position": dict(zip(("x", "y", "width", "height"), pos, strict=True)),
    }


def text(name: str, body: str, y: int) -> dict:
    return {"widget": {"name": name, "multilineTextboxSpec": {"lines": [body]}},
            "position": {"x": 0, "y": y, "width": 6, "height": 2}}


def build(catalog: str, prefix: str) -> dict:
    schemas = {k: f"{catalog}.{prefix}_{k}" for k in ("gold", "silver", "ops")}
    finance = [
        text("note_f", NOTE, 0), text("defs_f", DEFINITIONS, 2),
        widget("pmpm", "line", "Paid per member per month (full months)", ["month", "paid_pmpm"],
               (0, 4, 3, 6), "month", "paid_pmpm"),
        widget("service", "bar", "Paid by service type", ["month", "claim_type", "paid"],
               (3, 4, 3, 6), "month", "paid", "claim_type"),
        widget("restatement", "table", "Restatement by weeks after month end",
               ["month", "after_2_weeks", "after_4_weeks", "after_8_weeks", "latest"],
               (0, 10, 6, 6)),
        widget("concentration", "line", "Spend concentration",
               ["top_percent", "share_of_paid"], (0, 16, 3, 6), "top_percent", "share_of_paid"),
        widget("denials", "bar", "Denial rate by provider (injected, 200+ claims)",
               ["value", "denial_rate"], (3, 16, 3, 6), "value", "denial_rate"),
    ]
    ops = [
        text("note_o", NOTE, 0),
        widget("freshness", "table", "Freshness", ["last_arrival_week", "last_refresh"],
               (0, 2, 6, 3)),
        widget("rows", "bar", "Weekly records loaded, rejected, duplicate (history load excluded)",
               ["arrival_week", "outcome", "records"], (0, 5, 6, 6), "arrival_week",
               "records", "outcome"),
        widget("rejects", "bar", "Rejects by reason", ["rule", "rows_failed"], (0, 11, 3, 6),
               "rule", "rows_failed"),
        widget("recon", "table", "Reconciliation", ["layer", "check_name", "passed", "failed"],
               (3, 11, 3, 6)),
        widget("duration", "line", "Failed checks per run", ["finished_at", "failed_checks"],
               (0, 17, 6, 5), "finished_at", "failed_checks"),
    ]
    clinical = [
        text("note_c", NOTE, 0),
        widget("diagnosis", "bar", "Paid by diagnosis group (top 15)",
               ["diagnosis_group", "paid"], (0, 2, 6, 6), "diagnosis_group", "paid"),
        widget("stays", "table", "Inpatient length of stay and paid per day",
               ["diagnosis_group", "stays", "average_days", "paid_per_day", "paid"],
               (0, 8, 6, 6)),
    ]
    pharmacy = [
        text("note_p", NOTE, 0),
        widget("drugs", "table", "Top drugs by plan paid",
               ["generic_name", "fills", "paid", "patient_paid", "share_of_paid"], (0, 2, 6, 7)),
        widget("ages", "bar", "Paid per member per month by age band and sex",
               ["age_band", "sex", "paid_pmpm"], (0, 9, 6, 6), "age_band", "paid_pmpm",
               "sex", grouped=True),
    ]
    return {
        "datasets": [{"name": n, "displayName": n, "queryLines": [q]}
                     for n, q in datasets(schemas).items()],
        "pages": [{"name": "finance", "displayName": "Finance", "layout": finance},
                  {"name": "operations", "displayName": "Data operations", "layout": ops},
                  {"name": "clinical", "displayName": "Diagnoses and stays",
                   "layout": clinical},
                  {"name": "members", "displayName": "Pharmacy and members",
                   "layout": pharmacy}],
    }


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--catalog", default="workspace")
    ap.add_argument("--prefix", default="claimslake_dev")
    args = ap.parse_args()
    out = ROOT / "dashboards" / "claimslake.lvdash.json"
    out.write_text(json.dumps(build(args.catalog, args.prefix), indent=1) + "\n")
    print(out)


if __name__ == "__main__":
    main()
