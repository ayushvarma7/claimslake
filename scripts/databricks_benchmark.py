"""Layout benchmark on a SQL warehouse: unclustered against liquid clustering on a scaled fct_claim.

Both tables are compacted to the same target file size and their total file counts recorded.
Result caching is defeated with a non-deterministic filter. Files and bytes read come from the
query history. Writes results/databricks_benchmark.csv and drops its scratch schema.

Usage: python scripts/databricks_benchmark.py --prefix <schema prefix> --warehouse-id <id>
"""
from __future__ import annotations

import argparse
import csv
import statistics
import time

from databricks_drills import ROOT, api, sql

SCALE, RUNS, FILE_SIZE = 10, 5, "8mb"
NOCACHE = "rand() >= 0"


def timed(warehouse: str, statement: str) -> dict[str, object]:
    out = api("post", "/api/2.0/sql/statements",
              {"warehouse_id": warehouse, "statement": statement, "wait_timeout": "50s"})
    ident = out["statement_id"]
    while out["status"]["state"] in ("PENDING", "RUNNING"):
        time.sleep(3)
        out = api("get", f"/api/2.0/sql/statements/{ident}")
    if out["status"]["state"] != "SUCCEEDED":
        raise SystemExit(out["status"]["error"]["message"])
    for _ in range(30):  # metrics reach the query history a little after the query ends
        found = api("get", "/api/2.0/sql/history/queries?include_metrics=true"
                           f"&filter_by.statement_ids={ident}")
        info = (found.get("res") or [{}])[0]
        metrics = info.get("metrics", {})
        if info.get("is_final") and "read_files_count" in metrics:
            return {"execution_ms": metrics["execution_time_ms"],
                    "files_read": metrics["read_files_count"],
                    "bytes_read": metrics["read_bytes"],
                    "from_cache": metrics.get("result_from_cache", False)}
        time.sleep(4)
    raise SystemExit(f"no metrics for {ident}")


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--prefix", required=True)
    ap.add_argument("--warehouse-id", required=True)
    args = ap.parse_args()
    wh, bench = args.warehouse_id, f"workspace.{args.prefix}_bench"
    source = f"workspace.{args.prefix}_gold.fct_claim"
    sql(wh, f"CREATE SCHEMA IF NOT EXISTS {bench}")
    scaled = (f"SELECT c.* EXCEPT (member_id, claim_id), concat(member_id, '_', copy) "
              f"AS member_id, concat(claim_id, '_', copy) AS claim_id FROM {source} c "
              f"CROSS JOIN (SELECT explode(sequence(1, {SCALE})) AS copy)")
    sql(wh, f"CREATE OR REPLACE TABLE {bench}.plain AS SELECT /*+ REPARTITION(48) */ * "
            f"FROM ({scaled})")
    sql(wh, f"CREATE OR REPLACE TABLE {bench}.clustered CLUSTER BY (service_date, member_id) "
            f"AS SELECT * FROM {bench}.plain")
    # Same target file size and compaction on both, so the only difference is the sort order.
    files: dict[str, int] = {}
    for layout in ("plain", "clustered"):
        sql(wh, f"ALTER TABLE {bench}.{layout} SET TBLPROPERTIES "
                f"('delta.targetFileSize' = '{FILE_SIZE}')")
        sql(wh, f"OPTIMIZE {bench}.{layout}")
        detail = sql(wh, f"DESCRIBE DETAIL {bench}.{layout}")  # column 9 is numFiles
        files[layout] = int(detail[0][9])
    print("TOTAL FILES", files, flush=True)
    member = sql(wh, f"SELECT min(member_id) FROM {bench}.plain")[0][0]
    queries = {
        "one_member_history": f"SELECT * FROM {{t}} WHERE member_id = '{member}' AND {NOCACHE}",
        "one_month_by_type": "SELECT claim_type, sum(paid) FROM {t} WHERE service_date BETWEEN "
        f"'2022-03-01' AND '2022-03-31' AND {NOCACHE} GROUP BY claim_type",
        "quarter_top_providers": "SELECT provider_number, sum(paid) AS p FROM {t} WHERE "
        f"service_date BETWEEN '2021-01-01' AND '2021-03-31' AND {NOCACHE} "
        "GROUP BY provider_number ORDER BY p DESC LIMIT 10",
    }
    rows = []
    for run in range(1, RUNS + 1):
        for name, query in queries.items():
            for layout in ("plain", "clustered"):
                result = timed(wh, query.format(t=f"{bench}.{layout}"))
                rows.append({"query": name, "layout": layout, "run": run,
                             "total_files": files[layout], **result})
                print(rows[-1], flush=True)
    out = ROOT / "results" / "databricks_benchmark.csv"
    with out.open("w", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(rows[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    for name in queries:
        for layout in ("plain", "clustered"):
            group = [r for r in rows if r["query"] == name and r["layout"] == layout]
            print("MEDIAN", name, layout, *(statistics.median(float(str(r[k])) for r in group)
                  for k in ("execution_ms", "files_read", "bytes_read")))
    sql(wh, f"DROP SCHEMA {bench} CASCADE")


if __name__ == "__main__":
    main()
