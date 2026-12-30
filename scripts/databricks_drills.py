"""Failure drills against a deployed dev target. Records results/databricks_drills.json.

Usage: python scripts/databricks_drills.py --prefix <schema prefix> --warehouse-id <id>
1. withheld file and control file without data: the job must fail at check_landing.
2. cancelled run: cancel the job while the pipeline runs, run again, gold must be unchanged.
"""
from __future__ import annotations

import argparse
import json
import subprocess
import time
from datetime import date
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]


def cli(*args: str, check: bool = True) -> str:
    done = subprocess.run(["databricks", *args], capture_output=True, text=True, cwd=ROOT)
    if check and done.returncode:
        raise SystemExit(done.stderr)
    return done.stdout


def api(method: str, path: str, body: dict[str, Any] | None = None) -> Any:
    extra = ["--json", json.dumps(body)] if body else []
    return json.loads(cli("api", method, path, *extra) or "{}")


def sql(warehouse: str, statement: str) -> list[list[str]]:
    out = api("post", "/api/2.0/sql/statements",
              {"warehouse_id": warehouse, "statement": statement, "wait_timeout": "50s"})
    while out["status"]["state"] in ("PENDING", "RUNNING"):
        time.sleep(3)
        out = api("get", f"/api/2.0/sql/statements/{out['statement_id']}")
    if out["status"]["state"] != "SUCCEEDED":
        raise SystemExit(out["status"]["error"]["message"])
    return out["result"].get("data_array", [])


def gold_hashes(warehouse: str, gold: str) -> dict[str, list[str]]:
    names = [r[1] for r in sql(warehouse, f"SHOW TABLES IN {gold}")
             if r[1].startswith(("dim_", "fct_"))]
    query = "SELECT count(*), sum(CAST(xxhash64(*) AS DECIMAL(38,0))) FROM "
    return {n: sql(warehouse, query + f"{gold}.{n}")[0] for n in names}


def job_id() -> int:
    jobs = api("get", "/api/2.2/jobs/list?limit=100")["jobs"]
    return next(j["job_id"] for j in jobs if "claimslake-weekly" in j["settings"]["name"])


def start(job: int) -> int:
    return api("post", "/api/2.2/jobs/run-now", {"job_id": job})["run_id"]


def wait(run_id: int, until_task: str = "") -> dict[str, Any]:
    """Wait for the run to end, or for `until_task` to be running."""
    while True:
        run = api("get", f"/api/2.2/jobs/runs/get?run_id={run_id}")
        if run["status"]["state"] == "TERMINATED":
            return run
        if any(t["task_key"] == until_task and t["status"]["state"] == "RUNNING"
               for t in run["tasks"]):
            return run
        time.sleep(10)


def states(run: dict[str, Any]) -> dict[str, str]:
    return {t["task_key"]: t["status"].get("termination_details", {}).get("code", "")
            for t in run["tasks"]}


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--prefix", required=True)
    ap.add_argument("--warehouse-id", required=True)
    args = ap.parse_args()
    wh, gold = args.warehouse_id, f"workspace.{args.prefix}_gold"
    volume = f"dbfs:/Volumes/workspace/{args.prefix}_bronze/files/landing"
    job = job_id()
    before = gold_hashes(wh, gold)
    results: dict[str, Any] = {"date": date.today().isoformat()}

    delivery = sorted((ROOT / "data/drops/landing/pde").rglob("*.txt"))[-1]
    control = delivery.with_name(delivery.name + ".control.json")
    for drill, removed in (("withheld_file", [delivery, control]),
                           ("control_without_data", [delivery])):
        paths = [str(p.relative_to(ROOT / "data/drops/landing")) for p in removed]
        for relative in paths:
            cli("fs", "rm", f"{volume}/{relative}")
        try:
            run = wait(start(job))
        finally:
            for local, relative in zip(removed, paths, strict=True):
                cli("fs", "cp", str(local), f"{volume}/{relative}", "--overwrite")
        results[drill] = {
            "removed": paths, "tasks": states(run),
            "passed": states(run)["check_landing"] != "SUCCESS"
            and gold_hashes(wh, gold) == before}
        print(results[drill], flush=True)

    run_id = start(job)
    wait(run_id, until_task="run_pipeline")
    time.sleep(45)
    api("post", "/api/2.2/jobs/runs/cancel", {"run_id": run_id})
    cancelled = wait(run_id)
    after_cancel = gold_hashes(wh, gold) == before
    retried = wait(start(job))
    results["cancelled_run"] = {
        "cancelled_tasks": states(cancelled), "gold_unchanged_after_cancel": after_cancel,
        "rerun_tasks": states(retried),
        "passed": after_cancel and gold_hashes(wh, gold) == before
        and set(states(retried).values()) == {"SUCCESS"}}
    print(results["cancelled_run"], flush=True)
    (ROOT / "results/databricks_drills.json").write_text(json.dumps(results, indent=1) + "\n")


if __name__ == "__main__":
    main()
