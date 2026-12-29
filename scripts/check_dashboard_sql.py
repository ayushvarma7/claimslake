"""Run every dashboard dataset query on the local warehouse (checks the SQL, not the UI)."""
import json
from datetime import date
from pathlib import Path

from claimslake import local
from scripts.build_dashboard import datasets
from scripts.run_analysis import register

spark = local.session("dashboard-check")
register(spark, Path("data/warehouse").resolve())
out = {"date": date.today().isoformat(), "engine": "local Spark, not Databricks", "rows": {}}
for name, sql in datasets({"gold": "gold", "silver": "silver", "ops": "ops"}).items():
    out["rows"][name] = spark.sql(sql).count()
Path("results/dashboard_sql_check.json").write_text(json.dumps(out, indent=2) + "\n")
print(out)
