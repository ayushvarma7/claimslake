# Databricks notebook source
# Run top to bottom in a Free Edition workspace. Each cell records pass or the exact error.
# Copy the final table into docs/capability-probe.md.

# COMMAND ----------
import traceback

results = []
CATALOG = "workspace"
SCHEMA = f"{CATALOG}.claimslake_probe"
VOL = f"/Volumes/{CATALOG}/claimslake_probe/files"


def probe(name, fn):
    try:
        fn()
        results.append((name, "pass", ""))
    except Exception as exc:  # the error text is the result
        results.append((name, "fail", str(exc)[:800]))
        traceback.print_exc()


spark.sql(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {SCHEMA}.files")
dbutils.fs.put(f"{VOL}/in/a.txt", "id|v\n1|a\n", True)

# COMMAND ----------
def autoloader():
    (spark.readStream.format("cloudFiles").option("cloudFiles.format", "text")
        .load(f"{VOL}/in").writeStream.option("checkpointLocation", f"{VOL}/_chk")
        .trigger(availableNow=True).toTable(f"{SCHEMA}.al").awaitTermination())


def column_mask():
    spark.sql(f"CREATE OR REPLACE TABLE {SCHEMA}.m (zip STRING)")
    spark.sql(f"CREATE OR REPLACE FUNCTION {SCHEMA}.mask_zip(z STRING) "
              "RETURN CASE WHEN is_account_group_member('claims_steward') THEN z ELSE '*****' END")
    spark.sql(f"ALTER TABLE {SCHEMA}.m ALTER COLUMN zip SET MASK {SCHEMA}.mask_zip")


def metric_view():
    spark.sql(f"""CREATE OR REPLACE VIEW {SCHEMA}.mv WITH METRICS LANGUAGE YAML AS $$
version: 0.1
source: {SCHEMA}.al
measures:
  - name: rows
    expr: count(1)
$$""")


probe("Auto Loader from a volume", autoloader)
probe("Column mask", column_mask)
probe("Metric view", metric_view)
probe("System tables", lambda: spark.sql("SELECT * FROM system.access.table_lineage LIMIT 1").collect())
probe("Groups", lambda: spark.sql("SELECT is_account_group_member('claims_analyst')").collect())

# COMMAND ----------
# Manual probes (record by hand): AUTO CDC (create a pipeline with dlt.apply_changes), lineage tab,
# personal access token, `databricks bundle deploy`, GitHub Actions deploy, dashboard in a bundle.
display(spark.createDataFrame(results, "feature string, result string, error string"))
spark.sql(f"DROP SCHEMA {SCHEMA} CASCADE")
import json

dbutils.notebook.exit(json.dumps(results))
