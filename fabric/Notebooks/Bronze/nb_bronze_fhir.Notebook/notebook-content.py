# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "7c72e76f-6eae-44a9-abab-f40729d1c329",
# META       "default_lakehouse_name": "lh_fhir",
# META       "default_lakehouse_workspace_id": "802c40d0-a48e-47d7-8d09-4a6bbabc89b8",
# META       "known_lakehouses": [
# META         {
# META           "id": "7c72e76f-6eae-44a9-abab-f40729d1c329"
# META         }
# META       ]
# META     }
# META   }
# META }

# PARAMETERS CELL ********************

SOURCE = "smart"
RESOURCE = "Observation"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from datetime import datetime, timezone
from pyspark.sql import functions as F

BRONZE_TABLE = f"bronze.{RESOURCE.lower()}"
spark.sql("CREATE SCHEMA IF NOT EXISTS bronze")

BUNDLE_SCHEMA = """
    link  ARRAY<STRUCT<relation: STRING, url: STRING>>,
    entry ARRAY<STRUCT<resource: STRING>>
"""

LOG_COLUMNS = """
    run_id STRING, source STRING, resource STRING, status STRING,
    rows_expected BIGINT, rows_written BIGINT,
    started_at STRING, finished_at STRING, error_message STRING
"""

def utc_now():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def get_pending_runs():
    runs = spark.table("log.raw_log").where(
        (F.col("source") == SOURCE)
        & (F.col("resource") == RESOURCE)
        & (F.col("status") == "success")
        & (F.col("records_saved") > 0)
    )
    if spark.catalog.tableExists(BRONZE_TABLE):
        loaded = spark.table(BRONZE_TABLE).select("run_id").distinct()
        runs = runs.join(loaded, on="run_id", how="left_anti")
    return runs.orderBy("started_at").collect()


def read_run(run):
    folder = run["raw_folder"].replace("/lakehouse/default/", "")
    pages = spark.read.text(folder, wholetext=True)
    bundles = pages.select(F.from_json("value", BUNDLE_SCHEMA).alias("bundle"))

    return bundles.select(
        F.expr("filter(bundle.link, x -> x.relation = 'self')[0].url").alias("api_url_or_params"),
        F.explode("bundle.entry").alias("entry"),
    ).select(
        F.get_json_object("entry.resource", "$.id").alias("id"),
        F.get_json_object("entry.resource", "$.meta.versionId").alias("version_id"),
        F.to_timestamp(F.get_json_object("entry.resource", "$.meta.lastUpdated")).alias("last_updated"),
        F.col("entry.resource").alias("raw_json"),
        F.lit(run["source"]).alias("source"),
        F.lit(run["run_id"]).alias("run_id"),
        F.to_timestamp(F.lit(run["started_at"])).alias("extraction_timestamp"),
        "api_url_or_params",
        F.current_timestamp().alias("bronze_loaded_at"),
    )


def check_rows(df, expected):
    result = df.agg(
        F.count("*").alias("total"),
        F.count("id").alias("with_id"),
    ).first()
    if result["total"] != expected:
        raise ValueError(f"Expected {expected} rows, found {result['total']}")
    if result["with_id"] != result["total"]:
        raise ValueError(f"{result['total'] - result['with_id']} rows have no id")


def write_log(run, status, rows_written, started_at, error_message=""):
    row = [(run["run_id"], run["source"], run["resource"], status,
            run["records_saved"], rows_written, started_at, utc_now(), error_message[:500])]
    spark.createDataFrame(row, LOG_COLUMNS) \
        .write.format("delta").mode("append").saveAsTable("log.bronze_log")


def load_run(run):
    df = read_run(run).cache()
    try:
        check_rows(df, run["records_saved"])
        df.write.format("delta").mode("append").saveAsTable(BRONZE_TABLE)
    finally:
        df.unpersist()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

pending = get_pending_runs()
print("Runs to load:", len(pending))
failed = []

for run in pending:
    started_at = utc_now()
    try:
        load_run(run)
    except Exception as error:
        failed.append(run["run_id"])
        write_log(run, "failed", 0, started_at, str(error))
        print("FAILED", run["run_id"], ":", str(error)[:200])
    else:
        write_log(run, "success", run["records_saved"], started_at)
        print("Loaded", run["run_id"], ":", run["records_saved"], "rows")

if failed:
    raise RuntimeError(f"{RESOURCE}: {len(failed)} of {len(pending)} runs failed: {failed}")

print("Bronze is up to date")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

for name in ["patient", "encounter", "condition", "observation"]:
    row = spark.sql(f"""
        SELECT COUNT(*) AS total,
               COUNT(DISTINCT id) AS ids,
               COUNT(DISTINCT id, version_id) AS versions
        FROM bronze.{name}
    """).first()
    print(name, "| rows:", row["total"], "| repeats:", row["total"] - row["versions"],
          "| changes:", row["versions"] - row["ids"])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
