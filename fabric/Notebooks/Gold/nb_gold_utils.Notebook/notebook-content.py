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

# CELL ********************

# ── Imports ───────────────────────────────────────────────
from pyspark.sql import functions as F
from delta.tables import DeltaTable
from datetime import datetime, timezone

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── Read Silver ───────────────────────────────────────────
def read_silver(silver_table):
    if not spark.catalog.tableExists(silver_table):
        raise ValueError(f"HARD FAIL: {silver_table} does not exist. Run Silver first")

    df = spark.table(silver_table)
    rows = df.count()

    if rows == 0:
        raise ValueError(f"HARD FAIL: {silver_table} is empty")

    return df, rows

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── PK guard ──────────────────────────────────────────────
def check_key(df, key, rows):
    types = dict(df.dtypes)

    if key not in types:
        raise ValueError(f"HARD FAIL: key column '{key}' not found")
    if types[key] != "string":
        raise ValueError(f"HARD FAIL: key '{key}' must be a string, found {types[key]}")
    if "last_updated" not in types:
        raise ValueError("HARD FAIL: column 'last_updated' not found")

    empty_keys = df.where(F.col(key).isNull()).count()
    if empty_keys > 0:
        raise ValueError(f"HARD FAIL: {empty_keys} rows have no {key}")

    unique_keys = df.select("source", key).distinct().count()
    if unique_keys != rows:
        raise ValueError(f"HARD FAIL: {rows - unique_keys} repeated values in {key}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── Schema evolution ──────────────────────────────────────
def add_new_columns(df, gold_table):
    if not spark.catalog.tableExists(gold_table):
        return []

    existing = spark.table(gold_table).columns
    new_fields = [field for field in df.schema.fields if field.name not in existing]

    for field in new_fields:
        column_type = field.dataType.simpleString()
        spark.sql(f"ALTER TABLE {gold_table} ADD COLUMNS (`{field.name}` {column_type})")

    return [field.name for field in new_fields]

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── Columns that suddenly became empty ────────────────────
def find_empty_columns(df, gold_table, rows):
    if rows < 20 or not spark.catalog.tableExists(gold_table):
        return []

    gold = spark.table(gold_table)
    columns = [c for c in df.columns if c in gold.columns]

    new = df.select([F.count(c).alias(c) for c in columns]).first()
    old = gold.select([F.count(c).alias(c) for c in columns]).first()
    gold_rows = gold.count()

    return [c for c in columns if new[c] == 0 and old[c] > gold_rows / 2]

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── Upsert to Gold ────────────────────────────────────────
def upsert_gold(df, gold_table, key):
    df = df.withColumn("gold_loaded_at", F.current_timestamp())
    spark.sql("CREATE SCHEMA IF NOT EXISTS gold")

    # ── First run: Gold does not exist yet ────────────────
    if not spark.catalog.tableExists(gold_table):
        df.write.format("delta").saveAsTable(gold_table)
        return "created"

    # ── Update predicate: never replace new with old ──────
    is_newer = "t.last_updated IS NULL OR s.last_updated >= t.last_updated"

    # ── Upsert ────────────────────────────────────────────
    values = {column: f"s.{column}" for column in df.columns}

    (DeltaTable.forName(spark, gold_table).alias("t")
        .merge(df.alias("s"), f"t.source = s.source AND t.{key} = s.{key}")
        .whenMatchedUpdate(condition=is_newer, set=values)
        .whenNotMatchedInsert(values=values)
        .execute())
    return "merged"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── Write pipeline log ────────────────────────────────────
LOG_COLUMNS = """gold_table STRING, status STRING, rows_from_silver BIGINT, total_in_gold BIGINT,
                 new_columns STRING, started_at TIMESTAMP, finished_at TIMESTAMP, error_message STRING"""

def write_log(gold_table, status, rows_read, total, new_columns, started_at, error_message=""):
    row = [(gold_table, status, rows_read, total, ", ".join(new_columns),
            started_at, datetime.now(timezone.utc), error_message[:500])]

    (spark.createDataFrame(row, LOG_COLUMNS)
        .write.format("delta").mode("append").saveAsTable("log.gold_log"))
    print("Log written:", status)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── Orchestrator ──────────────────────────────────────────
def run_gold(silver_table, gold_table, key):
    started_at = datetime.now(timezone.utc)
    rows_read, total, new_columns = 0, 0, []

    try:
        print("[1] Read Silver")
        df, rows_read = read_silver(silver_table)
        print("    Rows:", rows_read, "| Columns:", len(df.columns))

        print("[2] Check key")
        check_key(df, key, rows_read)
        print("    OK:", key)

        print("[3] Schema evolution")
        new_columns = add_new_columns(df, gold_table)
        print("    New columns:", new_columns or "none")

        print("[4] Upsert to Gold")
        result = upsert_gold(df, gold_table, key)
        total = spark.table(gold_table).count()
        print("    Table", result, "| Rows from Silver:", rows_read, "| Total in Gold:", total)

    except Exception as error:
        write_log(gold_table, "failed", rows_read, total, new_columns, started_at, str(error))
        raise

    write_log(gold_table, "success", rows_read, total, new_columns, started_at)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
