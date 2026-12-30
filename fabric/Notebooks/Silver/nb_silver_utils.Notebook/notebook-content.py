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

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from datetime import datetime, timezone
import re
from pyspark.sql.types import ArrayType, StructType

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── Settings ──────────────────────────────────────────────
METADATA_COLUMNS = ["source", "version_id", "last_updated", "run_id",
                    "extraction_timestamp", "api_url_or_params"]
KNOWN_IN_BRONZE = {"$.resourceType", "$.meta.versionId", "$.meta.lastUpdated"}
SKIP_FIELDS = {"text", "contained", "extension", "modifierExtension"}
METADATA_COLUMNS = ["source", "version_id", "last_updated", "run_id",
                    "extraction_timestamp", "api_url_or_params", "bronze_loaded_at"]

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

EMPTY_WORDS = ["", "null", "none", "nan"]

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

CAST_TYPES = ["date", "timestamp", "double", "bigint", "boolean"]

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def read_schema(table_name):
    schema = (spark.table("control.silver_schema")
              .where((F.col("table_name") == table_name) & F.col("is_active"))
              .collect())

    keys = [row["column_name"] for row in schema if row["is_key"]]

    if len(keys) != 1:
        raise ValueError(f"{table_name}: expected 1 key column, found {keys}")

    return schema, keys[0]

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── Bronze read: only rows that Gold does not have ────────
def read_bronze(resource, table_name, full_load):
    bronze_table = f"bronze.{resource.lower()}"           # bronze.patient
    gold_table = table_name.replace("silver.", "gold.")   # silver.patient → gold.patient

    if not spark.catalog.tableExists(bronze_table):
        raise ValueError(f"HARD FAIL: {bronze_table} does not exist. Run Bronze first")
    df = spark.table(bronze_table)

    # Read everything: full load asked, or Gold not ready yet
    if full_load or not spark.catalog.tableExists(gold_table):
        return df
    if "bronze_loaded_at" not in spark.table(gold_table).columns:
        return df

    # ── Compare Bronze with Gold ──────────────────────────
    bookmark = spark.table(gold_table).agg(F.max("bronze_loaded_at")).first()[0]
    if bookmark is None:
        return df

    print("    Bookmark from Gold:", bookmark)
    return df.where(F.col("bronze_loaded_at") > F.lit(bookmark))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── Pick columns from JSON ────────────────────────────────
def pick_columns(bronze_df, schema):
    fields = []
    for row in schema:
        value = F.get_json_object("raw_json", row["json_path"])
        fields.append(value.alias(row["column_name"]))

    return bronze_df.select(*fields, *METADATA_COLUMNS)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── Clean text ────────────────────────────────────────────
def clean_text(df, schema):
    columns = []
    for row in schema:
        name = row["column_name"]
        value = F.trim(F.col(name))
        cleaned = F.when(F.lower(value).isin(EMPTY_WORDS), None).otherwise(value)
        columns.append(cleaned.alias(name))

    return df.select(*columns, *METADATA_COLUMNS)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── Type enforcement ──────────────────────────────────────
def enforce_types(df, schema, key, table_name):
    columns, checks = [], []

    # ── Per-column enforcement ────────────────────────────
    for row in schema:
        name, kind = row["column_name"], row["data_type"]

        if kind == "string":
            new_value = F.col(name)
        elif kind == "reference":
            new_value = F.substring_index(F.col(name), "/", -1)
        elif kind in CAST_TYPES:
            new_value = F.expr(f"try_cast(`{name}` AS {kind})")
            is_bad = F.col(name).isNotNull() & new_value.isNull()
            checks.append(F.when(is_bad, F.struct(
                F.lit(name).alias("column_name"),
                F.lit(kind).alias("expected_type"),
                F.col(name).alias("actual_value"))))
        else:
            raise ValueError(f"HARD FAIL: unknown type '{kind}' for column {name}")

        columns.append(new_value.alias(name))

    # ── Write type_error_log, then fail ───────────────────
    if checks:
        bad_values = (df
            .select(F.col(key).alias("record_id"), "run_id", F.explode(F.array(*checks)).alias("bad"))
            .where("bad IS NOT NULL")
            .select(F.lit(table_name).alias("table_name"), "record_id", "bad.*",
                    "run_id", F.current_timestamp().alias("logged_at")))
        bad_count = bad_values.count()

        if bad_count > 0:
            bad_values.write.format("delta").mode("append").saveAsTable("log.type_error_log")
            raise ValueError(f"HARD FAIL: {table_name} has {bad_count} bad values. See log.type_error_log")

    return df.select(*columns, *METADATA_COLUMNS)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── Deduplication ─────────────────────────────────────────
def deduplicate(df, key):
    # ── Key must not be empty ─────────────────────────────
    empty_keys = df.where(F.col(key).isNull()).count()
    if empty_keys > 0:
        raise ValueError(f"HARD FAIL: {empty_keys} rows have no {key}")

    newest_first = Window.partitionBy("source", key).orderBy(
        F.col("last_updated").desc(),
        F.expr("try_cast(version_id AS BIGINT)").desc(),
        F.col("extraction_timestamp").desc(),
    )

    return (df
            .withColumn("row_number", F.row_number().over(newest_first))
            .where("row_number = 1")
            .drop("row_number"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── Explode a list into rows ──────────────────────────────
def explode_list(bronze_df, list_name):
    latest = deduplicate(bronze_df, "id")
    items = F.from_json(F.get_json_object("raw_json", f"$.{list_name}"), "ARRAY<STRING>")

    return (latest
            .select("*", F.posexplode(items).alias("position", "item"))
            .withColumn("number", F.col("position") + 1)
            .withColumn("raw_json", F.format_string(
                '{"id":"%s-%s","parent_id":"%s","item_number":%s,"item":%s}',
                "id", "number", "id", "number", "item"))
            .drop("position", "number", "item"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── Write Silver Delta table ──────────────────────────────
def write_silver(df, table_name):
    df = df.withColumn("silver_loaded_at", F.current_timestamp())
    spark.sql("CREATE SCHEMA IF NOT EXISTS silver")

    (df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(table_name))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── Auto-register new columns ─────────────────────────────
def list_paths(json_schema, path="$"):
    paths = []
    for field in json_schema.fields:
        if field.name in SKIP_FIELDS and path == "$" or "xtension" in field.name:
            continue

        full_path, kind = f"{path}.{field.name}", field.dataType
        while isinstance(kind, ArrayType):
            full_path, kind = full_path + "[0]", kind.elementType

        if isinstance(kind, StructType):
            paths = paths + list_paths(kind, full_path)
        else:
            paths.append(full_path)
    return paths


def make_name(json_path):
    name = json_path.replace("$.", "").replace("[0]", "").replace(".", "_")
    return re.sub(r"(?<=[a-z0-9])([A-Z])", r"_\1", name).lower()
def register_new_columns(bronze_df, resource, table_name):
    schema_table = spark.table("control.silver_schema")
    registered = schema_table.where(F.col("table_name") == table_name).collect()
    known_paths = {row["json_path"] for row in registered} | KNOWN_IN_BRONZE

    texts = bronze_df.select("raw_json").rdd.map(lambda row: row[0])
    all_paths = list_paths(spark.read.json(texts).schema)
    new_paths = [path for path in all_paths if path not in known_paths]

    if new_paths:
        today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        rows = [(resource, table_name, make_name(path), path, "string", False, True,
                 today, None, "auto", "found by Silver") for path in new_paths]
        (spark.createDataFrame(rows, schema_table.schema)
            .write.format("delta").mode("append").saveAsTable("control.silver_schema"))
    return new_paths

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── Write pipeline log ────────────────────────────────────
LOG_COLUMNS = """table_name STRING, status STRING, rows_read BIGINT, rows_written BIGINT,
                 started_at TIMESTAMP, finished_at TIMESTAMP, error_message STRING"""

def write_log(table_name, status, rows_read, rows_written, started_at, error_message=""):
    row = [(table_name, status, rows_read, rows_written,
            started_at, datetime.now(timezone.utc), error_message[:500])]

    (spark.createDataFrame(row, LOG_COLUMNS)
        .write.format("delta").mode("append").saveAsTable("log.silver_log"))
    print("Log written:", status)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── Orchestrator ──────────────────────────────────────────
def run_silver(table_name, list_name=None, full_load=False):
    started_at = datetime.now(timezone.utc)
    rows_read, rows_written = 0, 0

    try:
        print("[1] Read schema")
        schema, key = read_schema(table_name)
        resource = schema[0]["resource"]
        print("    Columns:", len(schema), "| Key:", key)

        print("[2] Read Bronze")
        bronze_df = read_bronze(resource, table_name, full_load)
        if list_name:
            bronze_df = explode_list(bronze_df, list_name)
        rows_read = bronze_df.count()
        print("    Rows:", rows_read)

        if rows_read == 0:
            print("    Nothing new. Silver stays as it is")
            write_log(table_name, "no_data", 0, 0, started_at)
            return

        print("[3] Look for new columns")
        new_paths = register_new_columns(bronze_df, resource, table_name)
        print("    New columns:", new_paths or "none")
        if new_paths:
            schema, key = read_schema(table_name)

        print("[4] Pick columns")
        df = pick_columns(bronze_df, schema)

        print("[5] Clean text")
        df = clean_text(df, schema)

        print("[6] Enforce types")
        df = enforce_types(df, schema, key, table_name)

        print("[7] Remove duplicates")
        df = deduplicate(df, key)

        print("[8] Write Silver")
        write_silver(df, table_name)
        rows_written = spark.table(table_name).count()
        print("    Rows:", rows_read, "→", rows_written)

    except Exception as error:
        write_log(table_name, "failed", rows_read, rows_written, started_at, str(error))
        raise

    write_log(table_name, "success", rows_read, rows_written, started_at)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
