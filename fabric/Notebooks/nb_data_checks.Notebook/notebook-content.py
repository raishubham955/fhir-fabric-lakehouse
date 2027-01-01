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

# ── Compare the newest Bronze version of each record with Gold ──
results = None

for name in ["patient", "encounter", "observation", "condition"]:
    check = spark.sql(f"""
        WITH latest AS (
            SELECT source, id, version_id,
                   ROW_NUMBER() OVER (
                       PARTITION BY source, id
                       ORDER BY last_updated DESC, TRY_CAST(version_id AS BIGINT) DESC
                   ) AS rn
            FROM bronze.{name}
        )
        SELECT '{name}' AS resource,
               COUNT(DISTINCT b.source, b.id) AS bronze_unique,
               (SELECT COUNT(*) FROM gold.{name}) AS gold_rows,
               COUNT(CASE WHEN g.{name}_id IS NULL THEN 1 END) AS missing_in_gold,
               COUNT(CASE WHEN g.version_id <> b.version_id THEN 1 END) AS old_version_in_gold
        FROM latest AS b
        LEFT JOIN gold.{name} AS g
          ON g.source = b.source AND g.{name}_id = b.id
        WHERE b.rn = 1
    """)
    results = check if results is None else results.union(check)

final = results.withColumn("result", F.expr("""
    CASE WHEN bronze_unique = gold_rows AND missing_in_gold = 0 AND old_version_in_gold = 0
         THEN 'PASS' ELSE 'FAIL' END""")).collect()

# ── Build the table for the email ───────────────────────────────
rows_html = ""
for row in final:
    color = "green" if row["result"] == "PASS" else "red"
    rows_html += (
        f"<tr><td>{row['resource']}</td>"
        f"<td>{row['bronze_unique']:,}</td>"
        f"<td>{row['gold_rows']:,}</td>"
        f"<td>{row['missing_in_gold']:,}</td>"
        f"<td style='color:{color}'><b>{row['result']}</b></td></tr>"
    )

all_passed = all(row["result"] == "PASS" for row in final)
overall = "DATA CHECKS PASSED" if all_passed else "DATA CHECKS FAILED"

html = (
    f"<h3>{overall}</h3>"
    "<table border='1' cellpadding='6' style='border-collapse:collapse'>"
    "<tr><th>Resource</th><th>Bronze unique</th><th>Gold rows</th>"
    "<th>Missing in Gold</th><th>Result</th></tr>"
    f"{rows_html}</table>"
)
print(overall)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

notebookutils.notebook.exit(html)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
