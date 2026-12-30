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

display(results.withColumn("result", F.expr("""
    CASE WHEN bronze_unique = gold_rows AND missing_in_gold = 0 AND old_version_in_gold = 0
         THEN 'PASS' ELSE 'CHECK' END""")))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC SELECT 'encounter without patient' AS check_name, COUNT(*) AS problems
# MAGIC FROM gold.encounter AS e LEFT ANTI JOIN gold.patient AS p ON e.patient_id = p.patient_id
# MAGIC UNION ALL
# MAGIC SELECT 'condition without patient', COUNT(*)
# MAGIC FROM gold.condition AS c LEFT ANTI JOIN gold.patient AS p ON c.patient_id = p.patient_id
# MAGIC UNION ALL
# MAGIC SELECT 'observation without patient', COUNT(*)
# MAGIC FROM gold.observation AS o LEFT ANTI JOIN gold.patient AS p ON o.patient_id = p.patient_id
# MAGIC UNION ALL
# MAGIC SELECT 'component without observation', COUNT(*)
# MAGIC FROM gold.observation_component AS c
# MAGIC LEFT ANTI JOIN gold.observation AS o ON c.observation_id = o.observation_id

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
