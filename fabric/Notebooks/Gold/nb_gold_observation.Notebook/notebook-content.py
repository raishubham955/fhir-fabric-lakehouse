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

%run nb_gold_utils

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

run_gold("silver.observation", "gold.observation", "observation_id")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

run_gold("silver.observation_component", "gold.observation_component", "component_id")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
