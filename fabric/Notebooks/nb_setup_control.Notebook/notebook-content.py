# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "jupyter",
# META     "jupyter_kernel_name": "python3.12"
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

import pandas as pd
import pyarrow as pa
import duckdb
from deltalake import DeltaTable, write_deltalake

print("Ready")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

lakehouse = notebookutils.lakehouse.get("lh_fhir")

TABLES = f"abfss://{lakehouse.workspaceId}@onelake.dfs.fabric.microsoft.com/{lakehouse.id}/Tables"

storage_opts = {
    "bearer_token": notebookutils.credentials.getToken("storage"),
    "use_fabric_endpoint": "true",
}

print("Connected to:", lakehouse.displayName)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

config = pd.DataFrame([{
    "source": "smart",
    "resource": "Patient",
    "base_url": "https://r4.smarthealthit.org",
    "load_order": 1,
    "page_size": 100,
    "overlap_minutes": 60,
    "first_start": "2000-01-01T00:00:00Z",
    "is_active": True,
}])

write_deltalake(f"{TABLES}/control/config", config,
                mode="overwrite", storage_options=storage_opts)

print("Config saved")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

watermark_schema = pa.schema([
    ("source", pa.string()),
    ("resource", pa.string()),
    ("watermark", pa.string()),
    ("updated_at", pa.string()),
])

DeltaTable.create(f"{TABLES}/control/watermark", schema=watermark_schema,
                  mode="ignore", storage_options=storage_opts)

config_df = DeltaTable(f"{TABLES}/control/config", storage_options=storage_opts).to_pandas()
watermark_df = DeltaTable(f"{TABLES}/control/watermark", storage_options=storage_opts).to_pandas()

print("Config rows:", len(config_df))
print("Watermark rows:", len(watermark_df))

display(duckdb.sql("SELECT resource, base_url, page_size FROM config_df").df())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

raw_log_schema = pa.schema([
    ("run_id", pa.string()),
    ("source", pa.string()),
    ("resource", pa.string()),
    ("status", pa.string()),
    ("window_start", pa.string()),
    ("window_end", pa.string()),
    ("records_expected", pa.int64()),
    ("records_saved", pa.int64()),
    ("pages_saved", pa.int64()),
    ("api_url", pa.string()),
    ("raw_folder", pa.string()),
    ("started_at", pa.string()),
    ("finished_at", pa.string()),
    ("error_message", pa.string()),
])

DeltaTable.create(f"{TABLES}/log/raw_log", schema=raw_log_schema,
                  mode="ignore", storage_options=storage_opts)
print("raw_log ready")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

resources = ["Patient", "Encounter", "Observation", "Condition"]

config = pd.DataFrame([{
    "source": "smart",
    "resource": name,
    "base_url": "https://r4.smarthealthit.org",
    "load_order": number,
    "page_size": 100,
    "overlap_minutes": 60,
    "first_start": "2000-01-01T00:00:00Z",
    "is_active": True,
} for number, name in enumerate(resources, start=1)])

write_deltalake(f"{TABLES}/control/config", config,
                mode="overwrite", storage_options=storage_opts)
print("Config saved:", len(config), "rows")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

bronze_log_schema = pa.schema([
    ("run_id", pa.string()), ("source", pa.string()), ("resource", pa.string()),
    ("status", pa.string()),
    ("rows_expected", pa.int64()), ("rows_written", pa.int64()),
    ("started_at", pa.string()), ("finished_at", pa.string()),
    ("error_message", pa.string()),
])

DeltaTable.create(f"{TABLES}/log/bronze_log", schema=bronze_log_schema,
                  mode="ignore", storage_options=storage_opts)
print("bronze_log ready")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

SCHEMA_TABLE = f"{TABLES}/control/silver_schema"

silver_schema_layout = pa.schema([
    ("resource", pa.string()), ("table_name", pa.string()),
    ("column_name", pa.string()), ("json_path", pa.string()),
    ("data_type", pa.string()),
    ("is_key", pa.bool_()), ("is_active", pa.bool_()),
    ("valid_from", pa.string()), ("valid_to", pa.string()),
    ("added_by", pa.string()), ("notes", pa.string()),
])

DeltaTable.create(SCHEMA_TABLE, schema=silver_schema_layout,
                  mode="ignore", storage_options=storage_opts)


def register_columns(resource, table_name, valid_from, fields):
    rows = pa.Table.from_pylist([{
        "resource": resource, "table_name": table_name,
        "column_name": name, "json_path": json_path, "data_type": data_type,
        "is_key": json_path == "$.id", "is_active": True,
        "valid_from": valid_from, "valid_to": None,
        "added_by": "manual", "notes": None,
    } for name, json_path, data_type in fields], schema=silver_schema_layout)

    (
        DeltaTable(SCHEMA_TABLE, storage_options=storage_opts).merge(
            source=rows,
            predicate="t.table_name = s.table_name AND t.column_name = s.column_name",
            source_alias="s",
            target_alias="t",
        )
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .when_not_matched_by_source_delete(
            predicate=f"t.table_name = '{table_name}' AND t.added_by = 'manual'")
        .execute()
    )
    print(table_name, "registered:", len(fields), "columns")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

register_columns("Patient", "silver.patient", "2026-12-30", [
    ("patient_id", "$.id", "string"),
    ("family_name", "$.name[0].family", "string"),
    ("given_name", "$.name[0].given[0]", "string"),
    ("name_prefix", "$.name[0].prefix[0]", "string"),
    ("name_suffix", "$.name[0].suffix[0]", "string"),
    ("name_text", "$.name[0].text", "string"),
    ("name_use", "$.name[0].use", "string"),
    ("gender", "$.gender", "string"),
    ("birth_date", "$.birthDate", "date"),
    ("deceased_at", "$.deceasedDateTime", "timestamp"),
    ("is_active_patient", "$.active", "boolean"),
    ("marital_status_code", "$.maritalStatus.coding[0].code", "string"),
    ("marital_status_name", "$.maritalStatus.coding[0].display", "string"),
    ("marital_status_system", "$.maritalStatus.coding[0].system", "string"),
    ("marital_status_text", "$.maritalStatus.text", "string"),
    ("is_multiple_birth", "$.multipleBirthBoolean", "boolean"),
    ("birth_order", "$.multipleBirthInteger", "bigint"),
    ("address_line", "$.address[0].line[0]", "string"),
    ("city", "$.address[0].city", "string"),
    ("state", "$.address[0].state", "string"),
    ("postal_code", "$.address[0].postalCode", "string"),
    ("country", "$.address[0].country", "string"),
    ("address_type", "$.address[0].type", "string"),
    ("address_use", "$.address[0].use", "string"),
    ("language_code", "$.communication[0].language.coding[0].code", "string"),
    ("language_name", "$.communication[0].language.coding[0].display", "string"),
    ("language_system", "$.communication[0].language.coding[0].system", "string"),
    ("language_text", "$.communication[0].language.text", "string"),
    ("is_language_preferred", "$.communication[0].preferred", "boolean"),
    ("contact_type", "$.telecom[0].system", "string"),
    ("contact_value", "$.telecom[0].value", "string"),
    ("contact_use", "$.telecom[0].use", "string"),
    ("contact_rank", "$.telecom[0].rank", "bigint"),
    ("identifier_system", "$.identifier[0].system", "string"),
    ("identifier_value", "$.identifier[0].value", "string"),
    ("identifier_use", "$.identifier[0].use", "string"),
    ("identifier_type_code", "$.identifier[0].type.coding[0].code", "string"),
    ("identifier_type_name", "$.identifier[0].type.coding[0].display", "string"),
    ("identifier_type_system", "$.identifier[0].type.coding[0].system", "string"),
    ("identifier_type_text", "$.identifier[0].type.text", "string"),
    ("meta_profile", "$.meta.profile[0]", "string"),
    ("meta_security_code", "$.meta.security[0].code", "string"),
    ("meta_security_system", "$.meta.security[0].system", "string"),
    ("meta_tag_code", "$.meta.tag[0].code", "string"),
    ("meta_tag_name", "$.meta.tag[0].display", "string"),
    ("meta_tag_system", "$.meta.tag[0].system", "string"),
])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

type_error_log_schema = pa.schema([
    ("table_name", pa.string()),
    ("record_id", pa.string()),
    ("column_name", pa.string()),
    ("expected_type", pa.string()),
    ("actual_value", pa.string()),
    ("run_id", pa.string()),
    ("logged_at", pa.timestamp("us", tz="UTC")),
])

DeltaTable.create(f"{TABLES}/log/type_error_log", schema=type_error_log_schema,
                  mode="ignore", storage_options=storage_opts)
print("type_error_log ready")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

silver_log_schema = pa.schema([
    ("table_name", pa.string()),
    ("status", pa.string()),
    ("rows_read", pa.int64()),
    ("rows_written", pa.int64()),
    ("started_at", pa.timestamp("us", tz="UTC")),
    ("finished_at", pa.timestamp("us", tz="UTC")),
    ("error_message", pa.string()),
])

DeltaTable.create(f"{TABLES}/log/silver_log", schema=silver_log_schema,
                  mode="ignore", storage_options=storage_opts)
print("silver_log ready")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

register_columns("Encounter", "silver.encounter", "2026-12-30", [
    ("encounter_id", "$.id", "string"),
    ("patient_id", "$.subject.reference", "reference"),
    ("patient_name", "$.subject.display", "string"),
    ("practitioner_id", "$.participant[0].individual.reference", "reference"),
    ("practitioner_name", "$.participant[0].individual.display", "string"),
    ("organization_id", "$.serviceProvider.reference", "reference"),
    ("organization_name", "$.serviceProvider.display", "string"),
    ("location_id", "$.location[0].location.reference", "reference"),
    ("location_name", "$.location[0].location.display", "string"),
    ("condition_id", "$.diagnosis[0].condition.reference", "reference"),
    ("status", "$.status", "string"),
    ("class_code", "$.class.code", "string"),
    ("class_name", "$.class.display", "string"),
    ("class_system", "$.class.system", "string"),
    ("type_code", "$.type[0].coding[0].code", "string"),
    ("type_name", "$.type[0].coding[0].display", "string"),
    ("type_system", "$.type[0].coding[0].system", "string"),
    ("type_text", "$.type[0].text", "string"),
    ("reason_code", "$.reasonCode[0].coding[0].code", "string"),
    ("reason_name", "$.reasonCode[0].coding[0].display", "string"),
    ("reason_system", "$.reasonCode[0].coding[0].system", "string"),
    ("reason_text", "$.reasonCode[0].text", "string"),
    ("start_at", "$.period.start", "timestamp"),
    ("end_at", "$.period.end", "timestamp"),
    ("discharge_code", "$.hospitalization.dischargeDisposition.coding[0].code", "string"),
    ("discharge_name", "$.hospitalization.dischargeDisposition.coding[0].display", "string"),
    ("discharge_system", "$.hospitalization.dischargeDisposition.coding[0].system", "string"),
    ("discharge_text", "$.hospitalization.dischargeDisposition.text", "string"),
    ("identifier_system", "$.identifier[0].system", "string"),
    ("identifier_use", "$.identifier[0].use", "string"),
    ("identifier_value", "$.identifier[0].value", "string"),
    ("participant_start_at", "$.participant[0].period.start", "timestamp"),
    ("participant_end_at", "$.participant[0].period.end", "timestamp"),
    ("participant_type_code", "$.participant[0].type[0].coding[0].code", "string"),
    ("participant_type_name", "$.participant[0].type[0].coding[0].display", "string"),
    ("participant_type_system", "$.participant[0].type[0].coding[0].system", "string"),
    ("participant_type_text", "$.participant[0].type[0].text", "string"),
    ("meta_profile", "$.meta.profile[0]", "string"),
    ("meta_security_code", "$.meta.security[0].code", "string"),
    ("meta_security_system", "$.meta.security[0].system", "string"),
    ("meta_tag_code", "$.meta.tag[0].code", "string"),
    ("meta_tag_name", "$.meta.tag[0].display", "string"),
    ("meta_tag_system", "$.meta.tag[0].system", "string"),
])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

register_columns("Condition", "silver.condition", "2026-12-30", [
    ("condition_id", "$.id", "string"),
    ("patient_id", "$.subject.reference", "reference"),
    ("patient_name", "$.subject.display", "string"),
    ("encounter_id", "$.encounter.reference", "reference"),
    ("encounter_name", "$.encounter.display", "string"),
    ("observation_id", "$.evidence[0].detail[0].reference", "reference"),
    ("code", "$.code.coding[0].code", "string"),
    ("code_name", "$.code.coding[0].display", "string"),
    ("code_system", "$.code.coding[0].system", "string"),
    ("condition_name", "$.code.text", "string"),
    ("category_code", "$.category[0].coding[0].code", "string"),
    ("category_name", "$.category[0].coding[0].display", "string"),
    ("category_system", "$.category[0].coding[0].system", "string"),
    ("category_text", "$.category[0].text", "string"),
    ("clinical_status", "$.clinicalStatus.coding[0].code", "string"),
    ("clinical_status_name", "$.clinicalStatus.coding[0].display", "string"),
    ("clinical_status_system", "$.clinicalStatus.coding[0].system", "string"),
    ("clinical_status_text", "$.clinicalStatus.text", "string"),
    ("verification_status", "$.verificationStatus.coding[0].code", "string"),
    ("verification_status_name", "$.verificationStatus.coding[0].display", "string"),
    ("verification_status_system", "$.verificationStatus.coding[0].system", "string"),
    ("verification_status_text", "$.verificationStatus.text", "string"),
    ("onset_at", "$.onsetDateTime", "timestamp"),
    ("ended_at", "$.abatementDateTime", "timestamp"),
    ("recorded_at", "$.recordedDate", "timestamp"),
    ("severity_text", "$.severity.text", "string"),
    ("stage_text", "$.stage[0].summary.text", "string"),
    ("note_text", "$.note[0].text", "string"),
    ("identifier_system", "$.identifier[0].system", "string"),
    ("identifier_value", "$.identifier[0].value", "string"),
    ("meta_profile", "$.meta.profile[0]", "string"),
    ("meta_security_code", "$.meta.security[0].code", "string"),
    ("meta_security_system", "$.meta.security[0].system", "string"),
    ("meta_tag_code", "$.meta.tag[0].code", "string"),
    ("meta_tag_name", "$.meta.tag[0].display", "string"),
    ("meta_tag_system", "$.meta.tag[0].system", "string"),
])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

register_columns("Observation", "silver.observation", "2026-12-30", [
    ("observation_id", "$.id", "string"),
    ("patient_id", "$.subject.reference", "reference"),
    ("encounter_id", "$.encounter.reference", "reference"),
    ("status", "$.status", "string"),
    ("category_code", "$.category[0].coding[0].code", "string"),
    ("category_name", "$.category[0].coding[0].display", "string"),
    ("category_system", "$.category[0].coding[0].system", "string"),
    ("category_text", "$.category[0].text", "string"),
    ("code", "$.code.coding[0].code", "string"),
    ("code_name", "$.code.coding[0].display", "string"),
    ("code_system", "$.code.coding[0].system", "string"),
    ("observation_name", "$.code.text", "string"),
    ("observed_at", "$.effectiveDateTime", "timestamp"),
    ("observed_start_at", "$.effectivePeriod.start", "timestamp"),
    ("observed_end_at", "$.effectivePeriod.end", "timestamp"),
    ("issued_at", "$.issued", "timestamp"),
    ("value_number", "$.valueQuantity.value", "double"),
    ("value_unit", "$.valueQuantity.unit", "string"),
    ("value_unit_code", "$.valueQuantity.code", "string"),
    ("value_unit_system", "$.valueQuantity.system", "string"),
    ("value_code", "$.valueCodeableConcept.coding[0].code", "string"),
    ("value_code_name", "$.valueCodeableConcept.coding[0].display", "string"),
    ("value_code_system", "$.valueCodeableConcept.coding[0].system", "string"),
    ("value_code_text", "$.valueCodeableConcept.text", "string"),
    ("value_string", "$.valueString", "string"),
    ("interpretation_code", "$.interpretation[0].coding[0].code", "string"),
    ("interpretation_system", "$.interpretation[0].coding[0].system", "string"),
    ("range_low", "$.referenceRange[0].low.value", "double"),
    ("range_low_unit", "$.referenceRange[0].low.unit", "string"),
    ("range_low_code", "$.referenceRange[0].low.code", "string"),
    ("range_low_system", "$.referenceRange[0].low.system", "string"),
    ("range_high", "$.referenceRange[0].high.value", "double"),
    ("range_high_unit", "$.referenceRange[0].high.unit", "string"),
    ("range_high_code", "$.referenceRange[0].high.code", "string"),
    ("range_high_system", "$.referenceRange[0].high.system", "string"),
    ("range_text", "$.referenceRange[0].text", "string"),
    ("method_text", "$.method.text", "string"),
    ("note_text", "$.note[0].text", "string"),
    ("identifier_system", "$.identifier[0].system", "string"),
    ("identifier_value", "$.identifier[0].value", "string"),
    ("component_code", "$.component[0].code.coding[0].code", "string"),
    ("component_name", "$.component[0].code.coding[0].display", "string"),
    ("component_system", "$.component[0].code.coding[0].system", "string"),
    ("component_text", "$.component[0].code.text", "string"),
    ("component_value_number", "$.component[0].valueQuantity.value", "double"),
    ("component_value_unit", "$.component[0].valueQuantity.unit", "string"),
    ("component_value_unit_code", "$.component[0].valueQuantity.code", "string"),
    ("component_value_unit_system", "$.component[0].valueQuantity.system", "string"),
    ("component_value_integer", "$.component[0].valueInteger", "bigint"),
    ("component_value_string", "$.component[0].valueString", "string"),
    ("component_value_code", "$.component[0].valueCodeableConcept.coding[0].code", "string"),
    ("component_value_code_name", "$.component[0].valueCodeableConcept.coding[0].display", "string"),
    ("component_value_code_system", "$.component[0].valueCodeableConcept.coding[0].system", "string"),
    ("component_value_code_text", "$.component[0].valueCodeableConcept.text", "string"),
    ("component_absent_code", "$.component[0].dataAbsentReason.coding[0].code", "string"),
    ("component_absent_name", "$.component[0].dataAbsentReason.coding[0].display", "string"),
    ("component_absent_system", "$.component[0].dataAbsentReason.coding[0].system", "string"),
    ("component_range_high", "$.component[0].referenceRange[0].high.value", "double"),
    ("component_range_high_unit", "$.component[0].referenceRange[0].high.unit", "string"),
    ("component_range_high_code", "$.component[0].referenceRange[0].high.code", "string"),
    ("component_range_high_system", "$.component[0].referenceRange[0].high.system", "string"),
    ("meta_profile", "$.meta.profile[0]", "string"),
    ("meta_security_code", "$.meta.security[0].code", "string"),
    ("meta_security_system", "$.meta.security[0].system", "string"),
    ("meta_tag_code", "$.meta.tag[0].code", "string"),
    ("meta_tag_name", "$.meta.tag[0].display", "string"),
    ("meta_tag_system", "$.meta.tag[0].system", "string"),
])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

register_columns("Observation", "silver.observation_component", "2026-12-31", [
    ("component_id", "$.id", "string"),
    ("observation_id", "$.parent_id", "string"),
    ("component_number", "$.item_number", "bigint"),
    ("component_code", "$.item.code.coding[0].code", "string"),
    ("component_name", "$.item.code.coding[0].display", "string"),
    ("component_system", "$.item.code.coding[0].system", "string"),
    ("component_text", "$.item.code.text", "string"),
    ("value_number", "$.item.valueQuantity.value", "double"),
    ("value_unit", "$.item.valueQuantity.unit", "string"),
    ("value_unit_code", "$.item.valueQuantity.code", "string"),
    ("value_unit_system", "$.item.valueQuantity.system", "string"),
    ("value_integer", "$.item.valueInteger", "bigint"),
    ("value_string", "$.item.valueString", "string"),
    ("value_code", "$.item.valueCodeableConcept.coding[0].code", "string"),
    ("value_code_name", "$.item.valueCodeableConcept.coding[0].display", "string"),
    ("value_code_system", "$.item.valueCodeableConcept.coding[0].system", "string"),
    ("value_code_text", "$.item.valueCodeableConcept.text", "string"),
    ("absent_code", "$.item.dataAbsentReason.coding[0].code", "string"),
    ("absent_name", "$.item.dataAbsentReason.coding[0].display", "string"),
    ("absent_system", "$.item.dataAbsentReason.coding[0].system", "string"),
    ("range_low", "$.item.referenceRange[0].low.value", "double"),
    ("range_high", "$.item.referenceRange[0].high.value", "double"),
    ("range_high_unit", "$.item.referenceRange[0].high.unit", "string"),
    ("range_high_code", "$.item.referenceRange[0].high.code", "string"),
    ("range_high_system", "$.item.referenceRange[0].high.system", "string"),
])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

gold_log_schema = pa.schema([
    ("gold_table", pa.string()),
    ("status", pa.string()),
    ("rows_from_silver", pa.int64()),
    ("total_in_gold", pa.int64()),
    ("new_columns", pa.string()),
    ("started_at", pa.timestamp("us", tz="UTC")),
    ("finished_at", pa.timestamp("us", tz="UTC")),
    ("error_message", pa.string()),
])

DeltaTable.create(f"{TABLES}/log/gold_log", schema=gold_log_schema,
                  mode="ignore", storage_options=storage_opts)
print("gold_log ready")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }
