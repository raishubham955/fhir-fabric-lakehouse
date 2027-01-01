# FHIR Healthcare Lakehouse on Microsoft Fabric

An incremental data pipeline that collects healthcare records from a public FHIR R4 API, cleans them through a medallion architecture, and prepares them for reporting.

**Personal project.** All data comes from public test servers and contains no real patients.

| | |
|---|---|
| **Platform** | Microsoft Fabric (Lakehouse, Notebooks, Data Pipelines) |
| **Languages** | Python, PySpark, SQL |
| **Storage** | Delta Lake, OneLake |
| **Data** | 4 FHIR resources, 136,666 records in Gold (31 Dec 2026) |

## Architecture

![Architecture](docs/architecture.svg)

| Layer | What it holds | How it is written |
|---|---|---|
| **Raw** | The API response, one JSON file per page | A new folder for every run |
| **Bronze** | Every record received, with the full JSON and metadata | Append |
| **Silver** | The newest batch: clean text, correct types, no duplicates | Overwrite |
| **Gold** | The current version of every record | Upsert (MERGE) |
| **Views** | One patient dimension, four fact views and a patient summary | T-SQL |

## How a run works

1. Read the watermark and ask the API only for records changed since then, with a 60-minute overlap.
2. Follow the `next` link page by page, and save each page as soon as it arrives.
3. Compare the saved records with the total reported by the API. If any are missing, the run fails.
4. Move the watermark only after a successful load.
5. Load complete runs into Bronze. The ingestion log decides which runs are complete.
6. Clean only the Bronze rows that Gold does not have yet.
7. Merge the result into Gold, then check Gold against Bronze.
8. Send a status email with the duration of each step and the data check results.

## Design decisions

| Decision | Reason |
|---|---|
| Watermark per resource instead of "last N days" | After several failed days, the next run catches up by itself |
| Watermark moves last | A failure can repeat data but never skip it |
| Settings and column definitions live in tables | A new resource or column is a new row, not new code |
| One shared utility notebook per layer | Each resource notebook only calls the orchestrator |
| Silver reads its bookmark from Gold | If Gold fails, the same rows are processed again |
| MERGE on source and key, newer records only | Running twice gives the same result, and old data never replaces new data |
| Child table for observation components | Blood pressure has two values in one record. Taking only the first loses data |
| Python notebook for the API step, PySpark for the rest | Calling an API is light work that does not need Spark |

## Error handling

| Problem | Response |
|---|---|
| Timeout, 429, 500, 502, 503, 504 | Up to 4 tries in total, with increasing waits |
| Other errors, such as 400 or 401 | Fail at once, because a retry will not help |
| Fewer records than expected | Fail the run and keep the watermark |
| Value with the wrong type | Log the record, column and value, then fail before writing |
| New field in the source | Register it as a string and add it to Silver and Gold |
| A load fails | Write the reason to the log table of that layer, send an email, mark the pipeline as failed |

## Data checks

After each load, the newest version of every record in Bronze is compared with Gold. The check looks for missing records, old versions and duplicates.

| Resource | Unique in Bronze | Rows in Gold | Missing in Gold |
|---|---|---|---|
| Patient | 953 | 953 | 0 |
| Encounter | 20,233 | 20,233 | 0 |
| Observation | 110,183 | 110,183 | 0 |
| Condition | 5,297 | 5,297 | 0 |

*Result on 31 December 2026. No encounter, condition or observation was without its patient.*

## Table relationships

```mermaid
erDiagram
    PATIENT ||--o{ ENCOUNTER : has
    PATIENT ||--o{ CONDITION : has
    PATIENT ||--o{ OBSERVATION : has
    ENCOUNTER ||--o{ CONDITION : records
    ENCOUNTER ||--o{ OBSERVATION : records
    OBSERVATION ||--o{ OBSERVATION_COMPONENT : contains

    PATIENT {
        string patient_id PK
        string gender
        date birth_date
    }
    ENCOUNTER {
        string encounter_id PK
        string patient_id FK
        timestamp start_at
    }
    CONDITION {
        string condition_id PK
        string patient_id FK
        string encounter_id FK
        string condition_name
    }
    OBSERVATION {
        string observation_id PK
        string patient_id FK
        string encounter_id FK
        double value_number
    }
    OBSERVATION_COMPONENT {
        string component_id PK
        string observation_id FK
        double value_number
    }
```

## Repository

```
├── README.md
├── docs/architecture.svg
├── sql/gold_views.sql          Reporting views
└── fabric/                     Synced from the Fabric workspace
    ├── Notebooks/
    │   ├── nb_setup_control            Creates control and log tables
    │   ├── nb_data_checks              Compares Bronze with Gold
    │   ├── Raw/nb_raw_fhir_ingest      API to Raw
    │   ├── Bronze/nb_bronze_fhir       Raw to Bronze
    │   ├── Silver/nb_silver_utils      Silver functions and orchestrator
    │   ├── Silver/nb_silver_<resource> Calls the orchestrator
    │   ├── Gold/nb_gold_utils          Gold functions and orchestrator
    │   └── Gold/nb_gold_<resource>     Calls the orchestrator
    ├── Pipeline/
    │   ├── pl_<resource>               Raw, Bronze, Silver, Gold, failure email
    │   └── pl_master                   Runs all resources, checks, status email
    └── lh_fhir.Lakehouse
```

## Run it yourself

1. Connect a Fabric workspace to a copy of this repository, using the folder `fabric`.
2. Attach the lakehouse `lh_fhir` to the notebooks.
3. Run `nb_setup_control` once. It creates the control and log tables and can be run again safely.
4. Create your own Outlook connection in the email activities.
5. Run `pl_master`.
6. Run `sql/gold_views.sql` in the SQL analytics endpoint of the lakehouse.

## Known limits

- The project was built against the SMART Health IT server, because the HAPI test server returned 504 errors during development. Both use FHIR R4, so the source is a setting.
- Records deleted at the source stay in Gold.
- For most lists, such as addresses, only the first item is loaded.
- If a column goes empty at the source, updated records lose the old value in Gold.
- If a new version of an observation has fewer components, the old extra component stays in Gold.
- An error before logging starts, such as a missing setting, appears in the notebook and the email but not in the log table.

## Next steps

- SCD Type 2 history for patients
- Test and production workspaces with a Fabric deployment pipeline
- Power BI report on the Gold views
