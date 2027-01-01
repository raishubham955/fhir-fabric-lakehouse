CREATE OR ALTER VIEW gold.vw_dim_patient AS
WITH base AS (
    SELECT *,
           COALESCE(CAST(deceased_at AS DATE), CAST(GETDATE() AS DATE)) AS age_date
    FROM gold.patient
),
aged AS (
    SELECT *,
           CASE WHEN birth_date <= age_date THEN
               DATEDIFF(YEAR, birth_date, age_date)
               - CASE WHEN DATEADD(YEAR, DATEDIFF(YEAR, birth_date, age_date), birth_date) > age_date
                      THEN 1 ELSE 0 END
           END AS age
    FROM base
)
SELECT patient_id,
       COALESCE(NULLIF(TRIM(CONCAT(given_name, ' ', family_name)), ''), 'Unknown') AS full_name,
       COALESCE(gender, 'unknown') AS gender,
       birth_date,
       age,
       CASE WHEN age IS NULL THEN 'Unknown'
            WHEN age < 18 THEN '0-17'
            WHEN age < 40 THEN '18-39'
            WHEN age < 65 THEN '40-64'
            ELSE '65+' END AS age_group,
       CASE WHEN deceased_at IS NULL THEN 'No' ELSE 'Yes' END AS is_deceased,
       deceased_at,
       COALESCE(marital_status_code, 'Unknown') AS marital_status,
       COALESCE(language_text, 'Unknown') AS language,
       COALESCE(city, 'Unknown') AS city,
       COALESCE(state, 'Unknown') AS state,
       COALESCE(country, 'Unknown') AS country,
       postal_code
FROM aged;
GO

CREATE OR ALTER VIEW gold.vw_fact_encounter AS
SELECT encounter_id,
       patient_id,
       practitioner_id,
       organization_id,
       CAST(start_at AS DATE) AS encounter_date,
       start_at,
       end_at,
       CASE WHEN end_at >= start_at THEN DATEDIFF(MINUTE, start_at, end_at) END AS duration_minutes,
       status,
       class_code,
       CASE class_code
            WHEN 'AMB'  THEN 'Outpatient'
            WHEN 'IMP'  THEN 'Inpatient'
            WHEN 'EMER' THEN 'Emergency'
            WHEN 'HH'   THEN 'Home health'
            WHEN 'VR'   THEN 'Virtual'
            ELSE COALESCE(class_code, 'Unknown') END AS visit_type,
       COALESCE(type_text, type_name, 'Unknown') AS visit_name,
       COALESCE(reason_name, reason_text) AS reason
FROM gold.encounter;
GO

CREATE OR ALTER VIEW gold.vw_fact_condition AS
SELECT condition_id,
       patient_id,
       encounter_id,
       code,
       code_system,
       COALESCE(condition_name, code_name, 'Unknown') AS condition_name,
       COALESCE(clinical_status, 'unknown') AS clinical_status,
       verification_status,
       CASE WHEN clinical_status IN ('active', 'recurrence', 'relapse')
            THEN 'Yes' ELSE 'No' END AS is_active,
       CAST(onset_at AS DATE) AS onset_date,
       CAST(ended_at AS DATE) AS end_date,
       CASE WHEN ended_at >= onset_at THEN DATEDIFF(DAY, onset_at, ended_at) END AS duration_days
FROM gold.[condition];
GO

CREATE OR ALTER VIEW gold.vw_fact_observation AS
SELECT observation_id,
       patient_id,
       encounter_id,
       CAST(COALESCE(observed_at, observed_start_at) AS DATE) AS observation_date,
       COALESCE(observed_at, observed_start_at) AS observed_at,
       status,
       COALESCE(category_code, 'Unknown') AS category,
       code,
       COALESCE(observation_name, code_name, 'Unknown') AS observation_name,
       value_number,
       value_unit,
       COALESCE(value_code_text, value_string) AS value_text
FROM gold.observation;
GO

CREATE OR ALTER VIEW gold.vw_fact_blood_pressure AS
SELECT o.observation_id,
       o.patient_id,
       o.encounter_id,
       CAST(o.observed_at AS DATE) AS observation_date,
       MAX(CASE WHEN c.component_code = '8480-6' THEN c.value_number END) AS systolic,
       MAX(CASE WHEN c.component_code = '8462-4' THEN c.value_number END) AS diastolic
FROM gold.observation AS o
JOIN gold.observation_component AS c
  ON c.source = o.source AND c.observation_id = o.observation_id
WHERE c.component_code IN ('8480-6', '8462-4')
GROUP BY o.observation_id, o.patient_id, o.encounter_id, CAST(o.observed_at AS DATE);
GO

CREATE OR ALTER VIEW gold.vw_patient_summary AS
WITH visits AS (
    SELECT patient_id, COUNT(*) AS total_visits, MAX(encounter_date) AS last_visit_date
    FROM gold.vw_fact_encounter
    GROUP BY patient_id
),
conditions AS (
    SELECT patient_id,
           COUNT(*) AS total_conditions,
           SUM(CASE WHEN is_active = 'Yes' THEN 1 ELSE 0 END) AS active_conditions
    FROM gold.vw_fact_condition
    GROUP BY patient_id
)
SELECT p.patient_id,
       p.full_name,
       p.gender,
       p.age_group,
       COALESCE(v.total_visits, 0) AS total_visits,
       v.last_visit_date,
       COALESCE(c.total_conditions, 0) AS total_conditions,
       COALESCE(c.active_conditions, 0) AS active_conditions
FROM gold.vw_dim_patient AS p
LEFT JOIN visits AS v ON v.patient_id = p.patient_id
LEFT JOIN conditions AS c ON c.patient_id = p.patient_id;
GO
