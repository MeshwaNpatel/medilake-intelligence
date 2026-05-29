-- MediLake Intelligence Dashboard Queries
-- These queries use Gold tables created in Databricks.

-- =========================================================
-- 1. Executive KPI Cards
-- =========================================================

SELECT * 
FROM medilake.gold_hospital_kpis;


-- =========================================================
-- 2. Total Patients
-- =========================================================

SELECT COUNT(DISTINCT patient_id) AS total_patients
FROM medilake.gold_patient_summary;


-- =========================================================
-- 3. Total Encounters
-- =========================================================

SELECT SUM(encounter_count) AS total_encounters
FROM medilake.gold_patient_summary;


-- =========================================================
-- 4. Average Patient Age
-- =========================================================

SELECT ROUND(AVG(age), 2) AS average_patient_age
FROM medilake.gold_patient_summary;


-- =========================================================
-- 5. High Risk Patient Count
-- =========================================================

SELECT 
    risk_category,
    COUNT(*) AS patient_count
FROM medilake.gold_readmission_features
GROUP BY risk_category;


-- =========================================================
-- 6. Patient Gender Distribution
-- =========================================================

SELECT 
    gender,
    COUNT(*) AS patient_count
FROM medilake.gold_patient_summary
GROUP BY gender
ORDER BY patient_count DESC;


-- =========================================================
-- 7. Patient Race Distribution
-- =========================================================

SELECT 
    race,
    COUNT(*) AS patient_count
FROM medilake.gold_patient_summary
GROUP BY race
ORDER BY patient_count DESC;


-- =========================================================
-- 8. Patient Age Groups
-- =========================================================

SELECT
    CASE
        WHEN age < 18 THEN '0-17'
        WHEN age BETWEEN 18 AND 30 THEN '18-30'
        WHEN age BETWEEN 31 AND 45 THEN '31-45'
        WHEN age BETWEEN 46 AND 60 THEN '46-60'
        WHEN age BETWEEN 61 AND 75 THEN '61-75'
        ELSE '75+'
    END AS age_group,
    COUNT(*) AS patient_count
FROM medilake.gold_patient_summary
GROUP BY
    CASE
        WHEN age < 18 THEN '0-17'
        WHEN age BETWEEN 18 AND 30 THEN '18-30'
        WHEN age BETWEEN 31 AND 45 THEN '31-45'
        WHEN age BETWEEN 46 AND 60 THEN '46-60'
        WHEN age BETWEEN 61 AND 75 THEN '61-75'
        ELSE '75+'
    END
ORDER BY age_group;


-- =========================================================
-- 9. Top 10 Diseases
-- =========================================================

SELECT 
    condition_description,
    unique_patient_count
FROM medilake.gold_disease_summary
ORDER BY unique_patient_count DESC
LIMIT 10;


-- =========================================================
-- 10. Top 10 Medications
-- =========================================================

SELECT 
    medication_description,
    unique_patient_count
FROM medilake.gold_medication_summary
ORDER BY unique_patient_count DESC
LIMIT 10;


-- =========================================================
-- 11. Emergency Visit Distribution
-- =========================================================

SELECT
    CASE
        WHEN emergency_visit_count = 0 THEN 'No emergency visits'
        WHEN emergency_visit_count = 1 THEN '1 emergency visit'
        WHEN emergency_visit_count BETWEEN 2 AND 3 THEN '2-3 emergency visits'
        ELSE '4+ emergency visits'
    END AS emergency_visit_group,
    COUNT(*) AS patient_count
FROM medilake.gold_patient_summary
GROUP BY
    CASE
        WHEN emergency_visit_count = 0 THEN 'No emergency visits'
        WHEN emergency_visit_count = 1 THEN '1 emergency visit'
        WHEN emergency_visit_count BETWEEN 2 AND 3 THEN '2-3 emergency visits'
        ELSE '4+ emergency visits'
    END
ORDER BY patient_count DESC;


-- =========================================================
-- 12. Patients With Multiple Conditions
-- =========================================================

SELECT
    CASE
        WHEN condition_count = 0 THEN '0 conditions'
        WHEN condition_count BETWEEN 1 AND 2 THEN '1-2 conditions'
        WHEN condition_count BETWEEN 3 AND 5 THEN '3-5 conditions'
        ELSE '6+ conditions'
    END AS condition_group,
    COUNT(*) AS patient_count
FROM medilake.gold_patient_summary
GROUP BY
    CASE
        WHEN condition_count = 0 THEN '0 conditions'
        WHEN condition_count BETWEEN 1 AND 2 THEN '1-2 conditions'
        WHEN condition_count BETWEEN 3 AND 5 THEN '3-5 conditions'
        ELSE '6+ conditions'
    END
ORDER BY patient_count DESC;


-- =========================================================
-- 13. High Risk Patient List
-- =========================================================

SELECT
    patient_id,
    age,
    gender,
    race,
    encounter_count,
    emergency_visit_count,
    condition_count,
    medication_count,
    procedure_count,
    risk_category
FROM medilake.gold_readmission_features
WHERE risk_category = 'High Risk'
ORDER BY condition_count DESC, emergency_visit_count DESC
LIMIT 100;