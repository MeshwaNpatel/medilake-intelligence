# Databricks notebook source
# MAGIC %md
# MAGIC # 02 Silver Transformation
# MAGIC
# MAGIC This notebook cleans raw Bronze healthcare tables and creates standardized Silver Delta tables.
# MAGIC
# MAGIC Bronze tables are raw data.
# MAGIC Silver tables are cleaned, renamed, deduplicated, and analysis-ready.

# COMMAND ----------

# MAGIC %sql
# MAGIC USE medilake;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Check Bronze table schemas

# COMMAND ----------

tables = [
    "bronze_patients",
    "bronze_encounters",
    "bronze_conditions",
    "bronze_medications",
    "bronze_observations",
    "bronze_procedures"
]

for table in tables:
    print(f"\n===== {table} =====")
    spark.table(f"medilake.{table}").printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Import required PySpark functions

# COMMAND ----------

from pyspark.sql.functions import (
    col,
    to_date,
    current_date,
    floor,
    datediff,
    trim,
    lower,
    upper,
    when
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Create Silver Patients Table

# COMMAND ----------

patients = spark.table("medilake.bronze_patients")

silver_patients = (
    patients
    .select(
        col("Id").alias("patient_id"),
        to_date(col("BIRTHDATE")).alias("birth_date"),
        to_date(col("DEATHDATE")).alias("death_date"),
        upper(trim(col("GENDER"))).alias("gender"),
        lower(trim(col("RACE"))).alias("race"),
        lower(trim(col("ETHNICITY"))).alias("ethnicity"),
        trim(col("FIRST")).alias("first_name"),
        trim(col("LAST")).alias("last_name"),
        trim(col("CITY")).alias("city"),
        trim(col("STATE")).alias("state")
    )
    .dropDuplicates(["patient_id"])
    .withColumn(
        "age",
        floor(datediff(current_date(), col("birth_date")) / 365.25)
    )
    .withColumn(
        "is_deceased",
        when(col("death_date").isNotNull(), True).otherwise(False)
    )
)

(
    silver_patients.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", True)
    .saveAsTable("medilake.silver_patients")
)

display(silver_patients.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Create Silver Encounters Table

# COMMAND ----------

encounters = spark.table("medilake.bronze_encounters")

silver_encounters = (
    encounters
    .select(
        col("Id").alias("encounter_id"),
        to_date(col("START")).alias("encounter_start_date"),
        to_date(col("STOP")).alias("encounter_end_date"),
        col("PATIENT").alias("patient_id"),
        col("ORGANIZATION").alias("organization_id"),
        col("PROVIDER").alias("provider_id"),
        col("ENCOUNTERCLASS").alias("encounter_class"),
        col("CODE").alias("encounter_code"),
        trim(col("DESCRIPTION")).alias("encounter_description"),
        col("REASONCODE").alias("reason_code"),
        trim(col("REASONDESCRIPTION")).alias("reason_description")
    )
    .dropDuplicates(["encounter_id"])
    .withColumn(
        "encounter_duration_days",
        datediff(col("encounter_end_date"), col("encounter_start_date"))
    )
)

(
    silver_encounters.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", True)
    .saveAsTable("medilake.silver_encounters")
)

display(silver_encounters.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Create Silver Conditions Table

# COMMAND ----------

conditions = spark.table("medilake.bronze_conditions")

silver_conditions = (
    conditions
    .select(
        to_date(col("START")).alias("condition_start_date"),
        to_date(col("STOP")).alias("condition_end_date"),
        col("PATIENT").alias("patient_id"),
        col("ENCOUNTER").alias("encounter_id"),
        col("CODE").alias("condition_code"),
        trim(col("DESCRIPTION")).alias("condition_description")
    )
    .dropDuplicates()
    .withColumn(
        "is_active_condition",
        when(col("condition_end_date").isNull(), True).otherwise(False)
    )
)

(
    silver_conditions.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", True)
    .saveAsTable("medilake.silver_conditions")
)

display(silver_conditions.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Create Silver Medications Table

# COMMAND ----------

medications = spark.table("medilake.bronze_medications")

silver_medications = (
    medications
    .select(
        to_date(col("START")).alias("medication_start_date"),
        to_date(col("STOP")).alias("medication_end_date"),
        col("PATIENT").alias("patient_id"),
        col("ENCOUNTER").alias("encounter_id"),
        col("CODE").alias("medication_code"),
        trim(col("DESCRIPTION")).alias("medication_description"),
        col("REASONCODE").alias("reason_code"),
        trim(col("REASONDESCRIPTION")).alias("reason_description")
    )
    .dropDuplicates()
    .withColumn(
        "is_active_medication",
        when(col("medication_end_date").isNull(), True).otherwise(False)
    )
)

(
    silver_medications.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", True)
    .saveAsTable("medilake.silver_medications")
)

display(silver_medications.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Create Silver Observations Table

# COMMAND ----------

observations = spark.table("medilake.bronze_observations")

silver_observations = (
    observations
    .select(
        to_date(col("DATE")).alias("observation_date"),
        col("PATIENT").alias("patient_id"),
        col("ENCOUNTER").alias("encounter_id"),
        col("CODE").alias("observation_code"),
        trim(col("DESCRIPTION")).alias("observation_description"),
        col("VALUE").alias("observation_value"),
        col("UNITS").alias("observation_units"),
        col("TYPE").alias("observation_type")
    )
    .dropDuplicates()
)

(
    silver_observations.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", True)
    .saveAsTable("medilake.silver_observations")
)

display(silver_observations.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Create Silver Procedures Table
# MAGIC
# MAGIC In this dataset, procedures uses START and STOP columns instead of DATE.

# COMMAND ----------

procedures = spark.table("medilake.bronze_procedures")

silver_procedures = (
    procedures
    .select(
        to_date(col("START")).alias("procedure_start_date"),
        to_date(col("STOP")).alias("procedure_end_date"),
        col("PATIENT").alias("patient_id"),
        col("ENCOUNTER").alias("encounter_id"),
        col("CODE").alias("procedure_code"),
        trim(col("DESCRIPTION")).alias("procedure_description"),
        col("REASONCODE").alias("reason_code"),
        trim(col("REASONDESCRIPTION")).alias("reason_description")
    )
    .dropDuplicates()
)

(
    silver_procedures.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", True)
    .saveAsTable("medilake.silver_procedures")
)

display(silver_procedures.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Verify Silver Tables

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN medilake;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM medilake.silver_patients LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM medilake.silver_encounters LIMIT 10;