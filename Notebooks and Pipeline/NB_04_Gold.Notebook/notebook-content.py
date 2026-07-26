# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "20d11804-817f-4462-ba68-92e502c3484d",
# META       "default_lakehouse_name": "Silver",
# META       "default_lakehouse_workspace_id": "b7e9d7c1-7d2c-4ed0-81bb-142957a544a4",
# META       "known_lakehouses": [
# META         {
# META           "id": "20d11804-817f-4462-ba68-92e502c3484d"
# META         }
# META       ]
# META     },
# META     "warehouse": {
# META       "default_warehouse": "68b1b97b-b2b2-a75d-43bc-b4e1de097626",
# META       "known_warehouses": [
# META         {
# META           "id": "68b1b97b-b2b2-a75d-43bc-b4e1de097626",
# META           "type": "Datawarehouse"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import Window

print("Libraries Loaded Successfully")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

SILVER_DB = "default"

PATIENT_TABLE = "silver_patient"
ENCOUNTER_TABLE = "silver_encounter"
OBSERVATION_TABLE = "silver_observation"
CONDITION_TABLE = "silver_condition"

print("Configuration Loaded")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

patient_df = spark.table(PATIENT_TABLE)

encounter_df = spark.table(ENCOUNTER_TABLE)

observation_df = spark.table(OBSERVATION_TABLE)

condition_df = spark.table(CONDITION_TABLE)

print("All Silver Tables Loaded Successfully")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

print(patient_df.count())
print(encounter_df.count())
print(observation_df.count())
print(condition_df.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

dim_patient = (

    patient_df

    .filter(col("is_current")==True)

    .select(

        col("id").alias("patient_key"),

        "gender",

        "birth_date",

        "active",

        "marital_status",

        col("meta.lastUpdated").alias("last_updated"),

        "effective_from"

    )

)

display(dim_patient.limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

dim_patient.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

fact_encounter = (

    encounter_df

    .filter(col("is_current")==True)

    .select(

        col("id").alias("encounter_key"),

        regexp_extract(
            col("subject.reference"),
            "Patient/(.*)",
            1
        ).alias("patient_key"),

        "status",

        col("class.code").alias("encounter_class"),

        col("class.display").alias("encounter_class_name"),

        col("period.start").alias("encounter_start"),

        col("period.end").alias("encounter_end"),

        col("service_provider.display").alias("hospital"),

        col("length.value").alias("length"),

        col("length.unit").alias("length_unit"),

        col("meta.lastUpdated").alias("last_updated")

    )

)

display(fact_encounter.limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

fact_encounter.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

condition_df.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import Row

kpi = [

    ("Total Patients",
     patient_df.filter(col("is_current")==True).count()),

    ("Total Encounters",
     encounter_df.filter(col("is_current")==True).count()),

    ("Total Observations",
     observation_df.filter(col("is_current")==True).count()),

    ("Total Conditions",
     condition_df.filter(col("is_current")==True).count())

]

fact_kpi_summary = spark.createDataFrame(
    kpi,
    ["kpi_name","kpi_value"]
)

display(fact_kpi_summary)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

fact_observation = (

    observation_df

    .filter(col("is_current") == True)

    .select(

        col("id").alias("observation_key"),

        regexp_extract(
            col("subject.reference"),
            "Patient/(.*)",
            1
        ).alias("patient_key"),

        regexp_extract(
            col("encounter.reference"),
            "Encounter/(.*)",
            1
        ).alias("encounter_key"),

        col("status"),

        col("code.text").alias("observation_name"),

        col("code.coding")[0]["code"].alias("observation_code"),

        col("code.coding")[0]["display"].alias("observation_display"),

        col("effective_date_time").alias("observation_date"),

        col("issued"),

        col("value_quantity.value").alias("numeric_value"),

        col("value_quantity.unit").alias("unit"),

        col("value_integer").alias("integer_value"),

        col("value_string").alias("string_value"),

        col("value_codeable_concept.text").alias("coded_value"),

        col("meta.lastUpdated").alias("last_updated")

    )

)

display(fact_observation.limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

fact_observation.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

fact_condition = (

    condition_df

    .filter(col("is_current") == True)

    .select(

        col("id").alias("condition_key"),

        regexp_extract(
            col("subject.reference"),
            "Patient/(.*)",
            1
        ).alias("patient_key"),

        regexp_extract(
            col("encounter.reference"),
            "Encounter/(.*)",
            1
        ).alias("encounter_key"),

        col("clinical_status.text").alias("clinical_status"),

        col("verification_status.text").alias("verification_status"),

        col("severity.text").alias("severity"),

        col("code.text").alias("condition_name"),

        col("code.coding")[0]["code"].alias("condition_code"),

        col("code.coding")[0]["display"].alias("condition_display"),

        col("recorded_date"),

        col("onset_date_time"),

        col("meta.lastUpdated").alias("last_updated")

    )

)

display(fact_condition.limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

fact_condition.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import *

# Collect all dates from fact tables
date_df = (

    fact_encounter.select(
        to_date("encounter_start").alias("date")
    )

    .union(

        fact_observation.select(
            to_date("observation_date").alias("date")
        )

    )

    .union(

        fact_condition.select(
            to_date("recorded_date").alias("date")
        )

    )

    .filter(col("date").isNotNull())

    .distinct()

)

dim_date = (

    date_df

    .withColumn("date_key", date_format("date","yyyyMMdd").cast("int"))

    .withColumn("year", year("date"))

    .withColumn("quarter", quarter("date"))

    .withColumn("month", month("date"))

    .withColumn("month_name", date_format("date","MMMM"))

    .withColumn("day", dayofmonth("date"))

    .withColumn("week", weekofyear("date"))

    .withColumn("day_name", date_format("date","EEEE"))

)

display(dim_date.limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

dim_date.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import Row

kpi_data = [

    Row(
        kpi_name="Total Patients",
        kpi_value=dim_patient.count()
    ),

    Row(
        kpi_name="Total Encounters",
        kpi_value=fact_encounter.count()
    ),

    Row(
        kpi_name="Total Observations",
        kpi_value=fact_observation.count()
    ),

    Row(
        kpi_name="Total Conditions",
        kpi_value=fact_condition.count()
    ),

    Row(
        kpi_name="Active Patients",
        kpi_value=dim_patient.filter(col("active")==True).count()
    )

]

fact_kpi_summary = spark.createDataFrame(kpi_data)

display(fact_kpi_summary)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

dim_patient.write \
    .mode("overwrite") \
    .saveAsTable("dim_patient")

fact_encounter.write \
    .mode("overwrite") \
    .saveAsTable("fact_encounter")

fact_observation.write \
    .mode("overwrite") \
    .saveAsTable("fact_observation")

fact_condition.write \
    .mode("overwrite") \
    .saveAsTable("fact_condition")

dim_date.write \
    .mode("overwrite") \
    .saveAsTable("dim_date")

fact_kpi_summary.write \
    .mode("overwrite") \
    .saveAsTable("fact_kpi_summary")

print("All Gold tables loaded successfully.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

gold_tables = [

    "dim_patient",

    "fact_encounter",

    "fact_observation",

    "fact_condition",

    "dim_date",

    "fact_kpi_summary"

]

for table in gold_tables:

    print("="*70)
    print(table)

    spark.sql(f"SELECT COUNT(*) AS Total_Records FROM {table}").show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
