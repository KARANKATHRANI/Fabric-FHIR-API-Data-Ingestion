# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "875f1a2f-e7fc-4710-a356-0c53de3f78fa",
# META       "default_lakehouse_name": "Bronze",
# META       "default_lakehouse_workspace_id": "b7e9d7c1-7d2c-4ed0-81bb-142957a544a4",
# META       "known_lakehouses": [
# META         {
# META           "id": "875f1a2f-e7fc-4710-a356-0c53de3f78fa"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

from pyspark.sql import functions as F
from pyspark.sql.functions import (
    current_timestamp,
    current_date,
    input_file_name,
    explode,
    lit
)

RAW_FOLDER = "Files/Raw"

RESOURCES = [
    "Patient",
    "Encounter",
    "Observation",
    "Condition"
]

BASE_URL = "https://hapi.fhir.org/baseR4"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def read_raw(resource):

    path = f"{RAW_FOLDER}/{resource}/*.json"

    print(f"Reading : {path}")

    df = (
        spark.read
        .option("multiLine", True)
        .json(path)
    )

    return df

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def flatten_bundle(df):

    return (
        df
        .select(explode("entry").alias("entry"))
        .select("entry.resource.*")
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def add_metadata(df, resource):

    return (
        df
        .withColumn("extraction_timestamp", current_timestamp())
        .withColumn("load_date", current_date())
        .withColumn("api_url_or_params", lit(f"{BASE_URL}/{resource}"))
        .withColumn("resource_name", lit(resource))
        .withColumn("source_file", input_file_name())
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def validate_dataframe(df, resource):

    print("="*70)
    print(resource)
    print("="*70)

    print("Record Count :", df.count())

    df.printSchema()

    display(df.limit(5))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def remove_duplicates(df):

    return df.dropDuplicates(["id"])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def write_bronze(df, resource):

    table_name = f"bronze_{resource.lower()}"

    print(f"Loading {table_name}")

    if not spark.catalog.tableExists(table_name):

        print("Creating Bronze Table...")

        (
            df.write
            .format("delta")
            .mode("overwrite")
            .saveAsTable(table_name)
        )

        print("Bronze Table Created")

    else:

        print("Appending New Records...")

        (
            df.write
            .format("delta")
            .mode("append")
            .option("mergeSchema", "true")
            .saveAsTable(table_name)
        )

        print("Append Completed")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def process_resource(resource):

    print("="*80)
    print(f"Processing {resource}")
    print("="*80)

    df = read_raw(resource)

    df = flatten_bundle(df)

    df = remove_duplicates(df)

    df = add_metadata(df, resource)

    validate_dataframe(df, resource)

    write_bronze(df, resource)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

for resource in RESOURCES:

    process_resource(resource)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

for resource in RESOURCES:

    table = f"bronze_{resource.lower()}"

    print("="*60)
    print(table)

    spark.sql(f"SELECT COUNT(*) FROM {table}").show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.table("bronze_patient").printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(

    spark.table("bronze_patient")

)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.table("bronze_patient").select(

    "id",

    "resource_name",
    "load_date",
    "api_url_or_params",
    "extraction_timestamp",
    "source_file"

).show(10,False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
