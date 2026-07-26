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
# META         },
# META         {
# META           "id": "875f1a2f-e7fc-4710-a356-0c53de3f78fa"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

from pyspark.sql import functions as F
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import Window

from delta.tables import DeltaTable
import re

# ======================================================
# Resources
# ======================================================

RESOURCES = [
    "Patient",
    "Encounter",
    "Observation",
    "Condition"
]

# ======================================================
# Bronze Configuration
# ======================================================

BRONZE_CATALOG = "Bronze"
BRONZE_SCHEMA = "dbo"

# ======================================================
# Silver Configuration
# ======================================================

SILVER_PREFIX = "silver_"

print("Configuration Loaded Successfully")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def read_bronze(resource):

    table_name = f"{BRONZE_CATALOG}.{BRONZE_SCHEMA}.bronze_{resource.lower()}"

    print("=" * 80)
    print(f"Reading Bronze Table : {table_name}")
    print("=" * 80)

    df = spark.read.table(table_name)

    print(f"Records Read : {df.count()}")

    return df

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.window import Window

def latest_records(df):

    window_spec = (
        Window
        .partitionBy("id")
        .orderBy(col("extraction_timestamp").desc())
    )

    df = (
        df
        .withColumn(
            "rn",
            row_number().over(window_spec)
        )
        .filter(col("rn") == 1)
        .drop("rn")
    )

    return df

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def clean_dataframe(df):

    # Remove null IDs
    df = df.filter(col("id").isNotNull())

    # Remove duplicate IDs
    df = df.dropDuplicates(["id"])

    for field in df.schema.fields:

        if isinstance(field.dataType, StringType):

            df = df.withColumn(
                field.name,
                when(
                    trim(col(field.name)) == "",
                    None
                ).otherwise(
                    trim(col(field.name))
                )
            )

    return df

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import re

def camel_to_snake(name):

    s1 = re.sub(r'(.)([A-Z][a-z]+)', r'\1_\2', name)

    return re.sub(r'([a-z0-9])([A-Z])', r'\1_\2', s1).lower()


def standardize_columns(df):

    for column in df.columns:

        new_name = camel_to_snake(column)

        if column != new_name:

            df = df.withColumnRenamed(column, new_name)

    return df

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.types import StructType, ArrayType, MapType

def add_record_hash(df):

    exclude_columns = [
        "extraction_timestamp",
        "load_date",
        "api_url_or_params",
        "resource_name",
        "source_file"
    ]

    hash_columns = []

    for field in df.schema.fields:

        if field.name in exclude_columns:
            continue

        if isinstance(field.dataType, (StructType, ArrayType, MapType)):

            hash_columns.append(
                to_json(col(field.name))
            )

        else:

            hash_columns.append(
                col(field.name).cast("string")
            )

    df = df.withColumn(
        "record_hash",
        sha2(concat_ws("||", *hash_columns), 256)
    )

    return df

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def add_scd_columns(df):

    return (

        df

        .withColumn(
            "effective_from",
            current_timestamp()
        )

        .withColumn(
            "effective_to",
            lit(None).cast("timestamp")
        )

        .withColumn(
            "is_current",
            lit(True)
        )

        .withColumn(
            "created_timestamp",
            current_timestamp()
        )

        .withColumn(
            "updated_timestamp",
            current_timestamp()
        )

    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from delta.tables import DeltaTable

def merge_to_silver(df, resource):

    table_name = f"{SILVER_PREFIX}{resource.lower()}"

    print("="*80)
    print(f"Loading {table_name}")
    print("="*80)

    #-------------------------------------------------------
    # Create table if not exists
    #-------------------------------------------------------

    if not spark.catalog.tableExists(table_name):

        print("Silver table does not exist.")
        print("Creating Silver Table...")

        (
            df.write
            .format("delta")
            .mode("overwrite")
            .option("mergeSchema", "true")
            .saveAsTable(table_name)
        )

        print(f"{table_name} created successfully.")

        return

    #-------------------------------------------------------
    # Existing Silver Table
    #-------------------------------------------------------

    silver = DeltaTable.forName(spark, table_name)

    silver_df = spark.table(table_name)

    #-------------------------------------------------------
    # Automatically evolve schema
    #-------------------------------------------------------

    (
        df.limit(0)
        .write
        .format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .saveAsTable(table_name)
    )

    silver_current = (
        silver_df
        .filter(col("is_current") == True)
    )

    #-------------------------------------------------------
    # Changed Records
    #-------------------------------------------------------

    changed_records = (

        df.alias("s")

        .join(
            silver_current.alias("t"),
            "id"
        )

        .filter(
            col("s.record_hash") != col("t.record_hash")
        )

        .select("s.*")

    )

    #-------------------------------------------------------
    # New Records
    #-------------------------------------------------------

    new_records = (

        df.alias("s")

        .join(
            silver_current.alias("t"),
            "id",
            "left_anti"
        )

    )

    #-------------------------------------------------------
    # Expire Current Records
    #-------------------------------------------------------

    (
        silver.alias("t")

        .merge(

            changed_records.alias("s"),

            "t.id = s.id AND t.is_current = true"

        )

        .whenMatchedUpdate(

            set={

                "effective_to": "current_timestamp()",

                "updated_timestamp": "current_timestamp()",

                "is_current": "false"

            }

        )

        .execute()

    )

    #-------------------------------------------------------
    # Insert New Versions
    #-------------------------------------------------------

    final_df = changed_records.unionByName(
        new_records,
        allowMissingColumns=True
    )

    (
        final_df.write
        .format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .saveAsTable(table_name)
    )

    print(f"{table_name} Incremental Load Completed")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# process_resource(resource)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def process_resource(resource):

    print("\n")
    print("="*100)
    print(f"Processing : {resource}")
    print("="*100)

    # Read Bronze
    df = read_bronze(resource)

    # Keep latest record only
    df = latest_records(df)

    # Clean Data
    df = clean_dataframe(df)

    # Standardize Column Names
    df = standardize_columns(df)

    # Record Hash
    df = add_record_hash(df)

    # SCD Columns
    df = add_scd_columns(df)

    # Load into Silver
    merge_to_silver(df, resource)

    print(f"{resource} Completed Successfully")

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

    table = f"silver_{resource.lower()}"

    print("="*80)
    print(table)
    print("="*80)

    spark.sql(f"""
        SELECT

            COUNT(*) AS Total_Records,

            SUM(CASE WHEN is_current = true THEN 1 ELSE 0 END) AS Current_Records,

            SUM(CASE WHEN is_current = false THEN 1 ELSE 0 END) AS History_Records

        FROM {table}
    """).show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(
    spark.table("silver_patient")
    .orderBy(col("updated_timestamp").desc())
    .limit(10)
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("""
SELECT
    id,
    COUNT(*) AS versions
FROM silver_patient
GROUP BY id
HAVING COUNT(*) > 1
""").show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("""
SELECT
    COUNT(*) AS Current_Records
FROM silver_patient
WHERE is_current = true
""").show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
