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


RESOURCES = [
    "Patient",
    "Encounter",
    "Observation",
    "Condition"
]


BRONZE_CATALOG = "Bronze"
BRONZE_SCHEMA = "dbo"

SILVER_PREFIX = "silver_"

print("=" * 70)
print("Silver Notebook Configuration Loaded Successfully")
print("=" * 70)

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

    # Refresh metadata
    spark.catalog.refreshTable(table_name)

    # Read latest Bronze table
    df = spark.read.table(table_name)

    print(f"Records Read : {df.count()}")

    return df

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def latest_records(df):

    print("=" * 80)
    print("Keeping Latest Record for Each ID")
    print("=" * 80)

    window_spec = (
        Window
        .partitionBy("id")
        .orderBy(
            col("extraction_timestamp").desc(),
            col("load_date").desc()
        )
    )

    latest_df = (
        df
        .withColumn(
            "row_num",
            row_number().over(window_spec)
        )
        .filter(col("row_num") == 1)
        .drop("row_num")
    )

    print(f"Latest Records : {latest_df.count()}")

    return latest_df

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def clean_dataframe(df):

    print("=" * 80)
    print("Cleaning Data")
    print("=" * 80)

    initial_count = df.count()

    # Remove records with NULL business key
    df = df.filter(col("id").isNotNull())

    # Remove duplicate IDs
    df = df.dropDuplicates(["id"])

    # Trim all string columns
    for field in df.schema.fields:

        if isinstance(field.dataType, StringType):

            df = df.withColumn(
                field.name,
                trim(col(field.name))
            )

    # Replace blank strings with NULL
    for field in df.schema.fields:

        if isinstance(field.dataType, StringType):

            df = df.withColumn(
                field.name,
                when(
                    col(field.name) == "",
                    None
                ).otherwise(col(field.name))
            )

    final_count = df.count()

    print(f"Records Before Cleaning : {initial_count}")
    print(f"Records After Cleaning  : {final_count}")

    return df

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import re

def camel_to_snake(name):

    # Convert camelCase to snake_case
    name = re.sub(r'(.)([A-Z][a-z]+)', r'\1_\2', name)
    name = re.sub(r'([a-z0-9])([A-Z])', r'\1_\2', name)

    return name.lower()


def standardize_columns(df):

    print("=" * 80)
    print("Standardizing Column Names")
    print("=" * 80)

    for column in df.columns:

        new_column = camel_to_snake(column)

        if column != new_column:

            df = df.withColumnRenamed(column, new_column)

    print("Column Standardization Completed")

    return df

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************



from pyspark.sql.types import StructType, ArrayType, MapType

def add_record_hash(df):

    print("=" * 80)
    print("Generating Record Hash")
    print("=" * 80)

    audit_columns = [

        "extraction_timestamp",
        "load_date",
        "api_url_or_params",
        "resource_name",
        "source_file"

    ]

    hash_columns = []

    for field in df.schema.fields:

        if field.name in audit_columns:
            continue

        # Convert complex columns to JSON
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

        sha2(

            concat_ws("||", *hash_columns),

            256

        )

    )

    print("Record Hash Generated Successfully")

    return df

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def add_scd_columns(df):

    print("=" * 80)
    print("Adding SCD Type 2 Columns")
    print("=" * 80)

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

    print(f"Loading : {table_name}")


    if not spark.catalog.tableExists(table_name):

        print("Creating Silver Table...")

        (
            df.write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(table_name)
        )

        print("Initial Load Completed")

        return

    spark.catalog.refreshTable(table_name)

    delta_table = DeltaTable.forName(spark, table_name)

    silver_df = (
        spark.read.table(table_name)
        .filter(col("is_current") == True)
    )


    changed_df = (

        df.alias("s")

        .join(
            silver_df.alias("t"),
            "id"
        )

        .filter(
            col("s.record_hash") != col("t.record_hash")
        )

        .select("s.*")

    )


    new_df = (

        df.alias("s")

        .join(
            silver_df.alias("t"),
            "id",
            "left_anti"
        )

    )

    (

        delta_table.alias("t")

        .merge(

            changed_df.alias("s"),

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

    final_df = changed_df.unionByName(

        new_df,

        allowMissingColumns=True

    )

    (

        final_df.write

        .format("delta")

        .mode("append")

        .option("mergeSchema", "true")

        .saveAsTable(table_name)

    )

    spark.catalog.refreshTable(table_name)

    print(f"{table_name} Loaded Successfully")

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
    print("=" * 100)
    print(f"Processing Resource : {resource}")
    print("=" * 100)

    # Read Bronze
    df = read_bronze(resource)

    # Latest Incremental Records
    df = latest_records(df)

    # Data Cleaning
    df = clean_dataframe(df)

    # Standardize Columns
    df = standardize_columns(df)

    # Generate Record Hash
    df = add_record_hash(df)

    # Add SCD Columns
    df = add_scd_columns(df)

    # Merge to Silver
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
