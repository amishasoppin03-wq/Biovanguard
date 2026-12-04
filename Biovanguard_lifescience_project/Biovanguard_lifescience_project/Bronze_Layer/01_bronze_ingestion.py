# Databricks notebook source
# MAGIC %sql
# MAGIC SHOW VOLUMES IN workspace.default
# MAGIC

# COMMAND ----------

file_path = "/Volumes/workspace/default/biovangaurd_files/biovanguard_expanded_source_files 1/src_calendar.csv"

df = spark.read.option("header", True).option("inferSchema", True).csv(file_path)

display(df)

# COMMAND ----------

# DBTITLE 1,Bronze ingestion (merged raw_sales_rep + raw_prescriptions)
from pyspark.sql.functions import current_timestamp, col

# Correct source folder
source_path = "/Volumes/workspace/default/biovangaurd_files/biovanguard_expanded_source_files 1/"

# Bronze schema
bronze_schema = "workspace.biovangaurd_bronze"

# Single-file tables: one CSV -> one Bronze table
single_files = {
    "src_calendar.csv": "raw_calendar",
    "src_hcp.csv": "raw_hcp",
    "src_hco.csv": "raw_hco",
    "src_product.csv": "raw_product"
}

# Merged tables: multiple CSVs unioned into one Bronze table.
# _source_file keeps each row's provenance so Silver can still
# separate the batches (v1 vs delta, May 1 vs May 16).
merged_files = {
    "raw_sales_rep": ["src_sales_rep.csv", "src_sales_rep_delta.csv"],
    "raw_prescriptions": ["src_daily_prescriptions_may01.csv", "src_daily_prescriptions_may16.csv"]
}


def read_csv(file_name):
    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(source_path + file_name)
    )

    # Capture source file path using Unity Catalog-supported metadata
    return (
        df.withColumn("_source_file", col("_metadata.file_path"))
          .withColumn("_ingested_at", current_timestamp())
    )

# Check that every source file exists before loading
available_files = {
    item.name.rstrip("/")
    for item in dbutils.fs.ls(source_path)
}

required_files = set(single_files) | {
    file_name
    for file_list in merged_files.values()
    for file_name in file_list
}

missing_files = required_files - available_files

if missing_files:
    raise Exception(f"These source files were not found: {sorted(missing_files)}")

# Load single-file CSVs into Bronze Delta tables
for file_name, table_name in single_files.items():
    df = read_csv(file_name)

    (
        df.write
        .format("delta")
        .mode("overwrite")
        .saveAsTable(f"{bronze_schema}.{table_name}")
    )

    print(f"SUCCESS: {file_name} -> {bronze_schema}.{table_name}")

# Load merged tables (union of multiple source files into one Bronze table)
from functools import reduce
from pyspark.sql import DataFrame

for table_name, file_list in merged_files.items():
    merged_df = reduce(
        DataFrame.unionByName,
        [read_csv(file_name) for file_name in file_list]
    )

    (
        merged_df.write
        .format("delta")
        .mode("overwrite")
        .saveAsTable(f"{bronze_schema}.{table_name}")
    )

    print(f"SUCCESS: {' + '.join(file_list)} -> {bronze_schema}.{table_name}")

print("Bronze loading completed successfully.")

# COMMAND ----------

spark.sql("""
SHOW TABLES IN workspace.biovangaurd_bronze
""").show(truncate=False)

# COMMAND ----------

# DBTITLE 1,Bronze row counts (6-table structure)
tables = [
    "raw_calendar",
    "raw_hcp",
    "raw_hco",
    "raw_product",
    "raw_sales_rep",
    "raw_prescriptions"
]

for table in tables:
    count = spark.table(
        f"workspace.biovangaurd_bronze.{table}"
    ).count()

    print(f"{table}: {count} rows")
