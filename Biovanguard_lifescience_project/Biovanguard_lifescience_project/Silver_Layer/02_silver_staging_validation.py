# Databricks notebook source
# Step 1: Create the Silver calendar staging table from the Bronze calendar table.
spark.sql("""
CREATE TABLE IF NOT EXISTS workspace.biovangaurd_silver.stg_calendar
AS
SELECT *
FROM workspace.biovangaurd_bronze.raw_calendar
""")

# Step 2: Display a confirmation message after executing the table creation statement.
print("Silver calendar staging table created successfully.")

# COMMAND ----------

# Step 3: Count the rows in the Silver calendar table to verify that it was created.
spark.sql("""
SELECT COUNT(*) AS row_count
FROM workspace.biovangaurd_silver.stg_calendar
""").show()

# COMMAND ----------

# Step 1: Copy the Bronze HCP data into the Silver staging table.
spark.sql("""
CREATE OR REPLACE TABLE workspace.biovangaurd_silver.stg_hcp
AS
SELECT *
FROM workspace.biovangaurd_bronze.raw_hcp
""")

# Step 2: Compare the row counts between the Bronze source and Silver target.
spark.sql("""
SELECT 'Bronze' AS layer, COUNT(*) AS row_count
FROM workspace.biovangaurd_bronze.raw_hcp

UNION ALL

SELECT 'Silver' AS layer, COUNT(*) AS row_count
FROM workspace.biovangaurd_silver.stg_hcp
""").show()

# COMMAND ----------

# Step 3: Display the Silver HCP table columns to identify the business key.
spark.sql("""
DESCRIBE TABLE workspace.biovangaurd_silver.stg_hcp
""").show(truncate=False)

# COMMAND ----------

# Step 4: Count records where the HCP business key is NULL in Bronze and Silver.
spark.sql("""
SELECT 'Bronze' AS layer,
       COUNT(*) AS total_rows,
       SUM(CASE WHEN npi_number IS NULL THEN 1 ELSE 0 END) AS null_key_count
FROM workspace.biovangaurd_bronze.raw_hcp

UNION ALL

SELECT 'Silver' AS layer,
       COUNT(*) AS total_rows,
       SUM(CASE WHEN npi_number IS NULL THEN 1 ELSE 0 END) AS null_key_count
FROM workspace.biovangaurd_silver.stg_hcp
""").show()

# COMMAND ----------

# Step 5: Check whether the Silver HCP table contains duplicate business keys.
spark.sql("""
SELECT npi_number, COUNT(*) AS record_count
FROM workspace.biovangaurd_silver.stg_hcp
GROUP BY npi_number
HAVING COUNT(*) > 1
""").show()

# COMMAND ----------

# Step 1: Create or refresh the Silver HCO staging table using Bronze data.
spark.sql("""
CREATE OR REPLACE TABLE workspace.biovangaurd_silver.stg_hco
AS
SELECT *
FROM workspace.biovangaurd_bronze.raw_hco
""")

# Step 2: Display a confirmation message after creating the Silver HCO table.
print("Silver HCO staging table created successfully.")

# COMMAND ----------

# Step 3: Compare Bronze and Silver row counts to validate the HCO data load.
spark.sql("""
SELECT 'Bronze' AS layer, COUNT(*) AS row_count
FROM workspace.biovangaurd_bronze.raw_hco

UNION ALL

SELECT 'Silver' AS layer, COUNT(*) AS row_count
FROM workspace.biovangaurd_silver.stg_hco
""").show()

# COMMAND ----------

# Step 4: Display the Silver HCO table columns to identify its business key.
spark.sql("""
DESCRIBE TABLE workspace.biovangaurd_silver.stg_hco
""").show(truncate=False)

# COMMAND ----------

# Step 5: Check for NULL facility IDs in the Bronze and Silver HCO tables.
spark.sql("""
SELECT 'Bronze' AS layer,
       COUNT(*) AS total_rows,
       SUM(CASE WHEN facility_id IS NULL THEN 1 ELSE 0 END) AS null_key_count
FROM workspace.biovangaurd_bronze.raw_hco

UNION ALL

SELECT 'Silver' AS layer,
       COUNT(*) AS total_rows,
       SUM(CASE WHEN facility_id IS NULL THEN 1 ELSE 0 END) AS null_key_count
FROM workspace.biovangaurd_silver.stg_hco
""").show()

# COMMAND ----------

# Step 6: Identify duplicate facility IDs in the Silver HCO table.
spark.sql("""
SELECT facility_id, COUNT(*) AS record_count
FROM workspace.biovangaurd_silver.stg_hco
GROUP BY facility_id
HAVING COUNT(*) > 1
""").show()

# COMMAND ----------

# Step 1: Create or refresh the Silver product staging table from Bronze.
spark.sql("""
CREATE OR REPLACE TABLE workspace.biovangaurd_silver.stg_product
AS
SELECT *
FROM workspace.biovangaurd_bronze.raw_product
""")

# Step 2: Display a confirmation message after creating the Silver product table.
print("Silver product staging table created successfully.")

# COMMAND ----------

# Step 3: Compare Bronze and Silver row counts to verify the product data load.
spark.sql("""
SELECT 'Bronze' AS layer, COUNT(*) AS row_count
FROM workspace.biovangaurd_bronze.raw_product

UNION ALL

SELECT 'Silver' AS layer, COUNT(*) AS row_count
FROM workspace.biovangaurd_silver.stg_product
""").show()

# COMMAND ----------

# Step 4: Display the Silver product table columns to identify the product business key.
spark.sql("""
DESCRIBE TABLE workspace.biovangaurd_silver.stg_product
""").show(truncate=False)

# COMMAND ----------

# Step 5: Check for NULL product keys in the Bronze and Silver tables.
spark.sql("""
SELECT 'Bronze' AS layer,
       COUNT(*) AS total_rows,
       SUM(CASE WHEN ndc_code IS NULL THEN 1 ELSE 0 END) AS null_key_count
FROM workspace.biovangaurd_bronze.raw_product

UNION ALL

SELECT 'Silver' AS layer,
       COUNT(*) AS total_rows,
       SUM(CASE WHEN ndc_code IS NULL THEN 1 ELSE 0 END) AS null_key_count
FROM workspace.biovangaurd_silver.stg_product
""").show()

# COMMAND ----------

# Step 6: Identify duplicate product keys in the Silver table.
spark.sql("""
SELECT ndc_code, COUNT(*) AS record_count
FROM workspace.biovangaurd_silver.stg_product
GROUP BY ndc_code
HAVING COUNT(*) > 1
""").show()

# COMMAND ----------

# DBTITLE 1,stg_sales_rep (merged, both versions)
# Step 1: Create the Silver sales rep staging table (both SCD2 versions) from the merged Bronze table.
spark.sql("""
CREATE OR REPLACE TABLE workspace.biovangaurd_silver.stg_sales_rep
AS
SELECT *
FROM workspace.biovangaurd_bronze.raw_sales_rep
""")

# Step 2: Display a confirmation message after creating the Silver table.
print("Silver sales representative staging table created successfully.")

# COMMAND ----------

# DBTITLE 1,stg_sales_rep row-count check (merged)
# Step 3: Compare Bronze and Silver row counts to validate the sales representative data load.
spark.sql("""
SELECT 'Bronze' AS layer, COUNT(*) AS row_count
FROM workspace.biovangaurd_bronze.raw_sales_rep

UNION ALL

SELECT 'Silver' AS layer, COUNT(*) AS row_count
FROM workspace.biovangaurd_silver.stg_sales_rep
""").show()

# COMMAND ----------

# Step 4: Display the Silver sales representative columns to identify the business key.
spark.sql("""
DESCRIBE TABLE workspace.biovangaurd_silver.stg_sales_rep
""").show(truncate=False)

# COMMAND ----------

# DBTITLE 1,stg_sales_rep null-key check (merged)
# Step 5: Check for missing sales representative IDs in Bronze and Silver.
spark.sql("""
SELECT 'Bronze' AS layer, COUNT(*) AS null_key_count
FROM workspace.biovangaurd_bronze.raw_sales_rep
WHERE rep_emp_id IS NULL

UNION ALL

SELECT 'Silver' AS layer, COUNT(*) AS null_key_count
FROM workspace.biovangaurd_silver.stg_sales_rep
WHERE rep_emp_id IS NULL
""").show()

# COMMAND ----------

# DBTITLE 1,stg_sales_rep version-aware duplicate check
# Step 6: Check for duplicate sales rep versions (same rep_emp_id + effective_date) in Silver.
spark.sql("""
SELECT
    rep_emp_id,
    COUNT(*) AS record_count
FROM workspace.biovangaurd_silver.stg_sales_rep
GROUP BY rep_emp_id, effective_date
HAVING COUNT(*) > 1
""").show()

# COMMAND ----------

# DBTITLE 1,stg_prescriptions (merged, both batches)
# Step 1: Create the merged Silver staging table for all prescription data (May 1 + May 16 batches).
spark.sql("""
CREATE OR REPLACE TABLE workspace.biovangaurd_silver.stg_prescriptions
AS
SELECT *
FROM workspace.biovangaurd_bronze.raw_prescriptions
""")

print("Merged prescription staging table created successfully.")

# COMMAND ----------

# DBTITLE 1,stg_prescriptions row-count check (merged)
# Step 2: Compare Bronze and Silver row counts for the merged prescription data.
spark.sql("""
SELECT 'Bronze' AS layer, COUNT(*) AS row_count
FROM workspace.biovangaurd_bronze.raw_prescriptions

UNION ALL

SELECT 'Silver' AS layer, COUNT(*) AS row_count
FROM workspace.biovangaurd_silver.stg_prescriptions
""").show()

# COMMAND ----------

# DBTITLE 1,stg_prescriptions schema check
# Step 3: Display the columns and data types of the merged prescription staging table.
spark.sql("""
DESCRIBE TABLE workspace.biovangaurd_silver.stg_prescriptions
""").show(truncate=False)

# COMMAND ----------

# DBTITLE 1,stg_prescriptions null-key check
# Step 4: Check for missing keys in the merged prescription data.
spark.sql("""
SELECT
    COUNT_IF(trx_date IS NULL) AS null_trx_date,
    COUNT_IF(npi_number IS NULL) AS null_npi_number,
    COUNT_IF(facility_id IS NULL) AS null_facility_id,
    COUNT_IF(ndc_code IS NULL) AS null_ndc_code,
    COUNT_IF(rep_emp_id IS NULL) AS null_rep_emp_id
FROM workspace.biovangaurd_silver.stg_prescriptions
""").show()

# COMMAND ----------

# DBTITLE 1,stg_prescriptions duplicate check
# Step 5: Check for duplicate business-key combinations in the merged prescription data.
spark.sql("""
SELECT
    trx_date,
    npi_number,
    facility_id,
    ndc_code,
    rep_emp_id,
    channel,
    COUNT(*) AS record_count
FROM workspace.biovangaurd_silver.stg_prescriptions
GROUP BY
    trx_date,
    npi_number,
    facility_id,
    ndc_code,
    rep_emp_id,
    channel
HAVING COUNT(*) > 1
""").show(truncate=False)

# COMMAND ----------

# DBTITLE 1,stg_prescriptions null-key check per batch
# Step 1: Validate all six business-key columns for NULL values per prescription batch.
spark.sql("""
SELECT
    CASE WHEN trx_date = DATE'2026-05-01' THEN 'May01' ELSE 'May16' END AS batch,
    COUNT_IF(trx_date IS NULL) AS null_trx_date,
    COUNT_IF(npi_number IS NULL) AS null_npi_number,
    COUNT_IF(facility_id IS NULL) AS null_facility_id,
    COUNT_IF(ndc_code IS NULL) AS null_ndc_code,
    COUNT_IF(rep_emp_id IS NULL) AS null_rep_emp_id,
    COUNT_IF(channel IS NULL) AS null_channel
FROM workspace.biovangaurd_silver.stg_prescriptions
GROUP BY CASE WHEN trx_date = DATE'2026-05-01' THEN 'May01' ELSE 'May16' END
""").show()

# COMMAND ----------

# DBTITLE 1,Bronze-vs-Silver row-count check (merged structure)
# Check 1: Compare record counts between Bronze source tables and Silver staging tables.
# Bronze and Silver now share the same merged one-table-per-entity structure.

tables = [
    ("raw_calendar", "stg_calendar", None),
    ("raw_hcp", "stg_hcp", None),
    ("raw_hco", "stg_hco", None),
    ("raw_product", "stg_product", None),
    ("raw_sales_rep", "stg_sales_rep", None),
    ("raw_prescriptions", "stg_prescriptions", None)
]

for source, target, source_filter in tables:
    bronze_source = spark.table(
        f"workspace.biovangaurd_bronze.{source}"
    )

    if source_filter:
        bronze_source = bronze_source.where(source_filter)

    source_count = bronze_source.count()

    target_count = spark.table(
        f"workspace.biovangaurd_silver.{target}"
    ).count()

    result = "PASS" if source_count == target_count else "FAIL"

    print(
        f"{result} | Source: {source} = {source_count} | "
        f"Target: {target} = {target_count}"
    )

# COMMAND ----------

# Check 2: Inspect the Silver calendar table columns to identify its business key.

spark.sql("""
DESCRIBE TABLE workspace.biovangaurd_silver.stg_calendar
""").show(truncate=False)

# COMMAND ----------

# Check 3: Validate that calendar dates are not NULL or duplicated.

spark.sql("""
SELECT
    COUNT_IF(calendar_date IS NULL) AS null_dates,
    COUNT(*) AS total_records,
    COUNT(DISTINCT calendar_date) AS distinct_dates
FROM workspace.biovangaurd_silver.stg_calendar
""").show()

# COMMAND ----------

# DBTITLE 1,Silver validation suite (merged structure)
# Silver Validation: Run remaining NULL, duplicate, distinct-key, RRC, CLC, and data-quality checks.

from pyspark.sql import functions as F

BRONZE = "workspace.biovangaurd_bronze"
SILVER = "workspace.biovangaurd_silver"

# Define the source-target mappings and their business keys.
table_checks = [
    ("raw_calendar", "stg_calendar", ["calendar_date"], None),
    ("raw_hcp", "stg_hcp", ["npi_number"], None),
    ("raw_hco", "stg_hco", ["facility_id"], None),
    ("raw_product", "stg_product", ["ndc_code"], None),
    ("raw_sales_rep", "stg_sales_rep", ["rep_emp_id", "effective_date"], None),
    (
        "raw_prescriptions",
        "stg_prescriptions",
        ["trx_date", "npi_number", "facility_id", "ndc_code", "rep_emp_id", "channel"],
        None
    )
]

# Check 1: NULL business keys, duplicate keys, and distinct business-key counts.
print("\n========== 1. BUSINESS-KEY VALIDATION ==========")

for source_name, target_name, keys, source_filter in table_checks:
    source = spark.table(f"{BRONZE}.{source_name}")
    if source_filter:
        source = source.where(source_filter)
    target = spark.table(f"{SILVER}.{target_name}")

    print(f"\nSource: {source_name} | Target: {target_name}")

    for layer_name, df in [("Bronze", source), ("Silver", target)]:
        null_condition = None

        for key in keys:
            condition = F.col(key).isNull()
            null_condition = condition if null_condition is None else null_condition | condition

        null_count = df.filter(null_condition).count()

        duplicate_count = (
            df.groupBy(*keys)
              .count()
              .filter(F.col("count") > 1)
              .count()
        )

        distinct_key_count = df.select(*keys).distinct().count()

        print(
            f"{layer_name}: NULL-key rows={null_count}, "
            f"duplicate key combinations={duplicate_count}, "
            f"distinct key combinations={distinct_key_count}"
        )


# Check 2: Column-Level Check (CLC).
# Compare source and target column names, data types, and column order.
print("\n========== 2. COLUMN-LEVEL CHECK ==========")

for source_name, target_name, keys, source_filter in table_checks:
    source_schema = [
        (field.name, field.dataType.simpleString())
        for field in spark.table(f"{BRONZE}.{source_name}").schema.fields
    ]

    target_schema = [
        (field.name, field.dataType.simpleString())
        for field in spark.table(f"{SILVER}.{target_name}").schema.fields
    ]

    result = "PASS" if source_schema == target_schema else "REVIEW"

    print(f"\n{result} | {source_name} -> {target_name}")

    if source_schema != target_schema:
        print("Bronze columns:", source_schema)
        print("Silver columns:", target_schema)


# Check 3: Random Record Check (RRC).
# Compare five deterministic sample records using business keys and shared columns.
# Ingestion metadata is included only when it exists in both tables.
print("\n========== 3. RANDOM RECORD CHECK ==========")

for source_name, target_name, keys, source_filter in table_checks:
    source = spark.table(f"{BRONZE}.{source_name}")
    if source_filter:
        source = source.where(source_filter)
    target = spark.table(f"{SILVER}.{target_name}")

    shared_columns = [
        column for column in source.columns
        if column in target.columns
    ]

    sample_source = (
        source.orderBy(*keys)
              .select(*shared_columns)
              .limit(5)
    )

    sample_target = (
        target.orderBy(*keys)
              .select(*shared_columns)
              .limit(5)
    )

    source_sample = [row.asDict(recursive=True) for row in sample_source.collect()]
    target_sample = [row.asDict(recursive=True) for row in sample_target.collect()]

    result = "PASS" if source_sample == target_sample else "REVIEW"

    print(f"{result} | {source_name} -> {target_name}")

    if result == "REVIEW":
        print("Bronze sample:", source_sample)
        print("Silver sample:", target_sample)


# Check 4: Prescription measure and rebate-range validation.
print("\n========== 4. PRESCRIPTION DATA-QUALITY CHECKS ==========")

for table_name in ["stg_prescriptions"]:
    df = spark.table(f"{SILVER}.{table_name}")

    result = df.agg(
        F.count("*").alias("total_records"),
        F.count_if(F.col("trx_count").isNull()).alias("null_trx_count"),
        F.count_if(F.col("nrx_count").isNull()).alias("null_nrx_count"),
        F.count_if(F.col("units_dispensed").isNull()).alias("null_units_dispensed"),
        F.count_if(F.col("rebate_pct").isNull()).alias("null_rebate_pct"),
        F.count_if(F.col("trx_count") < 0).alias("negative_trx_count"),
        F.count_if(F.col("nrx_count") < 0).alias("negative_nrx_count"),
        F.count_if(F.col("units_dispensed") < 0).alias("negative_units_dispensed"),
        F.count_if(
            (F.col("rebate_pct") < 0) | (F.col("rebate_pct") > 1)
        ).alias("rebate_outside_0_to_1")
    )

    print(f"\nTable: {table_name}")
    result.show(truncate=False)


# Check 5: Calendar date continuity.
# A continuous calendar should have one record for every date between its minimum and maximum.
print("\n========== 5. CALENDAR CONTINUITY CHECK ==========")

calendar = spark.table(f"{SILVER}.stg_calendar")

calendar_summary = calendar.agg(
    F.min("calendar_date").alias("min_date"),
    F.max("calendar_date").alias("max_date"),
    F.count("*").alias("total_records"),
    F.countDistinct("calendar_date").alias("distinct_dates")
)

calendar_summary.show(truncate=False)

calendar_range = calendar.agg(
    F.min("calendar_date").alias("min_date"),
    F.max("calendar_date").alias("max_date")
).first()

if calendar_range["min_date"] is not None:
    expected_days = (
        calendar_range["max_date"] - calendar_range["min_date"]
    ).days + 1

    actual_days = calendar.select("calendar_date").distinct().count()

    print(
        f"Expected calendar days={expected_days} | "
        f"Actual distinct dates={actual_days} | "
        f"Continuity={'PASS' if expected_days == actual_days else 'REVIEW'}"
    )

print("\n========== SILVER VALIDATION RUN COMPLETE ==========")

# COMMAND ----------

# Create a control table to track initial and incremental fact loads.

spark.sql("""
CREATE TABLE IF NOT EXISTS workspace.biovangaurd_silver.stg_load_control (
    load_id INT,
    table_name STRING,
    batch_name STRING,
    watermark_date DATE,
    rows_processed BIGINT,
    status STRING,
    load_started_at TIMESTAMP,
    load_completed_at TIMESTAMP
)
USING DELTA
""")

print("Load-control table created or already exists.")

# COMMAND ----------

# DBTITLE 1,May 1 batch registration (merged staging table)
# Register the May 1 batch once, using its actual maximum transaction date.

source_table = "workspace.biovangaurd_silver.stg_prescriptions"
control_table = "workspace.biovangaurd_silver.stg_load_control"

batch_exists = spark.sql(f"""
    SELECT COUNT(*) AS total
    FROM {control_table}
    WHERE table_name = 'fact_daily_commercial_sales'
      AND batch_name = 'MAY01_INITIAL'
      AND status = 'SUCCESS'
""").first()["total"]

if batch_exists == 0:
    spark.sql(f"""
        INSERT INTO {control_table}
        SELECT
            1,
            'fact_daily_commercial_sales',
            'MAY01_INITIAL',
            MAX(trx_date),
            COUNT(*),
            'SUCCESS',
            CURRENT_TIMESTAMP(),
            CURRENT_TIMESTAMP()
        FROM {source_table}
        WHERE trx_date = DATE'2026-05-01'
    """)

print("May 1 batch registration checked.")

# COMMAND ----------

# DBTITLE 1,Sales rep v1 vs delta preview (merged staging table)
# Compare original and delta sales rep versions from the merged staging table before implementing SCD Type 2.

spark.sql("""
SELECT
    old.rep_emp_id,
    old.rep_name AS old_rep_name,
    new.rep_name AS new_rep_name,
    old.territory_code AS old_territory,
    new.territory_code AS new_territory,
    old.region AS old_region,
    new.region AS new_region,
    old.role AS old_role,
    new.role AS new_role,
    old.effective_date AS old_effective_date,
    new.effective_date AS new_effective_date,
    CASE
        WHEN old.rep_emp_id IS NULL THEN 'NEW REPRESENTATIVE'
        WHEN old.territory_code <> new.territory_code
          OR old.region <> new.region
          OR old.role <> new.role
          OR old.rep_name <> new.rep_name
          OR old.effective_date <> new.effective_date
        THEN 'CHANGED'
        ELSE 'UNCHANGED'
    END AS change_status
FROM (
    SELECT * FROM workspace.biovangaurd_silver.stg_sales_rep
    WHERE effective_date = DATE'2026-01-01'
) old
FULL OUTER JOIN (
    SELECT * FROM workspace.biovangaurd_silver.stg_sales_rep
    WHERE effective_date = DATE'2026-05-15'
) new
    ON old.rep_emp_id = new.rep_emp_id
ORDER BY COALESCE(old.rep_emp_id, new.rep_emp_id)
""").show(100, truncate=False)

# COMMAND ----------

# Create the Gold schema for the dimensional model.

spark.sql("""
CREATE SCHEMA IF NOT EXISTS workspace.biovangaurd_gold
""")

print("Gold schema is ready.")

# COMMAND ----------

# Create the date dimension from the validated Silver calendar table.

spark.sql("""
CREATE OR REPLACE TABLE workspace.biovangaurd_gold.dim_date
USING DELTA
AS
SELECT
    CAST(date_format(calendar_date, 'yyyyMMdd') AS INT) AS date_key,
    calendar_date,
    day_of_week,
    day_name,
    month_number,
    month_name,
    quarter,
    year,
    is_weekend
FROM workspace.biovangaurd_silver.stg_calendar
""")

spark.sql("""
SELECT COUNT(*) AS total_records,
       COUNT(DISTINCT date_key) AS distinct_date_keys
FROM workspace.biovangaurd_gold.dim_date
""").show()

# COMMAND ----------

# Create a surrogate HCP key while preserving the source attributes.

spark.sql("""
CREATE OR REPLACE TABLE workspace.biovangaurd_gold.dim_hcp
USING DELTA
AS
SELECT
    ROW_NUMBER() OVER (ORDER BY npi_number) AS hcp_key,
    *
FROM workspace.biovangaurd_silver.stg_hcp
""")

spark.sql("""
SELECT COUNT(*) AS total_records,
       COUNT(DISTINCT npi_number) AS distinct_hcps
FROM workspace.biovangaurd_gold.dim_hcp
""").show()

# COMMAND ----------

# Create a surrogate HCO key while preserving the source attributes.

spark.sql("""
CREATE OR REPLACE TABLE workspace.biovangaurd_gold.dim_hco
USING DELTA
AS
SELECT
    ROW_NUMBER() OVER (ORDER BY facility_id) AS hco_key,
    *
FROM workspace.biovangaurd_silver.stg_hco
""")

spark.sql("""
SELECT COUNT(*) AS total_records,
       COUNT(DISTINCT facility_id) AS distinct_hcos
FROM workspace.biovangaurd_gold.dim_hco
""").show()

# COMMAND ----------

# Create a surrogate product key and preserve WAC price for revenue calculations.

spark.sql("""
CREATE OR REPLACE TABLE workspace.biovangaurd_gold.dim_product
USING DELTA
AS
SELECT
    ROW_NUMBER() OVER (ORDER BY ndc_code) AS product_key,
    *
FROM workspace.biovangaurd_silver.stg_product
""")

spark.sql("""
SELECT COUNT(*) AS total_records,
       COUNT(DISTINCT ndc_code) AS distinct_products
FROM workspace.biovangaurd_gold.dim_product
""").show()