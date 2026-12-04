# Databricks notebook source
# MAGIC %md
# MAGIC # Gold Layer - Static Dimensions
# MAGIC
# MAGIC Builds the four non-history dimensions (Dim_Date, Dim_HCP, Dim_HCO, Dim_Product) from validated Silver staging tables.
# MAGIC
# MAGIC Improvements over the first pass: `is_holiday` derived for Dim_Date (PDF requirement), `wac_price` cast to DECIMAL(12,2) for exact money math, and audit columns (_source_file, _ingested_at) kept out of the business-ready Gold layer.

# COMMAND ----------

# DBTITLE 1,Create Gold Schema
# Step 1: Create the Gold schema for the dimensional model.
spark.sql("""
CREATE SCHEMA IF NOT EXISTS workspace.biovangaurd_gold
""")

print("Gold schema is ready.")

# COMMAND ----------

# DBTITLE 1,Build Dim_Date with Is_Holiday
# Step 2: Create the date dimension with date_key (YYYYMMDD), the derived is_holiday
# attribute (PDF requirement), and clean business columns only.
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
    is_weekend,
    CASE
        WHEN calendar_date IN (
            DATE'2026-05-25',  -- Memorial Day
            DATE'2026-06-19',  -- Juneteenth
            DATE'2026-07-03'   -- Independence Day (observed, Jul 4 falls on Saturday)
        ) THEN 'Y'
        ELSE 'N'
    END AS is_holiday,
    current_timestamp() AS load_date
FROM workspace.biovangaurd_silver.stg_calendar
""")

spark.sql("""
SELECT COUNT(*) AS total_records,
       COUNT(DISTINCT date_key) AS distinct_date_keys,
       SUM(CASE WHEN is_holiday = 'Y' THEN 1 ELSE 0 END) AS holiday_count
FROM workspace.biovangaurd_gold.dim_date
""").show()

# COMMAND ----------

# DBTITLE 1,Build Dim_HCP
# Step 3: Create the HCP dimension with a surrogate key and business columns only
# (audit columns remain in Bronze/Silver).
spark.sql("""
CREATE OR REPLACE TABLE workspace.biovangaurd_gold.dim_hcp
USING DELTA
AS
SELECT
    ROW_NUMBER() OVER (ORDER BY npi_number) AS hcp_key,
    npi_number,
    first_name,
    last_name,
    specialty,
    state_license_number,
    current_timestamp() AS load_date
FROM workspace.biovangaurd_silver.stg_hcp
""")

spark.sql("""
SELECT COUNT(*) AS total_records,
       COUNT(DISTINCT npi_number) AS distinct_hcps,
       COUNT(DISTINCT hcp_key) AS distinct_keys
FROM workspace.biovangaurd_gold.dim_hcp
""").show()

# COMMAND ----------

# DBTITLE 1,Build Dim_HCO
# Step 4: Create the HCO dimension with a surrogate key and business columns only.
spark.sql("""
CREATE OR REPLACE TABLE workspace.biovangaurd_gold.dim_hco
USING DELTA
AS
SELECT
    ROW_NUMBER() OVER (ORDER BY facility_id) AS hco_key,
    facility_id,
    facility_name,
    facility_type,
    city,
    state,
    zip_code,
    current_timestamp() AS load_date
FROM workspace.biovangaurd_silver.stg_hco
""")

spark.sql("""
SELECT COUNT(*) AS total_records,
       COUNT(DISTINCT facility_id) AS distinct_hcos,
       COUNT(DISTINCT hco_key) AS distinct_keys
FROM workspace.biovangaurd_gold.dim_hco
""").show()

# COMMAND ----------

# DBTITLE 1,Build Dim_Product
# Step 5: Create the product dimension with a surrogate key and cast WAC price
# to DECIMAL(12,2) so revenue calculations are exact, not floating point.
spark.sql("""
CREATE OR REPLACE TABLE workspace.biovangaurd_gold.dim_product
USING DELTA
AS
SELECT
    ROW_NUMBER() OVER (ORDER BY ndc_code) AS product_key,
    ndc_code,
    brand_name,
    dosage_form,
    strength,
    therapeutic_class,
    CAST(wac_price AS DECIMAL(12,2)) AS wac_price,
    current_timestamp() AS load_date
FROM workspace.biovangaurd_silver.stg_product
""")

spark.sql("""
SELECT COUNT(*) AS total_records,
       COUNT(DISTINCT ndc_code) AS distinct_products,
       COUNT(DISTINCT product_key) AS distinct_keys,
       MIN(wac_price) AS min_wac,
       MAX(wac_price) AS max_wac
FROM workspace.biovangaurd_gold.dim_product
""").show()