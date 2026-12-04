# Databricks notebook source
# DBTITLE 1,Create initial Sales Rep dimension (v1 filter, idempotent)
# Step 2: Create the initial Sales Rep dimension using the original (v1) version
# from the merged staging table.

spark.sql("""
CREATE TABLE IF NOT EXISTS workspace.biovangaurd_gold.dim_sales_rep
USING DELTA
AS
SELECT
    ROW_NUMBER() OVER (ORDER BY rep_emp_id) AS rep_key,
    rep_emp_id,
    rep_name,
    territory_code,
    region,
    role,
    effective_date AS effective_start_date,
    DATE '9999-12-31' AS effective_end_date,
    'Y' AS is_current_flag,
    current_timestamp() AS load_date
FROM workspace.biovangaurd_silver.stg_sales_rep
WHERE effective_date = DATE'2026-01-01'
""")

print("Initial Sales Rep dimension created successfully.")

# Backfill load_date if this dimension was created before the column existed
# (rerun-safe: skips when the CREATE above already produced it).
if "load_date" not in spark.table(
    "workspace.biovangaurd_gold.dim_sales_rep"
).columns:
    spark.sql("""
    ALTER TABLE workspace.biovangaurd_gold.dim_sales_rep
    ADD COLUMN load_date TIMESTAMP
    """)
    spark.sql("""
    UPDATE workspace.biovangaurd_gold.dim_sales_rep
    SET load_date = current_timestamp()
    """)
    print("load_date backfilled into the existing dim_sales_rep.")

# Verify the initial record count.
spark.sql("""
SELECT
    COUNT(*) AS total_records,
    COUNT(DISTINCT rep_emp_id) AS distinct_representatives,
    SUM(CASE WHEN is_current_flag = 'Y' THEN 1 ELSE 0 END) AS current_records
FROM workspace.biovangaurd_gold.dim_sales_rep
""").show()

# COMMAND ----------

# DBTITLE 1,Expire old versions (delta from merged staging table)
# Step 4: Expire old versions for representatives whose attributes changed.

spark.sql("""
MERGE INTO workspace.biovangaurd_gold.dim_sales_rep AS target
USING (
    SELECT * FROM workspace.biovangaurd_silver.stg_sales_rep
    WHERE effective_date = DATE'2026-05-15'
) AS source
ON target.rep_emp_id = source.rep_emp_id
AND target.is_current_flag = 'Y'

WHEN MATCHED AND (
       NOT (target.rep_name <=> source.rep_name)
    OR NOT (target.territory_code <=> source.territory_code)
    OR NOT (target.region <=> source.region)
    OR NOT (target.role <=> source.role)
    OR NOT (target.effective_start_date <=> source.effective_date)
)
THEN UPDATE SET
    target.effective_end_date = DATE_SUB(source.effective_date, 1),
    target.is_current_flag = 'N'
""")

print("Old Sales Rep versions expired.")

# COMMAND ----------

# DBTITLE 1,Build new Sales Rep versions (delta from merged staging table)
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# Read the updated Sales Rep records from Silver.
source_df = (
    spark.table("workspace.biovangaurd_silver.stg_sales_rep")
    .where(F.col("effective_date") == F.lit("2026-05-15").cast("date"))
)

# Read the existing Sales Rep dimension from Gold.
target_df = spark.table(
    "workspace.biovangaurd_gold.dim_sales_rep"
)

# Get the highest surrogate key currently used.
max_rep_key = target_df.agg(
    F.max("rep_key").alias("max_key")
).first()["max_key"]

max_rep_key = max_rep_key or 0

# Identify representatives who do not have a current record.
current_reps = target_df.filter(
    F.col("is_current_flag") == "Y"
).select("rep_emp_id").distinct()

new_reps = source_df.join(
    current_reps,
    on="rep_emp_id",
    how="left_anti"
)

# Assign a new surrogate key to each new version.
window_spec = Window.orderBy("rep_emp_id")

new_versions = new_reps.select(
    (
        F.row_number().over(window_spec) + F.lit(max_rep_key)
    ).alias("rep_key"),
    "rep_emp_id",
    "rep_name",
    "territory_code",
    "region",
    "role",
    F.col("effective_date").alias("effective_start_date"),
    F.lit("9999-12-31").cast("date").alias("effective_end_date"),
    F.lit("Y").alias("is_current_flag"),
    F.current_timestamp().alias("load_date")
)

# Check how many new versions are ready before inserting them.
print("New versions prepared:", new_versions.count())

new_versions.orderBy("rep_emp_id").show(30, truncate=False)

# COMMAND ----------

# Append the 25 new current versions to the existing dimension.
new_versions.write.format("delta").mode("append").saveAsTable(
    "workspace.biovangaurd_gold.dim_sales_rep"
)

print("New Sales Rep versions inserted successfully.")

# COMMAND ----------

# Check the final SCD Type 2 record counts.
spark.sql("""
SELECT
    COUNT(*) AS total_records,
    COUNT(DISTINCT rep_emp_id) AS distinct_representatives,
    SUM(CASE WHEN is_current_flag = 'Y' THEN 1 ELSE 0 END) AS current_records,
    SUM(CASE WHEN is_current_flag = 'N' THEN 1 ELSE 0 END) AS historical_records
FROM workspace.biovangaurd_gold.dim_sales_rep
""").show()

# COMMAND ----------

# Find representatives with anything other than one current record.
spark.sql("""
SELECT
    rep_emp_id,
    COUNT(*) AS current_record_count
FROM workspace.biovangaurd_gold.dim_sales_rep
WHERE is_current_flag = 'Y'
GROUP BY rep_emp_id
HAVING COUNT(*) <> 1
""").show()