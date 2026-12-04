# Databricks notebook source
# DBTITLE 1,Load May 1 batch from merged staging table (join check)
from pyspark.sql import functions as F

# Load the initial May 1 transaction batch.
source_df = (
    spark.table("workspace.biovangaurd_silver.stg_prescriptions")
    .where("trx_date = DATE'2026-05-01'")
    .alias("s")
)

# Load the Gold dimensions.
date_df = spark.table(
    "workspace.biovangaurd_gold.dim_date"
).alias("d")

hcp_df = spark.table(
    "workspace.biovangaurd_gold.dim_hcp"
).alias("h")

hco_df = spark.table(
    "workspace.biovangaurd_gold.dim_hco"
).alias("o")

product_df = spark.table(
    "workspace.biovangaurd_gold.dim_product"
).alias("p")

rep_df = spark.table(
    "workspace.biovangaurd_gold.dim_sales_rep"
).alias("r")

# Match transactions to their corresponding dimensions.
joined_df = (
    source_df
    .join(date_df, F.col("s.trx_date") == F.col("d.calendar_date"), "left")
    .join(hcp_df, F.col("s.npi_number") == F.col("h.npi_number"), "left")
    .join(hco_df, F.col("s.facility_id") == F.col("o.facility_id"), "left")
    .join(product_df, F.col("s.ndc_code") == F.col("p.ndc_code"), "left")
    .join(
        rep_df,
        (F.col("s.rep_emp_id") == F.col("r.rep_emp_id")) &
        (F.col("s.trx_date") >= F.col("r.effective_start_date")) &
        (F.col("s.trx_date") <= F.col("r.effective_end_date")),
        "left"
    )
)

# Count transactions that fail to find a matching dimension record.
joined_df.select(
    F.count("*").alias("joined_rows"),
    F.sum(F.when(F.col("d.date_key").isNull(), 1).otherwise(0)).alias("missing_date"),
    F.sum(F.when(F.col("h.hcp_key").isNull(), 1).otherwise(0)).alias("missing_hcp"),
    F.sum(F.when(F.col("o.hco_key").isNull(), 1).otherwise(0)).alias("missing_hco"),
    F.sum(F.when(F.col("p.product_key").isNull(), 1).otherwise(0)).alias("missing_product"),
    F.sum(F.when(F.col("r.rep_key").isNull(), 1).otherwise(0)).alias("missing_sales_rep")
).show()

# COMMAND ----------

# DBTITLE 1,Build initial fact records from merged staging table
from pyspark.sql import functions as F

# Read the initial May 1 transaction batch.
source_df = (
    spark.table("workspace.biovangaurd_silver.stg_prescriptions")
    .where("trx_date = DATE'2026-05-01'")
    .alias("s")
)

# Read the Gold dimensions.
date_df = spark.table(
    "workspace.biovangaurd_gold.dim_date"
).alias("d")

hcp_df = spark.table(
    "workspace.biovangaurd_gold.dim_hcp"
).alias("h")

hco_df = spark.table(
    "workspace.biovangaurd_gold.dim_hco"
).alias("o")

product_df = spark.table(
    "workspace.biovangaurd_gold.dim_product"
).alias("p")

rep_df = spark.table(
    "workspace.biovangaurd_gold.dim_sales_rep"
).alias("r")

# Join the source transactions to their matching dimensions.
fact_df = (
    source_df
    .join(date_df, F.col("s.trx_date") == F.col("d.calendar_date"), "inner")
    .join(hcp_df, F.col("s.npi_number") == F.col("h.npi_number"), "inner")
    .join(hco_df, F.col("s.facility_id") == F.col("o.facility_id"), "inner")
    .join(product_df, F.col("s.ndc_code") == F.col("p.ndc_code"), "inner")
    .join(
        rep_df,
        (F.col("s.rep_emp_id") == F.col("r.rep_emp_id")) &
        (F.col("s.trx_date") >= F.col("r.effective_start_date")) &
        (F.col("s.trx_date") <= F.col("r.effective_end_date")),
        "inner"
    )
)

# Select dimension keys, retain business identifiers for traceability,
# and calculate gross sales, rebates, and net sales.
fact_df = fact_df.select(
    F.col("d.date_key").alias("date_key"),
    F.col("h.hcp_key").alias("hcp_key"),
    F.col("o.hco_key").alias("hco_key"),
    F.col("p.product_key").alias("product_key"),
    F.col("r.rep_key").alias("rep_key"),

    F.col("s.trx_date").alias("trx_date"),
    F.col("s.npi_number").alias("npi_number"),
    F.col("s.facility_id").alias("facility_id"),
    F.col("s.ndc_code").alias("ndc_code"),
    F.col("s.rep_emp_id").alias("rep_emp_id"),
    F.col("s.channel").alias("channel"),

    F.col("s.trx_count").alias("trx_count"),
    F.col("s.nrx_count").alias("nrx_count"),
    F.col("s.units_dispensed").alias("units_dispensed"),
    F.col("s.rebate_pct").alias("rebate_pct"),
    F.col("p.wac_price").alias("wac_price"),

    (
        F.col("s.units_dispensed") * F.col("p.wac_price")
    ).cast("decimal(18,2)").alias("gross_sales_amount"),

    (
        F.col("s.units_dispensed")
        * F.col("p.wac_price")
        * F.col("s.rebate_pct")
    ).cast("decimal(18,2)").alias("rebate_amount"),

    (
        F.col("s.units_dispensed")
        * F.col("p.wac_price")
        * (F.lit(1) - F.col("s.rebate_pct"))
    ).cast("decimal(18,2)").alias("net_sales_amount")
)

# Preview the prepared fact records.
print("Prepared fact records:", fact_df.count())

display(fact_df.limit(10))

# COMMAND ----------

# Create the initial Gold fact table.
# Stop if the target table already exists to avoid accidental overwriting.

target_table = "workspace.biovangaurd_gold.fact_daily_commercial_sales"

if spark.catalog.tableExists(target_table):
    print(f"Table {target_table} already exists.")
    print("Inspect the existing table before loading again.")
else:
    fact_df.write.format("delta").saveAsTable(target_table)
    print("Fact table created and initial records loaded.")

# COMMAND ----------

# Validate the initial fact load.
spark.sql("""
SELECT
    COUNT(*) AS total_records,
    COUNT(DISTINCT trx_date) AS distinct_transaction_dates,
    SUM(trx_count) AS total_transactions,
    SUM(nrx_count) AS total_new_prescriptions,
    SUM(units_dispensed) AS total_units,
    ROUND(SUM(gross_sales_amount), 2) AS total_gross_sales,
    ROUND(SUM(rebate_amount), 2) AS total_rebates,
    ROUND(SUM(net_sales_amount), 2) AS total_net_sales
FROM workspace.biovangaurd_gold.fact_daily_commercial_sales
""").show()

# COMMAND ----------

# Validate dimension keys and sales calculations in the loaded fact table.

spark.sql("""
SELECT
    COUNT(*) AS total_records,

    SUM(CASE WHEN date_key IS NULL THEN 1 ELSE 0 END) AS missing_date_key,
    SUM(CASE WHEN hcp_key IS NULL THEN 1 ELSE 0 END) AS missing_hcp_key,
    SUM(CASE WHEN hco_key IS NULL THEN 1 ELSE 0 END) AS missing_hco_key,
    SUM(CASE WHEN product_key IS NULL THEN 1 ELSE 0 END) AS missing_product_key,
    SUM(CASE WHEN rep_key IS NULL THEN 1 ELSE 0 END) AS missing_rep_key,

    ROUND(
        SUM(gross_sales_amount - rebate_amount - net_sales_amount),
        2
    ) AS sales_balance_difference

FROM workspace.biovangaurd_gold.fact_daily_commercial_sales
""").show()