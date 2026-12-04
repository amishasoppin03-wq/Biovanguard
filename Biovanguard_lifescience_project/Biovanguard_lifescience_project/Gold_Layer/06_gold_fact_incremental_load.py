# Databricks notebook source
# DBTITLE 1,Compare May 16 batch with loaded fact (merged staging table)
# Compare the business identifiers in the second batch
# with the records already loaded into the Gold fact table.

spark.sql("""
SELECT
    COUNT(*) AS matching_source_records
FROM (
    SELECT * FROM workspace.biovangaurd_silver.stg_prescriptions
    WHERE trx_date = DATE'2026-05-16'
) s
INNER JOIN workspace.biovangaurd_gold.fact_daily_commercial_sales f
    ON  s.trx_date = f.trx_date
    AND s.npi_number = f.npi_number
    AND s.facility_id = f.facility_id
    AND s.ndc_code = f.ndc_code
    AND s.rep_emp_id = f.rep_emp_id
    AND s.channel = f.channel
""").show()

# COMMAND ----------

# DBTITLE 1,Duplicate business-key check (May 16 batch, merged table)
# Check whether the May 16 source batch contains duplicate business keys.

spark.sql("""
SELECT
    trx_date,
    npi_number,
    facility_id,
    ndc_code,
    rep_emp_id,
    channel,
    COUNT(*) AS record_count
FROM (
    SELECT * FROM workspace.biovangaurd_silver.stg_prescriptions
    WHERE trx_date = DATE'2026-05-16'
)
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

# DBTITLE 1,Prepare incremental records from merged staging table
from pyspark.sql import functions as F

# Read the May 16 source batch.
source_df = (
    spark.table("workspace.biovangaurd_silver.stg_prescriptions")
    .where("trx_date = DATE'2026-05-16'")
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

# Join the May 16 transactions to their dimension records.
incremental_df = (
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

# Select dimension keys, retain business identifiers,
# and calculate gross sales, rebates, and net sales.
incremental_df = incremental_df.select(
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

print("Prepared incremental records:", incremental_df.count())

display(incremental_df.limit(10))

# COMMAND ----------

# DBTITLE 1,Append May 16 incremental records (rerun-safe)
# Append the new May 16 records to the existing Gold fact table.
# Do not overwrite the initial May 1 records.
# Rerun guard: skip the append if this batch is already loaded,
# so pipeline reruns never create duplicate fact rows.

target_table = "workspace.biovangaurd_gold.fact_daily_commercial_sales"

if incremental_df.count() != 100:
    raise Exception("Expected 100 incremental records. Load stopped.")

already_loaded = spark.sql(f"""
    SELECT COUNT(*) AS matching_records
    FROM (
    SELECT * FROM workspace.biovangaurd_silver.stg_prescriptions
    WHERE trx_date = DATE'2026-05-16'
) s
    INNER JOIN {target_table} f
        ON  s.trx_date = f.trx_date
        AND s.npi_number = f.npi_number
        AND s.facility_id = f.facility_id
        AND s.ndc_code = f.ndc_code
        AND s.rep_emp_id = f.rep_emp_id
        AND s.channel = f.channel
""").collect()[0][0]

if already_loaded > 0:
    print(
        f"May 16 batch already loaded "
        f"({already_loaded} matching records). Append skipped to avoid duplicates."
    )
else:
    incremental_df.write.format("delta").mode("append").saveAsTable(
        target_table
    )

    print("Incremental load completed.")

# COMMAND ----------

# Validate the combined May 1 and May 16 batches.

spark.sql("""
SELECT
    COUNT(*) AS total_records,
    COUNT(DISTINCT trx_date) AS distinct_transaction_dates,
    MIN(trx_date) AS first_transaction_date,
    MAX(trx_date) AS last_transaction_date,
    ROUND(SUM(gross_sales_amount), 2) AS total_gross_sales,
    ROUND(SUM(rebate_amount), 2) AS total_rebates,
    ROUND(SUM(net_sales_amount), 2) AS total_net_sales
FROM workspace.biovangaurd_gold.fact_daily_commercial_sales
""").show()

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN workspace.biovangaurd_gold;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC FROM workspace.biovangaurd_gold.fact_daily_commercial_sales
# MAGIC ORDER BY trx_date
# MAGIC LIMIT 200;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SHOW TABLES IN workspace.biovangaurd_bronze;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SHOW TABLES IN workspace.biovangaurd_gold;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SHOW TABLES IN workspace.biovangaurd_silver;