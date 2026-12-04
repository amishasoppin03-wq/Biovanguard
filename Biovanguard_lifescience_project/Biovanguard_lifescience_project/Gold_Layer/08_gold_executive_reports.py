# Databricks notebook source
# DBTITLE 1,Territory Report with Rep Name
territory_report = spark.sql("""
SELECT
    f.trx_date,
    sr.rep_emp_id,
    sr.rep_name,
    sr.territory_code,
    sr.region,
    COUNT(*) AS record_count,
    SUM(f.units_dispensed) AS total_units,
    SUM(f.gross_sales_amount) AS gross_sales,
    SUM(f.rebate_amount) AS total_rebates,
    SUM(f.net_sales_amount) AS net_sales
FROM workspace.biovangaurd_gold.fact_daily_commercial_sales f
JOIN workspace.biovangaurd_gold.dim_sales_rep sr
    ON f.rep_key = sr.rep_key
GROUP BY
    f.trx_date,
    sr.rep_emp_id,
    sr.rep_name,
    sr.territory_code,
    sr.region
ORDER BY
    f.trx_date,
    sr.territory_code
""")

display(territory_report)

# COMMAND ----------

channel_report = spark.sql("""
SELECT
    channel,
    COUNT(*) AS record_count,
    SUM(trx_count) AS total_trx,
    SUM(units_dispensed) AS total_units,
    SUM(gross_sales_amount) AS gross_sales,
    SUM(rebate_amount) AS total_rebates,
    SUM(net_sales_amount) AS net_sales
FROM workspace.biovangaurd_gold.fact_daily_commercial_sales
GROUP BY channel
ORDER BY net_sales DESC
""")

display(channel_report)

# COMMAND ----------

daily_report = spark.sql("""
SELECT
    trx_date,
    SUM(trx_count) AS total_trx,
    SUM(nrx_count) AS total_nrx,
    SUM(units_dispensed) AS total_units,
    SUM(gross_sales_amount) AS gross_sales,
    SUM(rebate_amount) AS total_rebates,
    SUM(net_sales_amount) AS net_sales
FROM workspace.biovangaurd_gold.fact_daily_commercial_sales
GROUP BY trx_date
ORDER BY trx_date
""")

display(daily_report)

# COMMAND ----------

spark.sql("""
INSERT INTO workspace.biovangaurd_silver.stg_load_control
(
    load_id,
    table_name,
    batch_name,
    watermark_date,
    rows_processed,
    status,
    load_started_at,
    load_completed_at
)
SELECT
    COALESCE(MAX(load_id), 0) + 1,
    'fact_daily_commercial_sales',
    'MAY16_INCREMENTAL',
    DATE('2026-05-16'),
    100,
    'SUCCESS',
    CURRENT_TIMESTAMP(),
    CURRENT_TIMESTAMP()
FROM workspace.biovangaurd_silver.stg_load_control
""")

# COMMAND ----------

display(spark.sql("""
SELECT *
FROM workspace.biovangaurd_silver.stg_load_control
WHERE table_name = 'fact_daily_commercial_sales'
ORDER BY load_id
"""))