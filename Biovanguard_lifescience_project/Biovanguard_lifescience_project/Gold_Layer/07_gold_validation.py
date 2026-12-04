# Databricks notebook source
# Check how many records were loaded for each transaction date.

spark.sql("""
SELECT
    trx_date,
    COUNT(*) AS total_records,
    SUM(trx_count) AS total_transactions,
    SUM(nrx_count) AS total_new_prescriptions,
    SUM(units_dispensed) AS total_units,
    ROUND(SUM(gross_sales_amount), 2) AS gross_sales,
    ROUND(SUM(rebate_amount), 2) AS rebates,
    ROUND(SUM(net_sales_amount), 2) AS net_sales
FROM workspace.biovangaurd_gold.fact_daily_commercial_sales
GROUP BY trx_date
ORDER BY trx_date
""").show(truncate=False)

# COMMAND ----------

# Check whether the Gold fact table contains duplicate business keys.

spark.sql("""
SELECT
    trx_date,
    npi_number,
    facility_id,
    ndc_code,
    rep_emp_id,
    channel,
    COUNT(*) AS record_count
FROM workspace.biovangaurd_gold.fact_daily_commercial_sales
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

# Check for missing dimension keys in the Gold fact table.

spark.sql("""
SELECT
    COUNT(*) AS total_records,

    SUM(CASE WHEN date_key IS NULL THEN 1 ELSE 0 END)
        AS missing_date_keys,

    SUM(CASE WHEN hcp_key IS NULL THEN 1 ELSE 0 END)
        AS missing_hcp_keys,

    SUM(CASE WHEN hco_key IS NULL THEN 1 ELSE 0 END)
        AS missing_hco_keys,

    SUM(CASE WHEN product_key IS NULL THEN 1 ELSE 0 END)
        AS missing_product_keys,

    SUM(CASE WHEN rep_key IS NULL THEN 1 ELSE 0 END)
        AS missing_sales_rep_keys

FROM workspace.biovangaurd_gold.fact_daily_commercial_sales
""").show()

# COMMAND ----------

# Validate that every fact-table dimension key exists
# in its corresponding Gold dimension table.

spark.sql("""
SELECT
    'Date' AS dimension,
    COUNT(*) AS unmatched_records
FROM workspace.biovangaurd_gold.fact_daily_commercial_sales f
LEFT ANTI JOIN workspace.biovangaurd_gold.dim_date d
    ON f.date_key = d.date_key

UNION ALL

SELECT
    'HCP',
    COUNT(*)
FROM workspace.biovangaurd_gold.fact_daily_commercial_sales f
LEFT ANTI JOIN workspace.biovangaurd_gold.dim_hcp h
    ON f.hcp_key = h.hcp_key

UNION ALL

SELECT
    'HCO',
    COUNT(*)
FROM workspace.biovangaurd_gold.fact_daily_commercial_sales f
LEFT ANTI JOIN workspace.biovangaurd_gold.dim_hco o
    ON f.hco_key = o.hco_key

UNION ALL

SELECT
    'Product',
    COUNT(*)
FROM workspace.biovangaurd_gold.fact_daily_commercial_sales f
LEFT ANTI JOIN workspace.biovangaurd_gold.dim_product p
    ON f.product_key = p.product_key

UNION ALL

SELECT
    'Sales Rep',
    COUNT(*)
FROM workspace.biovangaurd_gold.fact_daily_commercial_sales f
LEFT ANTI JOIN workspace.biovangaurd_gold.dim_sales_rep r
    ON f.rep_key = r.rep_key
""").show()

# COMMAND ----------

# Each representative should have exactly one current version.

spark.sql("""
SELECT
    rep_emp_id,
    COUNT(*) AS current_record_count
FROM workspace.biovangaurd_gold.dim_sales_rep
WHERE is_current_flag = 'Y'
GROUP BY rep_emp_id
HAVING COUNT(*) <> 1
""").show()

# COMMAND ----------

# Find records whose effective end date is earlier than
# their effective start date.

spark.sql("""
SELECT
    rep_emp_id,
    effective_start_date,
    effective_end_date,
    is_current_flag
FROM workspace.biovangaurd_gold.dim_sales_rep
WHERE effective_end_date < effective_start_date
""").show(truncate=False)

# COMMAND ----------

# Each Sales Rep version must have a unique rep_key.

spark.sql("""
SELECT
    rep_key,
    COUNT(*) AS record_count
FROM workspace.biovangaurd_gold.dim_sales_rep
GROUP BY rep_key
HAVING COUNT(*) > 1
""").show()

# COMMAND ----------

overlap_check = spark.sql("""
SELECT
    old.rep_emp_id,
    old.rep_name,
    old.territory_code AS old_territory,
    old.effective_start_date AS old_start_date,
    old.effective_end_date AS old_end_date,
    new.territory_code AS new_territory,
    new.effective_start_date AS new_start_date,
    new.effective_end_date AS new_end_date
FROM workspace.biovangaurd_gold.dim_sales_rep old
JOIN workspace.biovangaurd_gold.dim_sales_rep new
    ON old.rep_emp_id = new.rep_emp_id
    AND old.rep_key <> new.rep_key
    AND old.effective_start_date < new.effective_start_date
    AND old.effective_end_date >= new.effective_start_date
""")

display(overlap_check)