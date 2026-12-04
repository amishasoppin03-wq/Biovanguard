# BioVanguard Commercial Data Lakehouse

## 1. Executive Summary & SCR Problem Statement
BioVanguard Life Sciences is a global pharmaceutical leader seeking to optimize commercial operations across its product portfolio. Previously, commercial performance data (prescriptions, Healthcare Professional details, and geographic territory assignments) suffered from data latency, duplicate records, and a lack of historical territory tracking.

This project delivers an enterprise-grade **Medallion Data Lakehouse Architecture** built on Databricks that ingests raw commercial feeds, enforces strict data quality boundaries, handles Slowly Changing Dimensions (SCD Type 2) for sales representative and territory transitions, and exposes a high-performance Star Schema for commercial BI analytics.

## 2. Architecture Overview
The platform processes data through three distinct Medallion layers:

* **Bronze Layer (Raw Ingestion):** Ingests raw commercial feeds (`src_hcp`, `src_hco`, `src_product`, `src_sales_rep`, `src_calendar`, and daily prescription feeds) into append-only Delta tables with minimal schema enforcement.
* **Silver Layer (Cleansed & Conformed):** Performs structural validation, null filtering, deduplication, address standardization, and data quality staging checks.
* **Gold Layer (Dimensional Star Schema):** Exposes business-ready dimensional and fact models, maintaining historical tracking for changing sales rep territory assignments via SCD Type 2.

## 3. Project Folder Structure
```text
Biovanguard_lifescience_project/
├── Bronze_Layer/
│   └── 01_bronze_ingestion.py
├── Silver_Layer/
│   └── 02_silver_staging_validation.py
└── Gold_Layer/
    ├── 03_gold_static_dims.py
    ├── 04_gold_scd2_sales_rep.py
    ├── 05_gold_fact_initial_load.py
    ├── 06_gold_fact_incremental_load.py
    ├── 07_gold_validation.py
    └── 08_gold_executive_reports.py
```

## 4. Gold Dimensional Model (Star Schema)
* **`Dim_Sales_Rep` / `Dim_HCP` (SCD Type 2):** Tracks sales representative and Healthcare Professional attributes, territory assignments, `is_current` flag, `effective_date`, and `end_date`.
* **`Dim_Product` (SCD Type 1):** Master product catalog containing Brand Name, Generic Name, Therapeutic Area, and Dosage Form.
* **`Dim_HCO` / `Dim_Territory` (SCD Type 1):** Healthcare organization and geographic mapping containing Territory Name, Region, and District.
* **`Dim_Date`:** Standard enterprise calendar dimension supporting fiscal and calendar reporting.
* **`Fact_Rx_Sales`:** Transactional fact table tracking Prescription Volume (`TRx`/`NRx`), Gross Sales Amount, Rebate Amounts, and Net Revenue.

## 5. Execution & Pipeline Setup
Run the Databricks PySpark scripts sequentially across the Medallion layers:

1. **Bronze Ingestion:**
   * `Bronze_Layer/01_bronze_ingestion.py` — Loads raw source files into Bronze Delta tables.
2. **Silver Cleansing & Validation:**
   * `Silver_Layer/02_silver_staging_validation.py` — Cleanses, deduplicates, and validates records into Silver tables.
3. **Gold Dimension & Fact Loads:**
   * `Gold_Layer/03_gold_static_dims.py` — Populates static Type 1 dimensions (`Product`, `HCO`, `Calendar`).
   * `Gold_Layer/04_gold_scd2_sales_rep.py` — Applies SCD Type 2 logic for historical tracking.
   * `Gold_Layer/05_gold_fact_initial_load.py` — Performs the initial historical load of the prescription fact table.
   * `Gold_Layer/06_gold_fact_incremental_load.py` — Processes incremental daily prescription loads.
4. **Validation & Executive Reporting:**
   * `Gold_Layer/07_gold_validation.py` — Runs row-count, referential integrity, and KPI reconciliation checks.
   * `Gold_Layer/08_gold_executive_reports.py` — Generates commercial performance summaries and executive metrics.

## 6. Commercial KPI Metrics Summary
The Star Schema natively supports core pharmaceutical commercial metrics:

* **Total Rx Volume (`TRx`):** Total prescription volume aggregated by Region, Therapeutic Area, Specialty, and Month.
* **New-to
