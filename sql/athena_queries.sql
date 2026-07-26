-- Athena / Iceberg starter DDL for the capstone project.
CREATE DATABASE IF NOT EXISTS bea_cap_bronze;
CREATE DATABASE IF NOT EXISTS bea_cap_silver;
CREATE DATABASE IF NOT EXISTS bea_cap_gold;
CREATE DATABASE IF NOT EXISTS bea_cap_quarantine;
CREATE DATABASE IF NOT EXISTS bea_cap_quality;


-- Bronze Parquet mirror of landing data
CREATE EXTERNAL TABLE bea_cap_bronze.ecommerce_bronze (
    event_time STRING,
    event_type STRING,
    product_id BIGINT,
    category_id BIGINT,
    category_code STRING,
    brand STRING,
    price DOUBLE,
    user_id BIGINT,
    user_session STRING,
    batch_id STRING,
    ingest_ts TIMESTAMP
)
PARTITIONED BY (year STRING, month STRING)
STORED AS PARQUET
LOCATION 's3://bea-aws-capstone/01-bronze/';

MSCK REPAIR TABLE bea_cap_bronze.ecommerce_bronze;

-- Silver Parquet cleaned and standardized fields
CREATE EXTERNAL TABLE IF NOT EXISTS bea_cap_silver.ecommerce_silver (
    event_time_ts TIMESTAMP,
    event_type_clean STRING,
    product_id BIGINT,
    category_id BIGINT,
    category_code_clean STRING,
    brand_clean STRING,
    price DOUBLE,
    user_id BIGINT,
    user_session_clean STRING,
    batch_id STRING,
    ingest_ts TIMESTAMP
)
PARTITIONED BY (year STRING, month STRING)
STORED AS PARQUET
LOCATION 's3://bea-aws-capstone/02-silver/';

MSCK REPAIR TABLE bea_cap_silver.ecommerce_silver;

-- Gold curated metrics in Iceberg
CREATE TABLE IF NOT EXISTS bea_cap_gold.certified_finance_revenue (
    event_date DATE,
    category_code STRING,
    total_revenue DOUBLE,
    purchase_count BIGINT,
    unique_users BIGINT,
    year INT,
    month INT
)
PARTITIONED BY (year, month)
LOCATION 's3://bea-aws-capstone/03-gold/certified_finance_revenue'
TBLPROPERTIES (
    'table_type' = 'ICEBERG',
    'format' = 'parquet',
    'write.data.path' = 's3://bea-aws-capstone/03-gold/certified_finance_revenue/data'
);

-- Quarantine records for audit and reprocessing
CREATE EXTERNAL TABLE IF NOT EXISTS bea_cap_quarantine.ecommerce_quarantine (
    event_time STRING,
    event_type STRING,
    product_id BIGINT,
    category_id BIGINT,
    category_code STRING,
    brand STRING,
    price DOUBLE,
    user_id BIGINT,
    user_session STRING,
    batch_id STRING,
    ingest_ts TIMESTAMP,
    event_time_ts TIMESTAMP,
    event_type_clean STRING,
    category_code_clean STRING,
    brand_clean STRING,
    user_session_clean STRING,
    quarantine_reason STRING
)
PARTITIONED BY (year STRING, month STRING)
STORED AS PARQUET
LOCATION 's3://bea-aws-capstone/04-quarantine/';

MSCK REPAIR TABLE bea_cap_quarantine.ecommerce_quarantine;

-- Quality audit output
CREATE EXTERNAL TABLE IF NOT EXISTS bea_cap_quality_audit.pipeline_audit_logs (
    batch_id STRING,
    run_ts TIMESTAMP,
    total_records BIGINT,
    valid_records BIGINT,
    quarantine_records BIGINT,
    data_health_score DOUBLE
)
STORED AS PARQUET
LOCATION 's3://bea-aws-capstone/05-audit-logs/';

---------------------------------------

-- Athena Views for BI and Analytics
CREATE OR REPLACE VIEW bea_cap_gold.bi_v_daily_category_funnel AS
SELECT 
    CAST(event_time_ts AS DATE) AS event_date,
    COALESCE(category_code_clean, 'uncategorized') AS category_code,
    COUNT(CASE WHEN event_type_clean = 'view' THEN 1 END) AS total_views,
    COUNT(CASE WHEN event_type_clean = 'cart' THEN 1 END) AS total_carts,
    COUNT(CASE WHEN event_type_clean = 'purchase' THEN 1 END) AS total_purchases,
    ROUND(
        TRY(COUNT(CASE WHEN event_type_clean = 'purchase' THEN 1 END) * 100.0 / 
        NULLIF(COUNT(CASE WHEN event_type_clean = 'view' THEN 1 END), 0)), 
    2) AS view_to_purchase_rate
FROM bea_cap_silver.ecommerce_silver
GROUP BY 
    CAST(event_time_ts AS DATE),
    COALESCE(category_code_clean, 'uncategorized');

CREATE OR REPLACE VIEW bea_cap_gold.bi_v_brand_performance AS
SELECT 
    year,
    month,
    brand_clean AS brand,
    ROUND(SUM(price), 2) AS total_revenue,
    COUNT(product_id) AS units_sold,
    COUNT(DISTINCT user_id) AS unique_customers
FROM bea_cap_silver.ecommerce_silver
WHERE event_type_clean = 'purchase' 
  AND brand_clean IS NOT NULL 
  AND brand_clean != ''
GROUP BY year, month, brand_clean;

CREATE OR REPLACE VIEW bea_cap_gold.bi_v_category_summary AS
SELECT 
    year,
    month,
    category_code,
    ROUND(SUM(total_revenue), 2) AS monthly_revenue,
    SUM(purchase_count) AS monthly_purchases,
    SUM(unique_users) AS monthly_unique_users
FROM bea_cap_gold.certified_finance_revenue
GROUP BY year, month, category_code;

---------------------------------------

select * from bi_v_brand_performance
order by year, month, brand

select * from bi_v_daily_category_funnel
order by view_to_purchase_rate desc, event_date, category_code

select * from bi_v_category_summary

SELECT * FROM bea_cap_silver.ecommerce_silver
WHERE year = '2020'
LIMIT 100;

SELECT 
    quarantine_reason, 
    COUNT(*) as record_count
FROM bea_cap_quarantine.ecommerce_quarantine
GROUP BY quarantine_reason
ORDER BY record_count DESC;

SELECT COUNT(*)
FROM bea_cap_quarantine.ecommerce_quarantine


