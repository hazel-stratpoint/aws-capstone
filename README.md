# AWS Capstone: E-Commerce Data Pipeline

## Overview
This repository contains a robust Medallion architecture (Landing, Bronze, Silver, Gold) ETL pipeline for processing monthly e-commerce event data. It leverages Apache Spark on AWS Glue, utilizing partitioned Parquet files for the Bronze and Silver layers, and Apache Iceberg for the transactional Gold layer. 

The pipeline features built-in data quality checks, automated quarantine routing for bad records, and data health audit logging.

## Architecture Design
* **Landing Zone:** `s3://bea-aws-capstone/00-landing/ecommerce_data/`
* **Bronze Layer:** `s3://bea-aws-capstone/01-bronze/` (Raw schema enforcement)
* **Silver Layer:** `s3://bea-aws-capstone/02-silver/` (Cleansed and validated data)
* **Gold Layer:** `s3://bea-aws-capstone/03-gold/` (Curated Iceberg metrics table)
* **Quarantine Layer:** `s3://bea-aws-capstone/04-quarantine/` (Invalid records pending review)
* **Audit Layer:** `s3://bea-aws-capstone/05-audit-logs/` (Pipeline health scoring)

## Repository Layout
* `glue/` - Layer-specific AWS Glue PySpark jobs.
* `sql/` - Amazon Athena and Apache Iceberg DDL scripts, plus BI views.
* `docs/` - Detailed project documentation:
  * `architecture.md` - System design and data flow.
  * `data-model.md` - Conceptual Medallion data structure.
  * `data-dictionary.md` - Explicit column definitions and data types.
  * `quality-rules.md` - Row-level validation and quarantine logic.
  * `runbook.md` - Operational guide for executing and monitoring the pipeline.
* `e-commerce data/` - Source CSV files for Oct 2019 through Apr 2020.

## Current Source Schema
The raw CSV header requires the following format:
`event_time,event_type,product_id,category_id,category_code,brand,price,user_id,user_session`

## Target Analytics & BI Views
In addition to the daily aggregated Gold Iceberg table, this pipeline deploys several presentation-layer views in Athena for Business Intelligence (BI) analysts:
* **Daily Category Funnel (`bi_v_daily_category_funnel`):** Tracks view-to-purchase conversion rates per product category.
* **Monthly Brand Performance (`bi_v_brand_performance`):** Tracks revenue and unique customers by brand.
* **Category Summary Rollup (`bi_v_category_summary`):** Monthly pre-aggregated financial metrics for rapid dashboarding.

## Prerequisites
To deploy this pipeline, you need the following:
1. An AWS Account with permissions to create S3 buckets, AWS Glue Jobs, and Athena databases.
2. An IAM Role for AWS Glue with `AmazonS3FullAccess` (or scoped bucket access) and the `AWSGlueServiceRole` policy.
3. The S3 prefixes referenced in the architecture design created in your account.

## Deployment & Execution

### 1. AWS Glue Setup
* Set the job to use **Python 3** and **Glue Version 4.0** (or your target version).
* Use the standalone PySpark scripts in the `glue/` directory. 
* Update the S3 bucket paths at the top of each script to match your environment before saving.

### 2. Athena Setup
* Execute the provided DDL scripts in the `sql/` folder within Amazon Athena to build the database schemas, tables, and BI views.

### 3. Running the Jobs
Jobs are designed to run sequentially to build the Medallion architecture. Follow the instructions in the `docs/runbook.md` to execute the pipeline safely:
1. `landing_to_bronze.py` 
2. `bronze_to_silver.py` 
3. `silver_to_gold.py`

*(Note: No extra Glue job parameters are required beyond the automatically supplied `JOB_NAME`.)*