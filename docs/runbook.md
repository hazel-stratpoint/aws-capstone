# Operations Runbook: E-Commerce Pipeline

## 1. Overview
This runbook details the standard operating procedures for manually triggering, monitoring, and validating the monthly E-Commerce Medallion pipeline. 

## 2. Pre-Flight Checks
Before executing the pipeline for a new month of data, ensure the following prerequisites are met:
* **Infrastructure:** AWS Glue jobs are configured with Python 3 and Glue 4.0+.
* **Permissions:** The Glue IAM Role has `AmazonS3FullAccess` (or scoped access to `s3://bea-aws-capstone/`) and `AWSGlueServiceRole`.
* **Catalog:** The Athena DDL scripts (databases, external tables, and Iceberg tables) have been executed successfully.

---

## 3. Execution Sequence

### Step 1: Stage the Raw Data
1. Upload the new monthly e-commerce CSV file(s) into the Landing Zone: `s3://bea-aws-capstone/00-landing/ecommerce_data/`.
2. **Validation:** Verify the prefix contains *only* the expected CSV objects. Remove any hidden files (like `.DS_Store`), operational artifacts, or mixed file formats to prevent Glue job failures.

### Step 2: Ingest to Bronze
1. Open AWS Glue Studio and execute the **`landing_to_bronze.py`** job.
2. Wait for the job status to report `SUCCEEDED`.
3. **Validation:** Navigate to S3 `01-bronze/` and verify that new partitioned Parquet folders (`year=YYYY/month=MM/`) have been generated.

### Step 3: Cleanse and Validate (Silver & Quarantine)
1. Execute the **`bronze_to_silver.py`** job.
2. Wait for the job status to report `SUCCEEDED`.
3. **Validation:** Navigate to S3 `02-silver/` to confirm the cleansed data was written. Check S3 `04-quarantine/` to see if any invalid records were caught by the rules engine.
4. **Note:** The Silver and Quarantine outputs are rewritten on each run, so any quarantine test file should be added to the current landing data before rerunning the job.

### Step 4: Aggregate to Gold and Audit
1. Execute the **`silver_to_gold.py`** job.
2. Wait for the job status to report `SUCCEEDED`.
3. **Validation:** Check the `03-gold/` and `05-audit-logs/` S3 paths for newly written Parquet data files.

---

## 4. Athena Catalog Maintenance
Because the Bronze, Silver, and Quarantine layers use standard external Hive-style tables, Amazon Athena needs to be notified about the new S3 partitions. *(Note: The Gold layer uses Apache Iceberg and registers new data automatically).*

Open Amazon Athena and execute the following queries:
```sql
MSCK REPAIR TABLE bea_cap_bronze.ecommerce_bronze;
MSCK REPAIR TABLE bea_cap_silver.ecommerce_silver;
MSCK REPAIR TABLE bea_cap_quarantine.ecommerce_quarantine;