# Architecture

## Overview:
This document outlines the architecture for the E-commerce data pipeline capstone project. The system ingests a monthly e-commerce event data in csv and processes it through a medallion architecture (Landing -> Bronze -> Silver -> Gold) to produce a curated financial and user engagement metrics

## Architecture Diagram
```mermaid
flowchart TD
    subgraph S3 Storage [Amazon S3 Storage]
        landing[(Landing Zone\nRaw CSV)]
        bronze[(Bronze Layer\nParquet)]
        silver[(Silver Layer\nParquet)]
        quarantine[(Quarantine\nParquet)]
        gold[(Gold Layer\nApache Iceberg)]
        audit[(Audit Logs\nParquet)]
    end

    subgraph Compute [AWS Glue / PySpark]
        job1[landing_to_bronze.py]
        job2[bronze_to_silver.py]
        job3[silver_to_gold.py]
    end

    subgraph Catalog [Amazon Athena]
        athena[AWS Glue Data Catalog]
    end

    landing --> job1
    job1 --> bronze
    bronze --> job2
    job2 --> silver
    job2 --> quarantine
    silver --> job3
    quarantine --> job3
    job3 --> gold
    job3 --> audit

    bronze -.-> athena
    silver -.-> athena
    quarantine -.-> athena
    gold -.-> athena
```

## Core Technologies
- **Storage:** Amazon S3 (Object Storage)
- **Compute Engine:** AWS Glue with Apache Spark (PySpark)
- **Table Format:** Parquet (Bronze/Silver/Quarantine) & Apache Iceberg (Gold)
- **Data Catalog & Querying:** AWS Glue Data Catalog and Amazon Athena

# Pipeline Stages & Data Flow

## Landing Zone
- **Path:** s3://bea-aws-capstone/00-landing/ecommerce_data/
    Raw e-commerce csv files are uploaded here manually. No transformation occur in this zone to preserve the original state of the data

## Bronze Layer (Raw Ingestion)
- **Path:** s3://bea-aws-capstone/01-bronze/ 
    The `landing_to_bronze.py` job reads the raw CSVs, enforces a strict `StructType` schema, and writes the data as parquet files
     - *Transformations:* adds `batch_id` and `ingest_ts` and `month`
     - *Partitioning:* data is physically partitioned in S3 by `year` and `month`

## Silver & Quarantine Layers (Cleansing & Validation)
- **Path:** s3://bea-aws-capstone/02-silver | s3://bea-aws-capstone/04-quarantine
    The `bronze_to_silver.py` job applies data quality rules
    - *Silver Routing:* records passing all quality check ares trimmed, lowercased, and written to the silver layer
    - *Quarantine Routing:* records failing checks (e.g., missing IDs, negative prices) are flagged with `quarantine_reason` and routed to the Quarantine layer. 

## Gold & Audit Layers (Aggregation & Observability)
- **Path:** s3://bea-aws-capstone/03-gold/ | s3://bea-aws-capstone/05-audit-logs/
    The `silver_to_gold.py` job processes silver data into business metrics
    - *Gold Routing:* calculates daily total revenue, purchase counts, and unique users per category. Writes to an apache iceberg table to enable ACID transactions, schema evolution, and time-travel querying
    - *Audit Routing:* compares valid silver records against quarantine records to compute a `data_health_score` 