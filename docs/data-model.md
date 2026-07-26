# Data Model

## Overview:
The data model follows a medallion architecture designed to progressively structure, cleanse, and aggregate e-commere events into business-ready financial and enagement metrids

## Landing & Bronze (Raw Events)
Original e-commerce event records stored with explicit data typing and partition mapping, but without altering the source fields.

Key Fields:
- `event_time` (Raw String)
- `event_type` (Raw String)
- `product_id`
- `category_id`
- `category_code`
- `brand`
- `price` (Stored in USD)
- `user_id`
- `user_session`
- `batch_id` (Pipeline run tracking)
- `ingest_ts` (Timestamp of ingestion)

## Silver (Clean Table)
Validated and standardized event rows written from the Bronze layer as partitioned Parquet files. This is the source of truth for row-level transaction data.

Applied Transformations:
- Trim whitespace and normalize strings to lowercase (`event_type`, `category_code`, `brand`)
- Parse raw `event_time` strings into valid timestamp objects.
- Enforce the presence of required fields (`product_id`, `user_session`)
- Filter `event_type` to keep only business-approved actions (`view`, `cart`, `purchase`)
- Validate the `price` is numeric and non-negative
- Separate invalid rows into the Quarantine path

## Quarantine Table
Rejected records isolated during the Bronze-to-Silver validation phase.

Key Features:
- Retains the exact schema of the silver layer up to the point of failure.
- Includes a concatenated `quarantine_reason` string to enable data engineering audits and root-cause analysis

## Gold (Fact Table)
Curated financial and user engagement metrics stored in an ACID-compliant Apache Iceberg table.

Model Characteristics:
- Aggregated at a daily grain by product `category_code`
- Drops granular dimensions like `brand`, `product_id`, and `user_session` to optimize for high-level reporting
- Calculates core business KPIs: `total_revenue`, `purchase_count`, and `unique_users`

## Quality audit table
Run-level validation metrics stored to track pipeline observability and data drift

Tracked Metrics:
- Total records processed
- Valid records routed to Silver
- Invalid records routed to Quarantine
- Data health score (percentage of valid records)

## Presentation Layer (BI Views)
Athena SQL views built on top of the Silver and Gold tables to serve Business Intelligence tools

Available Views:
- `bi_v_daily_category_funnel`: Daily view-to-purchase conversion rates per category
- `bi_v_brand_performance`: Monthly revenue and unique customer counts grouped by brand
- `bi_v_category_summary`: Monthly pre-aggregated rollyp of the Gold layer's daily revenue and purchase counts