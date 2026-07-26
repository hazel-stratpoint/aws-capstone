# Quality Rules

## Overview

This document outlines the standardization, row-level validation rules, and observability metrics enforced by the pipeline.

## Data Standardization (Bronze -> Silver)

Before validation occurs, raw fields are standardized to ensure formatting and clean downstream processing

- Timestamp Parsing: the raw string `event_time` is parsed into a proper TIMESTAMP object (`event_time_ts`) using the format YYYY-MM-DD HH:MM:SS Z.
- String Normalization: `event_type`, `category_code`, and `brand` are stripped of leading/trailing whitespace and converted to lowercase
- Session Cleaning: `user_session` is trimmed of leading/trailing whitespace

## Row-level Validation Rules

Records are evaluated against strict rules. If a record fails one or more checks, it is documented into the `quarantine_reason` as a string separated by semicolons

| Evaluated Field      | Rule Description                                               | Failure Code           |
| :------------------- | :------------------------------------------------------------- | :--------------------- |
| `_corrupt_record`    | landing CSV row could not be parsed cleanly                    | `invalid_raw_record`   |
| `event_time_ts`      | must be a successfully parsed non-null timestamp               | `invalid_event_time`   |
| `event_type_clean`   | must not be null or an empty string                            | `missing_event_type`   |
| `event_type_clean`   | must be one of the explicitly allowed business actions         | `invalid_event_type`   |
| `product_id`         | must not be null (required to track interactions)              | `missing_product_id`   |
| `user_session_clean` | must not be null or empty (required to track the user journey) | `missing_user_session` |
| `price`              | must not be null (required for financial calculations)         | `missing_price`        |
| `price`              | must be >= 0 (negative prices break revenue metrics)           | `negative_price`       |

(Note: `category_id` and `user_id` are currently not explicitly evaluated for nulls. Null categories are handled downstream in the Gold aggregation by deafulting to 'uncategorized')

## Quarantine & Audit Behavior

Quarantine Routing
- No Dropped Data: bad rows are never silently dropped or filtered out. This is to ensure 100% of the landing data is accounted for
- Bronze ingest is permissive: landing CSV parsing preserves malformed rows in `_corrupt_record` instead of failing the job
- Decoupled Storage: records containing a `quarantine_reason` are routed to the Quarantine S3 parth as partitioned parquet files
- Traceability: the quarantine table retains the exact silver schema + the failure codes
- Write Semantics: Bronze, Silver, and Quarantine outputs are rewritten on each job run; Gold metrics overwrite the affected Iceberg partitions on rerun; audit logs are rewritten as a single parquet file
- Batch Tracking: the current jobs stamp `batch_id` as a fixed value (`batch-001`) rather than taking it from a runtime parameter

Pipeline Observability
- Data Health Scoring: a `data_health_score` is calculated per batch to measure pipeline integrity. The formula being (`valid_records` / `total_records`) * 100.0.
- Audit Logging: the `batch_id`, execution timstamp, row counts (total, valid, quarantine), and the health score are saved as a single parquet file to the s3 audit path

## Business Logic & Aggregaion (Silver -> Gold)
Data that successfully passes all quality rules is subjected to final business logic transformations in the Gold layer
- Date Truncations: Timestamps are truncated to calendar dates (`event_date`) to support daily aggregation
- Default Values: Any null `category_code_clean values` are safely coalesced to the string 'uncategorized' to prevent grouping errors.
- Metric Aggregation: Financial and engagement metrics are calculated dynamically based on the validated event_type (e.g., only summing the price if the event is a purchase).