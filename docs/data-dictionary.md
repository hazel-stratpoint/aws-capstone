# Data Dictionary: E-Commerce Capstone

This document defines the schema, data types, and field descriptions for each layer of the E-commerce data pipeline.

# Bronze Layer (`ecommerce_bronze`)

- **Storage:** Partitioned Parquet
  Represents the raw data extracted from the landing csvs with explicitly casted data types and basic ingestion metadata

| Column Name    | Data Type | Description                                                                          |
| :------------- | :-------- | :----------------------------------------------------------------------------------- |
| `event_time`   | STRING    | raw timestamp string (e.g., `2019-10-01 m00:00:00 UTC`)                              |
| `event_type`   | STRING    | action performed by the user (e.g., `view`, `cart`, `purchase`)                      |
| `product_id`   | BIGINT    | unique identifier for the product interacted with                                    |
| `category_id`  | BIGINT    | unique identifier for the product's category                                         |
| `brand`        | STRING    | brand name of the product                                                            |
| `price`        | DOUBLE    | transactional price of the product at the time of the event                          |
| `user_id`      | BIGINT    | unique identifier for the shopper/user                                               |
| `user_session` | STRING    | unique UUID representing the user's browsing session                                 |
| `_corrupt_record` | STRING | raw CSV payload captured when a landing row cannot be parsed cleanly                |
| `batch_id`     | STRING    | audit field represnting the specific pipeline run identifier                         |
| `ingest_ts`    | TIMESTAMP | audit field capturing the exact time the record was written to the Bronze layer      |
| `year`         | STRING    | _Partition Column:_ extracted automatically from the S3 file path / landing metadata |
| `month`        | STRING    | _Partition Column:_ extracted automatically from the S3 file path / landing metadata |

# Silver Layer (`ecommerce_silver`)

- **Storage:** Partitioned Parquet
  Represents the cleansed, standardized, and validated event records. Only rows that pass all data quality rules are written on this table.

| Column Name           | Data Type | Description                                                             |
| :-------------------- | :-------- | :---------------------------------------------------------------------- |
| `event_time_ts`       | TIMESTAMP | the raw `event_time` parsed and casted into a standard timestamp object |
| `event_type_clean`    | STRING    | trimmed off whitespace and casted to lowercase from raw `event_type`    |
| `product_id`          | BIGINT    | validated product identifier                                            |
| `category_id`         | BIGINT    | validated category idenetifier                                          |
| `category_code_clean` | STRING    | the raw `category_code` trimmed and cast to lowercase                   |
| `brand_clean`         | STRING    | the raw `brand` name, trimmed and cast to lowercase                     |
| `price`               | DOUBLE    | validated price (non-null and >= 0)                                     |
| `user_id`             | BIGINT    | validated user identifier                                               |
| `user_session_clean`  | STRING    | the raw `user_session`, trimmed of whitespace (non-null)                |
| `batch_id`            | STRING    | retained pipeline run identifier from bronze ingestion                  |
| `ingest_ts`           | TIMESTAMP | retained bronze ingestion timestamp                                     |
| `year`                | STRING    | partition column from bronze layer                                      |
| `month`               | STRING    | partition column from bronze layer                                      |

# Quarantine Layer (`ecommerce_quarantine`)

- **Storage:** partitioned parquet
  contains records that failed one or more validation checks during the bronze-to-silver process.

| Column Name         | Data Type | Description                                                                                                |
| :------------------ | :-------- | :--------------------------------------------------------------------------------------------------------- |
| `_corrupt_record`   | STRING    | captured landing payload when a CSV row could not be parsed                                               |
| [All Bronze Fields] | [Various] | retains the original fields from the Bronze Layer                                                          |
| [All Silver Fields] | [Various] | includes the partially cleansed fields up to the point of failure                                          |
| `quarantine_reason` | STRING    | a semicolon-separated list of quality checks the record failed (e.g., `invalid_event_time; missing_price`) |

# Gold Layer (`certified_finance_revenue`)

- **Storage:** Apache Iceberg
  curated daily financial and engagement metrics aggregated by product category.

| Column Name      | Data Type | Description                                                                        |
| :--------------- | :-------- | :--------------------------------------------------------------------------------- |
| `event_date`     | DATE      | the specific calendar date of the aggregated metrics, derived form `event_time_ts` |
| `category_code`  | STRING    | the cleaned category code. Nulls are coalesced to the string "uncategorized"       |
| `total_revenue`  | DOUBLE    | the sum of price for all events where `event_type_clean` is "purchase"             |
| `purchase_count` | BIGINT    | the total number of successful "purchase" events                                   |
| `unique_users`   | BIGINT    | the distinct count of `user_id`s that interacted with the category on this data    |
| `year`           | INT       | _Partition Column:_ cast to integer for optimal iceberg performance                |
| `month`          | INT       | _Partition Column:_ cast to integer for optimal iceberg performance                |

# Audit Log (`pipeline_audit_logs`)

- **Storage:** Parquet
  operational run-level metrics used to monitor pipeline health

| Column Name          | Data Type | Description                                                     |
| :------------------- | :-------- | :-------------------------------------------------------------- |
| `batch_id`           | STRING    | the pipeline run identifier evaluated                           |
| `run_ts`             | TIMESTAMP | the exact timestamp the audit script was executed               |
| `total_records`      | BIGINT    | the total number of rows evaluated in this batch                |
| `valid_records`      | BIGINT    | the number of rows that successfully routed to the silver layer |
| `quarantine_records` | BIGINT    | the number of rows routed to the quarantine layer               |
| `data_health_score`  | DOUBLE    | the percentage of healthy data                                  |

# Daily Funnel Conversion View (`bi_v_daily_funnel`)

- **Type:** Athena SQL View
  This view aggregates daily user engagement across the conversion funnel (`view`, `cart`, and `purchase`) at the product category level.

| Column Name             | Data Type | Description                                                      |
| :---------------------- | :-------- | :--------------------------------------------------------------- |
| `event_date`            | DATE      | date of event                                                    |
| `category_code`         | STRING    | product category hierarchy (defaults to `uncategorized if null`) |
| `total_views`           | BIGINT    | count of all `view` events                                       |
| `total_carts`           | BIGINT    | count of all `cart` events                                       |
| `total_purchases`       | BIGINT    | count of all `purchase` events                                   |
| `view_to_purchase_rate` | DOUBLE    | percetage of views that resulted in a purchase                   |

# Monthly Brand Performance (`bi_v_brand_performance`)

- **Type:** Athena SQL View
  This view aggregates purchase events from the silver layer to track brand-level performance on a montly basis. It is designed for BI analysts to identify top-performing brands, monitor units sold, and measure unique customer acquisition per brand over time.

| Column Name        | Data Type | Description                                        |
| :----------------- | :-------- | :------------------------------------------------- |
| `year`             | STRING    | partition year                                     |
| `month`            | STRING    | partition month                                    |
| `brand`            | STRING    | cleaned brand name                                 |
| `total_revenue`    | DOUBLE    | total revenue generated by the brand for the month |
| `units_sold`       | BIGINT    | total number of items purchased from this brand    |
| `unique_customers` | BIGINT    | number of distinct users who bought this brand     |

# Category Summary Rollup (bi_v_category_summary)

- **Type:** Athena SQL View
  This view provides a montly pre-aggregated rollup of the daily financial metrics found inthe Gold Iceberg table.

| Column Name            | Data Type | Description                                             |
| :--------------------- | :-------- | :------------------------------------------------------ |
| `year`                 | INT       | partition                                               |
| `month`                | INT       | partition                                               |
| `category_code`        | STRING    | product category hierarchy                              |
| `monthly_revenue`      | DOUBLE    | total category revenue for the given month              |
| `monthly_purchases`    | BIGINT    | total transaction count for the category                |
| `monthly_unique_users` | BIGINT    | distinct users interacting with the category that month |
