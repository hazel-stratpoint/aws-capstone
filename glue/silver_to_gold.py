import sys
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import functions as F

SILVER_INPUT_PATH = "s3://bea-aws-capstone/02-silver/"
QUARANTINE_INPUT_PATH = "s3://bea-aws-capstone/04-quarantine/"
AUDIT_OUTPUT_PATH = "s3://bea-aws-capstone/05-audit-logs/"

BATCH_ID = "batch-001" 
DATABASE_NAME = "bea_cap_gold"
GOLD_TABLE_NAME = f"glue_catalog.{DATABASE_NAME}.certified_finance_revenue"


def build_gold_metrics(silver_df):
    return (
        silver_df.withColumn("event_date", F.to_date(F.col("event_time_ts")))
        .withColumn("year", F.year(F.col("event_time_ts")).cast("int"))
        .withColumn("month", F.month(F.col("event_time_ts")).cast("int"))
        .withColumn("category_code", F.coalesce(F.col("category_code_clean"), F.lit("uncategorized")))
        .groupBy("event_date", "category_code", "year", "month")
        .agg(
            F.sum(F.when(F.col("event_type_clean") == "purchase", F.col("price")).otherwise(0.0)).alias("total_revenue"),
            F.sum(F.when(F.col("event_type_clean") == "purchase", 1).otherwise(0)).alias("purchase_count"),
            F.countDistinct("user_id").alias("unique_users"),
        )
        .select(
            "event_date",
            "category_code",
            "total_revenue",
            "purchase_count",
            "unique_users",
            "year",
            "month",
        )
    )


def build_quality_audit(spark, batch_id, total, valid, quarantine):
    score = 0.0 if total == 0 else (valid / total) * 100.0
    return spark.range(1).select(
        F.lit(batch_id).alias("batch_id"),
        F.current_timestamp().alias("run_ts"),
        F.lit(total).cast("bigint").alias("total_records"),
        F.lit(valid).cast("bigint").alias("valid_records"),
        F.lit(quarantine).cast("bigint").alias("quarantine_records"),
        F.lit(score).alias("data_health_score"),
    )


def main() -> None:
    args = getResolvedOptions(sys.argv, ["JOB_NAME"])
    sc = SparkContext()
    glue_context = GlueContext(sc)
    spark = glue_context.spark_session
    job = Job(glue_context)
    job.init(args["JOB_NAME"], args)

    # 1. Read Silver and Quarantine layers
    silver_df = spark.read.parquet(SILVER_INPUT_PATH).cache()
    quarantine_df = spark.read.parquet(QUARANTINE_INPUT_PATH).cache()

    valid_records = silver_df.count()
    quarantine_records = quarantine_df.count()
    total_records = valid_records + quarantine_records

    # 2. Build Gold metrics
    gold_df = build_gold_metrics(silver_df)

    # 3. Write directly into existing Iceberg table
    # Use partition overwrite so reruns replace the affected Gold partitions instead of duplicating them
    gold_df.writeTo(GOLD_TABLE_NAME).overwritePartitions()

    print(f"Successfully written metrics to Iceberg Gold table: {GOLD_TABLE_NAME}")

    # 4. Generate and save Quality Audit Logs
    audit_df = build_quality_audit(
        spark, BATCH_ID, total_records, valid_records, quarantine_records
    )
    audit_df.write.mode("overwrite").parquet(AUDIT_OUTPUT_PATH)

    print(f"Successfully populated quality audit logs at {AUDIT_OUTPUT_PATH}")

    job.commit()
    spark.stop()


if __name__ == "__main__":
    main()