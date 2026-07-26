import sys

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql import types as T

# S3 location configs and batch identifiers
LANDING_PATH = "s3://bea-aws-capstone/00-landing/ecommerce_data/"
BRONZE_OUTPUT_PATH = "s3://bea-aws-capstone/01-bronze/"
BATCH_ID = "batch-001"

# Explicit schema definition for raw CSV files
SOURCE_SCHEMA = T.StructType(
    [
        T.StructField("event_time", T.StringType(), True),
        T.StructField("event_type", T.StringType(), True),
        T.StructField("product_id", T.LongType(), True),
        T.StructField("category_id", T.LongType(), True),
        T.StructField("category_code", T.StringType(), True),
        T.StructField("brand", T.StringType(), True),
        T.StructField("price", T.DoubleType(), True),
        T.StructField("user_id", T.LongType(), True),
        T.StructField("user_session", T.StringType(), True),
        T.StructField("_corrupt_record", T.StringType(), True),
    ]
)


def main() -> None:
    # Resolve job arguments and initialize Glue/Spark environments
    args = getResolvedOptions(sys.argv, ["JOB_NAME"])
    sc = SparkContext()
    glue_context = GlueContext(sc)
    spark = glue_context.spark_session
    job = Job(glue_context)
    job.init(args["JOB_NAME"], args)

    # Read raw landing CSV files using explicit schema and parsing options
    # Spark automatically infers 'year' and 'month' columns from the source S3 paths
    landing_df = (
        spark.read.schema(SOURCE_SCHEMA)
        .option("header", True)
        .option("quote", '"')
        .option("escape", '"')
        .option("ignoreLeadingWhiteSpace", True)
        .option("ignoreTrailingWhiteSpace", True)
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .csv(LANDING_PATH)
    )

    # Add ingestion audit metadata
    bronze_df = landing_df.withColumn("batch_id", F.lit(BATCH_ID)).withColumn(
        "ingest_ts", F.current_timestamp()
    )

    # Overwrite target location in Bronze layer with partitioned Parquet output
    bronze_df.write.mode("overwrite").partitionBy("year", "month").parquet(BRONZE_OUTPUT_PATH)
    print(f"Successfully populated partitioned Bronze layer at {BRONZE_OUTPUT_PATH}")

    # Commit job run status to Glue state store and stop session
    job.commit()
    spark.stop()


if __name__ == "__main__":
    main()