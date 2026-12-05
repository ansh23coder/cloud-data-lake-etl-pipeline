"""
AWS Glue PySpark ETL job: raw CSV -> validated/curated Parquet + quarantine.

Expected Glue job parameters:
  --JOB_NAME
  --RAW_S3_PATH
  --CURATED_S3_PATH
  --QUARANTINE_S3_PATH
  --DATABASE_NAME
  --TABLE_NAME

Enable Glue job bookmarks in the job parameters:
  --enable-job-bookmarks true

The source DynamicFrame has a transformation_ctx so Glue can track source
objects between runs. Upload each new batch as a new object under RAW_S3_PATH.
"""
import sys
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql import types as T

args = getResolvedOptions(
    sys.argv,
    [
        "JOB_NAME",
        "RAW_S3_PATH",
        "CURATED_S3_PATH",
        "QUARANTINE_S3_PATH",
        "DATABASE_NAME",
        "TABLE_NAME",
    ],
)

sc = SparkContext.getOrCreate()
glue_context = GlueContext(sc)
spark = glue_context.spark_session
job = Job(glue_context)
job.init(args["JOB_NAME"], args)

# Glue bookmarks work with Glue DynamicFrame sources and transformation_ctx.
source_dyf = glue_context.create_dynamic_frame.from_options(
    connection_type="s3",
    connection_options={
        "paths": [args["RAW_S3_PATH"]],
        "recurse": True,
    },
    format="csv",
    format_options={
        "withHeader": True,
        "separator": ",",
        "quoteChar": '"',
    },
    transformation_ctx="raw_orders_source",
)

raw_df = source_dyf.toDF()
input_count = raw_df.count()
print("Input records discovered by this run: {}".format(input_count))

# Normalize headers and cast fields. Invalid casts become null and are rejected.
df = raw_df.select(
    F.trim(F.col("order_id").cast("string")).alias("order_id"),
    F.trim(F.col("customer_id").cast("string")).alias("customer_id"),
    F.trim(F.col("product").cast("string")).alias("product"),
    F.col("quantity").cast(T.IntegerType()).alias("quantity"),
    F.col("unit_price").cast(T.DoubleType()).alias("unit_price"),
    F.to_date(F.col("order_date"), "yyyy-MM-dd").alias("order_date"),
    F.trim(F.col("region").cast("string")).alias("region"),
    F.lower(F.trim(F.col("status").cast("string"))).alias("status"),
)

reason = F.concat_ws(
    "; ",
    F.when(F.col("order_id").isNull() | (F.col("order_id") == ""), F.lit("missing_order_id")),
    F.when(F.col("customer_id").isNull() | (F.col("customer_id") == ""), F.lit("missing_customer_id")),
    F.when(F.col("product").isNull() | (F.col("product") == ""), F.lit("missing_product")),
    F.when(F.col("quantity").isNull(), F.lit("invalid_quantity")),
    F.when(F.col("quantity") <= 0, F.lit("quantity_must_be_positive")),
    F.when(F.col("unit_price").isNull(), F.lit("invalid_unit_price")),
    F.when(F.col("unit_price") <= 0, F.lit("unit_price_must_be_positive")),
    F.when(F.col("order_date").isNull(), F.lit("invalid_or_missing_order_date")),
    F.when(F.col("region").isNull() | (F.col("region") == ""), F.lit("missing_region")),
    F.when(F.col("status").isNull() | (F.col("status") == ""), F.lit("missing_status")),
)

checked = df.withColumn("rejection_reason", reason)
rejected = checked.filter(F.col("rejection_reason") != "")
valid = checked.filter(F.col("rejection_reason") == "").drop("rejection_reason")

# Keep one record per order_id in the current input batch.
valid = valid.dropDuplicates(["order_id"])

valid = (
    valid
    .withColumn("total_amount", F.round(F.col("quantity") * F.col("unit_price"), 2))
    .withColumn("order_year", F.year("order_date"))
    .withColumn("order_month", F.month("order_date"))
    .withColumn("etl_processed_at", F.current_timestamp())
)

valid_count = valid.count()
rejected_count = rejected.count()
print("Valid records: {}".format(valid_count))
print("Rejected records: {}".format(rejected_count))

if rejected_count > 0:
    (
        rejected
        .withColumn("etl_rejected_at", F.current_timestamp())
        .write
        .mode("append")
        .option("header", True)
        .csv(args["QUARANTINE_S3_PATH"])
    )

if valid_count > 0:
    (
        valid
        .write
        .mode("append")
        .format("parquet")
        .partitionBy("order_year", "order_month")
        .save(args["CURATED_S3_PATH"])
    )

print(
    "ETL completed. input={}, valid={}, rejected={}".format(
        input_count, valid_count, rejected_count
    )
)

# Commit bookmark state only after writes complete successfully.
job.commit()