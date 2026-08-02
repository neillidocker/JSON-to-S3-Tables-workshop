import sys
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, BooleanType
import logging

logger = logging.getLogger()
logger.setLevel(logging.INFO)

# ---- Job Parameters ----
args = getResolvedOptions(sys.argv, [
    "JOB_NAME",
    "SOURCE_BUCKET",
    "SOURCE_PREFIX",
    "S3_TABLE_NAMESPACE"
])

# ---- Spark Session with Iceberg + S3 Tables REST catalog ----
sc = SparkContext()
spark = SparkSession.builder \
    .appName("JSONToS3TablesIceberg") \
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
    .config("spark.sql.defaultCatalog", "s3tablescatalog") \
    .config("spark.sql.catalog.s3tablescatalog", "org.apache.iceberg.spark.SparkCatalog") \
    .config("spark.sql.catalog.s3tablescatalog.type", "rest") \
    .config("spark.sql.catalog.s3tablescatalog.io-impl", "org.apache.iceberg.aws.s3.S3FileIO") \
    .config("spark.sql.catalog.s3tablescatalog.rest-metrics-reporting-enabled", "false") \
    .config("spark.sql.parquet.enableVectorizedReader", "false") \
    .getOrCreate()

glueContext = GlueContext(spark.sparkContext)
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

source_bucket = args["SOURCE_BUCKET"]
source_prefix = args["SOURCE_PREFIX"]
namespace = args["S3_TABLE_NAMESPACE"]

# Create namespace
spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")
logger.info(f"Namespace '{namespace}' ready")


# ============================================================
# ETL: Orders
# ============================================================
def process_orders():
    logger.info("Processing orders...")
    orders_path = f"s3://{source_bucket}/{source_prefix}orders.json"
    df = spark.read.json(orders_path)

    # ETL transforms: cast types, compute total, extract date parts, normalize strings
    df = df.withColumn("order_date", F.to_timestamp("order_date")) \
           .withColumn("quantity", F.col("quantity").cast(IntegerType())) \
           .withColumn("unit_price", F.col("unit_price").cast(DoubleType())) \
           .withColumn("total_amount", F.round(F.col("quantity") * F.col("unit_price"), 2)) \
           .withColumn("order_year", F.year("order_date")) \
           .withColumn("order_month", F.month("order_date")) \
           .withColumn("status", F.lower(F.trim(F.col("status")))) \
           .withColumn("shipping_state", F.upper(F.trim(F.col("shipping_state")))) \
           .withColumn("etl_loaded_at", F.current_timestamp())

    record_count = df.count()
    logger.info(f"Orders: {record_count} records after transform")
    df.printSchema()

    # Write to S3 Tables as Iceberg
    full_table = f"{namespace}.orders"
    df.createOrReplaceTempView("tmp_orders")

    cols_ddl = ", ".join([f"`{f.name}` {f.dataType.simpleString()}" for f in df.schema.fields])
    # CREATE OR REPLACE (not IF NOT EXISTS) so the table schema always matches
    # the current source data, even if columns are added/removed between runs.
    spark.sql(f"CREATE OR REPLACE TABLE {full_table} ({cols_ddl}) USING ICEBERG")
    spark.sql(f"INSERT OVERWRITE {full_table} SELECT * FROM tmp_orders")

    written = spark.sql(f"SELECT COUNT(*) AS cnt FROM {full_table}").collect()[0]["cnt"]
    logger.info(f"Orders written: {written} records")
    spark.sql(f"SELECT * FROM {full_table} LIMIT 5").show(truncate=False)
    return written


# ============================================================
# ETL: Products
# ============================================================
def process_products():
    logger.info("Processing products...")
    products_path = f"s3://{source_bucket}/{source_prefix}products.json"
    df = spark.read.json(products_path)

    # ETL transforms: cast types, add price tier, normalize strings
    df = df.withColumn("created_at", F.to_timestamp("created_at")) \
           .withColumn("base_price", F.col("base_price").cast(DoubleType())) \
           .withColumn("weight_kg", F.col("weight_kg").cast(DoubleType())) \
           .withColumn("in_stock", F.col("in_stock").cast(BooleanType())) \
           .withColumn("rating", F.col("rating").cast(DoubleType())) \
           .withColumn("price_tier", F.when(F.col("base_price") < 50, "budget")
                                      .when(F.col("base_price") < 150, "mid-range")
                                      .otherwise("premium")) \
           .withColumn("category", F.lower(F.trim(F.col("category")))) \
           .withColumn("subcategory", F.lower(F.trim(F.col("subcategory")))) \
           .withColumn("etl_loaded_at", F.current_timestamp())

    record_count = df.count()
    logger.info(f"Products: {record_count} records after transform")
    df.printSchema()

    full_table = f"{namespace}.products"
    df.createOrReplaceTempView("tmp_products")

    cols_ddl = ", ".join([f"`{f.name}` {f.dataType.simpleString()}" for f in df.schema.fields])
    # CREATE OR REPLACE (not IF NOT EXISTS) so the table schema always matches
    # the current source data, even if columns are added/removed between runs.
    spark.sql(f"CREATE OR REPLACE TABLE {full_table} ({cols_ddl}) USING ICEBERG")
    spark.sql(f"INSERT OVERWRITE {full_table} SELECT * FROM tmp_products")

    written = spark.sql(f"SELECT COUNT(*) AS cnt FROM {full_table}").collect()[0]["cnt"]
    logger.info(f"Products written: {written} records")
    spark.sql(f"SELECT * FROM {full_table} LIMIT 5").show(truncate=False)
    return written


# ============================================================
# Main
# ============================================================
if __name__ == "__main__":
    logger.info("Starting JSON to S3 Tables ETL")
    orders_count = process_orders()
    products_count = process_products()
    logger.info(f"ETL complete: orders={orders_count}, products={products_count}")
    job.commit()
