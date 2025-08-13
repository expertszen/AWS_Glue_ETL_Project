import sys
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql.functions import col, upper, year, month, to_date

args = getResolvedOptions(sys.argv, [
    'JOB_NAME',
    'JDBC_URL',
    'JDBC_USER',
    'JDBC_PASSWORD',
    'S3_OUTPUT_PATH'
])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Read customer table
customer_df = spark.read.format("jdbc") \
    .option("url", args['JDBC_URL']) \
    .option("dbtable", "customer") \
    .option("user", args['JDBC_USER']) \
    .option("password", args['JDBC_PASSWORD']) \
    .load()

# Read orders table
orders_df = spark.read.format("jdbc") \
    .option("url", args['JDBC_URL']) \
    .option("dbtable", "orders") \
    .option("user", args['JDBC_USER']) \
    .option("password", args['JDBC_PASSWORD']) \
    .load()

# Transformations:
# - Filter only ACTIVE customers
# - Join with orders on customer_id
# - Extract year, month from order_date
# - Convert all customer names to uppercase
customer_df = customer_df.filter(col("status") == "ACTIVE").withColumn("name", upper(col("name")))
orders_df = orders_df.withColumn("order_date", to_date(col("order_date"))) \
                     .withColumn("year", year(col("order_date"))) \
                     .withColumn("month", month(col("order_date")))

result_df = orders_df.join(customer_df, "customer_id", "inner") \
    .select("customer_id", "name", "order_id", "order_date", "amount", "year", "month")

# Write output to S3 partitioned by year/month
result_df.write.mode("overwrite") \
    .partitionBy("year", "month") \
    .parquet(args['S3_OUTPUT_PATH'])

job.commit()
