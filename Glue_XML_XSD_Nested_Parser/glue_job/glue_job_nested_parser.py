import sys
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql.functions import col, to_date, year, month
from pyspark.sql.types import *

args = getResolvedOptions(sys.argv, [
    'JOB_NAME',
    'XML_S3_PATH',
    'OUTPUT_S3_PATH'
])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Define schema manually for nested XML
schema = StructType([
    StructField("transaction_id", IntegerType(), True),
    StructField("customer", StructType([
        StructField("customer_id", IntegerType(), True),
        StructField("name", StringType(), True),
        StructField("email", StringType(), True)
    ]), True),
    StructField("amount", DoubleType(), True),
    StructField("transaction_date", StringType(), True),
    StructField("currency", StringType(), True)
])

xml_df = spark.read.format("com.databricks.spark.xml") \
    .option("rowTag", "transaction") \
    .schema(schema) \
    .load(args['XML_S3_PATH'])

xml_df = xml_df.withColumn("transaction_date", to_date(col("transaction_date"))) \
               .withColumn("year", year(col("transaction_date"))) \
               .withColumn("month", month(col("transaction_date")))

xml_df.write.mode("overwrite") \
    .partitionBy("year", "month") \
    .parquet(args['OUTPUT_S3_PATH'])

job.commit()
