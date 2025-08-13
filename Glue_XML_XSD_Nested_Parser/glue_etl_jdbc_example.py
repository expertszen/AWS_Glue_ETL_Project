import sys
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.dynamicframe import DynamicFrame
import boto3
import json

args = getResolvedOptions(sys.argv,
    ['JOB_NAME', 'secret_arn', 'src_catalog_db', 'src_table', 'dest_table', 'connection_name'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Retrieve credentials from Secrets Manager
sm = boto3.client("secretsmanager")
secret = json.loads(sm.get_secret_value(SecretId=args['secret_arn'])['SecretString'])
jdbc_url = secret['db_url']
user = secret['db_username']
password = secret['db_password']

# Read source data from Glue Catalog (crawler)
dyf = glueContext.create_dynamic_frame.from_catalog(
    database=args['src_catalog_db'], table_name=args['src_table']
)

# Perform transformations (example: flatten, cast types, enrich)
# e.g., drop duplicates, add ingestion timestamp
df = dyf.toDF()
df = df.dropDuplicates(['id']).withColumn("ingested_at", spark.funcs.current_timestamp())

# Convert to DynamicFrame
dyf2 = DynamicFrame.fromDF(df, glueContext, "dyf2")

# Write to JDBC target table
glueContext.write_dynamic_frame.from_options(
    frame=dyf2,
    connection_type="jdbc",
    connection_options={
      "url": jdbc_url,
      "dbtable": args['dest_table'],
      "user": user,
      "password": password,
      "connectionName": args['connection_name'],
      # for larger batch, tuning bulkSize
      "bulkSize": "1000"
    }
)

job.commit()