import sys, uuid
from pyspark.sql import SparkSession, functions as F, types as T

from logging_utils import get_logger
from error_utils import ETLError, stage_handler

def get_args():
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("--JOB_NAME", required=True)
    parser.add_argument("--SOURCE", required=True)
    parser.add_argument("--TARGET", required=True)
    parser.add_argument("--CORRELATION_ID", required=False)
    args = parser.parse_args()
    return args

@stage_handler("Read Data")
def read_data(spark, source):
    return spark.read.option("header", True).csv(source)

@stage_handler("Transform Data")
def transform_data(df):
    df_clean = df.dropna(subset=["customer_id", "order_id"])
    df_clean = df_clean.withColumn("amount", F.col("amount").cast(T.DoubleType()))
    df_clean = df_clean.dropDuplicates(["order_id", "customer_id", "order_timestamp"])
    df_clean = df_clean.withColumn("year", F.year(F.to_timestamp("order_timestamp")))
    df_clean = df_clean.withColumn("month", F.month(F.to_timestamp("order_timestamp")))
    return df_clean

@stage_handler("Write Data")
def write_data(df, target):
    df.write.mode("overwrite").partitionBy("year", "month").parquet(target)

def main():
    args = get_args()
    corr_id = args.CORRELATION_ID or str(uuid.uuid4())
    logger = get_logger("GlueETLJob", corr_id)
    logger.info(f"Starting job {args.JOB_NAME} with correlation ID {corr_id}")

    try:
        spark = SparkSession.builder.appName(args.JOB_NAME).getOrCreate()
        df = read_data(spark, args.SOURCE)
        logger.info(f"Read {df.count()} records from source")
        df_transformed = transform_data(df)
        logger.info(f"Transformed data to {df_transformed.count()} records")
        write_data(df_transformed, args.TARGET)
        logger.info("Data written successfully")
    except ETLError as e:
        logger.error(f"ETL Error at stage {e.stage}: {str(e)}")
        sys.exit(1)
    except Exception as e:
        logger.error(f"Unexpected Error: {str(e)}")
        sys.exit(1)

if __name__ == "__main__":
    main()
