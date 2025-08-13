### Complex AWS Glue JDBC Multi-Table ETL Example

This project demonstrates how to:
1. Connect to a JDBC database using AWS Glue and PySpark.
2. Read two tables: `customer` and `orders`.
3. Apply the following transformations:
   - Filter only ACTIVE customers.
   - Join customer and order data on `customer_id`.
   - Extract `year` and `month` from `order_date`.
   - Convert customer names to uppercase.
4. Write the resulting data into S3 in Parquet format, partitioned by `year` and `month`.

#### Test Data
- CSV files for both tables are provided under `sample_data/`.

#### Required Parameters for Job
- `JDBC_URL`
- `JDBC_USER`
- `JDBC_PASSWORD`
- `S3_OUTPUT_PATH`

Deploy this in Glue Studio or using Python Shell jobs with appropriate IAM and network access.

