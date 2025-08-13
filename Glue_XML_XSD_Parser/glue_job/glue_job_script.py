import sys
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql.functions import col, to_date, year, month
from pyspark.sql.types import *
from lxml import etree

args = getResolvedOptions(sys.argv, [
    'JOB_NAME',
    'XSD_S3_PATH',
    'XML_S3_PATH',
    'OUTPUT_S3_PATH'
])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

xsd_file = spark.sparkContext.wholeTextFiles(args['XSD_S3_PATH']).collect()[0][1]
schema_root = etree.XML(xsd_file.encode())

def xsd_to_spark_schema(xsd_root):
    ns = {'xs': 'http://www.w3.org/2001/XMLSchema'}
    elements = xsd_root.xpath('//xs:element[@name]', namespaces=ns)
    fields = []
    
    for elem in elements:
        // <xs:element name="transaction_id" type="xs:int"/>

        name = elem.attrib.get('name') // transaction_id
        type_ = elem.attrib.get('type', 'xs:string') // xs:int
        spark_type = StringType()
        if type_ in ('xs:int', 'xs:integer'):
            spark_type = IntegerType()
        elif type_ == 'xs:float':
            spark_type = FloatType()
        elif type_ == 'xs:double':
            spark_type = DoubleType()
        elif type_ == 'xs:boolean':
            spark_type = BooleanType()
        elif type_ == 'xs:date':
            spark_type = DateType()
        elif type_ == 'xs:dateTime':
            spark_type = TimestampType()
        fields.append(StructField(name, spark_type, True))
    return StructType(fields)

schema = xsd_to_spark_schema(schema_root)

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
