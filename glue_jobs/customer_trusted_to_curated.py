import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsgluedq.transforms import EvaluateDataQuality
from awsglue import DynamicFrame

def sparkSqlQuery(glueContext, query, mapping, transformation_ctx) -> DynamicFrame:
    for alias, frame in mapping.items():
        frame.toDF().createOrReplaceTempView(alias)
    result = spark.sql(query)
    return DynamicFrame.fromDF(result, glueContext, transformation_ctx)
args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Default ruleset used by all target nodes with data quality enabled
DEFAULT_DATA_QUALITY_RULESET = """
    Rules = [
        ColumnCount > 0
    ]
"""

# Script generated for node AWS Glue Data Catalog - acc
AWSGlueDataCatalogacc_node1767470561973 = glueContext.create_dynamic_frame.from_catalog(database="stedi", table_name="accelerometer_trusted", transformation_ctx="AWSGlueDataCatalogacc_node1767470561973")

# Script generated for node AWS Glue Data Catalog - cust
AWSGlueDataCatalogcust_node1767470213579 = glueContext.create_dynamic_frame.from_catalog(database="stedi", table_name="customer_trusted", transformation_ctx="AWSGlueDataCatalogcust_node1767470213579")

# Script generated for node SQL Query
SqlQuery2684 = '''
SELECT DISTINCT cust.*
FROM cust
INNER JOIN acc
ON cust.email = acc.user

'''
SQLQuery_node1767470710858 = sparkSqlQuery(glueContext, query = SqlQuery2684, mapping = {"cust":AWSGlueDataCatalogcust_node1767470213579, "acc":AWSGlueDataCatalogacc_node1767470561973}, transformation_ctx = "SQLQuery_node1767470710858")

# Script generated for node Amazon S3
EvaluateDataQuality().process_rows(frame=SQLQuery_node1767470710858, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1767470022597", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
AmazonS3_node1767470793975 = glueContext.getSink(path="s3://stedi-jay-datalake/customer_curated/", connection_type="s3", updateBehavior="UPDATE_IN_DATABASE", partitionKeys=[], enableUpdateCatalog=True, transformation_ctx="AmazonS3_node1767470793975")
AmazonS3_node1767470793975.setCatalogInfo(catalogDatabase="stedi",catalogTableName="customer_curated")
AmazonS3_node1767470793975.setFormat("glueparquet", compression="snappy")
AmazonS3_node1767470793975.writeFrame(SQLQuery_node1767470710858)
job.commit()