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

# Script generated for node AWS Glue Data Catalog - step
AWSGlueDataCatalogstep_node1767471199580 = glueContext.create_dynamic_frame.from_catalog(database="stedi", table_name="step_trainer_landing", transformation_ctx="AWSGlueDataCatalogstep_node1767471199580")

# Script generated for node AWS Glue Data Catalog - cust
AWSGlueDataCatalogcust_node1767471267745 = glueContext.create_dynamic_frame.from_catalog(database="stedi", table_name="customer_curated", transformation_ctx="AWSGlueDataCatalogcust_node1767471267745")

# Script generated for node SQL Query
SqlQuery2584 = '''
SELECT *
FROM step
WHERE step.serialnumber IN (
    SELECT DISTINCT serialnumber
    FROM cust
)

'''
SQLQuery_node1767471333815 = sparkSqlQuery(glueContext, query = SqlQuery2584, mapping = {"step":AWSGlueDataCatalogstep_node1767471199580, "cust":AWSGlueDataCatalogcust_node1767471267745}, transformation_ctx = "SQLQuery_node1767471333815")

# Script generated for node Amazon S3
EvaluateDataQuality().process_rows(frame=SQLQuery_node1767471333815, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1767470022597", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
AmazonS3_node1767471385094 = glueContext.getSink(path="s3://stedi-jay-datalake/step_trainer_trusted/", connection_type="s3", updateBehavior="UPDATE_IN_DATABASE", partitionKeys=[], enableUpdateCatalog=True, transformation_ctx="AmazonS3_node1767471385094")
AmazonS3_node1767471385094.setCatalogInfo(catalogDatabase="stedi",catalogTableName="step_trainer_trusted")
AmazonS3_node1767471385094.setFormat("glueparquet", compression="snappy")
AmazonS3_node1767471385094.writeFrame(SQLQuery_node1767471333815)
job.commit()