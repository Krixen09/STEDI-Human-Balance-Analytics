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
AWSGlueDataCatalogacc_node1767473308614 = glueContext.create_dynamic_frame.from_catalog(database="stedi", table_name="accelerometer_trusted", transformation_ctx="AWSGlueDataCatalogacc_node1767473308614")

# Script generated for node AWS Glue Data Catalog - step
AWSGlueDataCatalogstep_node1767473305337 = glueContext.create_dynamic_frame.from_catalog(database="stedi", table_name="step_trainer_trusted", transformation_ctx="AWSGlueDataCatalogstep_node1767473305337")

# Script generated for node SQL Query
SqlQuery2719 = '''
SELECT
    step.sensorreadingtime,
    step.serialnumber,
    step.distancefromobject,
    acc.x,
    acc.y,
    acc.z
FROM step
INNER JOIN acc
ON step.sensorreadingtime = acc.timestamp

'''
SQLQuery_node1767473422526 = sparkSqlQuery(glueContext, query = SqlQuery2719, mapping = {"step":AWSGlueDataCatalogstep_node1767473305337, "acc":AWSGlueDataCatalogacc_node1767473308614}, transformation_ctx = "SQLQuery_node1767473422526")

# Script generated for node Amazon S3
EvaluateDataQuality().process_rows(frame=SQLQuery_node1767473422526, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1767470022597", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
AmazonS3_node1767473530669 = glueContext.getSink(path="s3://stedi-jay-datalake/machine_learning_curated/", connection_type="s3", updateBehavior="UPDATE_IN_DATABASE", partitionKeys=[], enableUpdateCatalog=True, transformation_ctx="AmazonS3_node1767473530669")
AmazonS3_node1767473530669.setCatalogInfo(catalogDatabase="stedi",catalogTableName="machine_learning_curated")
AmazonS3_node1767473530669.setFormat("glueparquet", compression="snappy")
AmazonS3_node1767473530669.writeFrame(SQLQuery_node1767473422526)
job.commit()