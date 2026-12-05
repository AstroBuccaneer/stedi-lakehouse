import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.dynamicframe import DynamicFrame

BUCKET = "stedi-alexander-2026"
DATABASE = "stedi"


def sparkSqlQuery(glueContext, query, mapping, transformation_ctx) -> DynamicFrame:
    for alias, frame in mapping.items():
        frame.toDF().createOrReplaceTempView(alias)
    result = spark.sql(query)
    return DynamicFrame.fromDF(result, glueContext, transformation_ctx)


args = getResolvedOptions(sys.argv, ["JOB_NAME"])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

# Script generated for node Customer Landing
CustomerLanding_node1 = glueContext.create_dynamic_frame.from_options(
    format_options={"multiline": False},
    connection_type="s3",
    format="json",
    connection_options={"paths": [f"s3://{BUCKET}/customer/landing/"], "recurse": True},
    transformation_ctx="CustomerLanding_node1",
)

# Script generated for node Share With Research (drops rows with no research consent date)
ShareWithResearch_query = """
    select * from customer_landing where shareWithResearchAsOfDate is not null
"""
ShareWithResearch_node2 = sparkSqlQuery(
    glueContext,
    query=ShareWithResearch_query,
    mapping={"customer_landing": CustomerLanding_node1},
    transformation_ctx="ShareWithResearch_node2",
)

# Script generated for node Customer Trusted
# "Create a table in the Data Catalog and, on subsequent runs, update the schema and add new partitions"
sink = glueContext.getSink(
    path=f"s3://{BUCKET}/customer/trusted/",
    connection_type="s3",
    updateBehavior="UPDATE_IN_DATABASE",
    partitionKeys=[],
    enableUpdateCatalog=True,
    transformation_ctx="ShareWithResearch_node2_sink",
)
sink.setCatalogInfo(catalogDatabase=DATABASE, catalogTableName="customer_trusted")
sink.setFormat("json")
sink.writeFrame(ShareWithResearch_node2)
job.commit()
