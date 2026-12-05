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

# Script generated for node Customer Trusted
CustomerTrusted_node1 = glueContext.create_dynamic_frame.from_catalog(
    database=DATABASE,
    table_name="customer_trusted",
    transformation_ctx="CustomerTrusted_node1",
)

# Script generated for node Accelerometer Trusted
AccelerometerTrusted_node2 = glueContext.create_dynamic_frame.from_catalog(
    database=DATABASE,
    table_name="accelerometer_trusted",
    transformation_ctx="AccelerometerTrusted_node2",
)

# Script generated for node Join Curated (customer_trusted + accelerometer_trusted on email; customer columns only, no duplicates)
JoinCurated_query = """
    select distinct c.*
    from customer_trusted c
    inner join (select distinct `user` as user_email from accelerometer_trusted) a
        on c.email = a.user_email
"""
JoinCurated_node3 = sparkSqlQuery(
    glueContext,
    query=JoinCurated_query,
    mapping={"customer_trusted": CustomerTrusted_node1, "accelerometer_trusted": AccelerometerTrusted_node2},
    transformation_ctx="JoinCurated_node3",
)

# Script generated for node Customer Curated
# "Create a table in the Data Catalog and, on subsequent runs, update the schema and add new partitions"
sink = glueContext.getSink(
    path=f"s3://{BUCKET}/customer/curated/",
    connection_type="s3",
    updateBehavior="UPDATE_IN_DATABASE",
    partitionKeys=[],
    enableUpdateCatalog=True,
    transformation_ctx="JoinCurated_node3_sink",
)
sink.setCatalogInfo(catalogDatabase=DATABASE, catalogTableName="customer_curated")
sink.setFormat("json")
sink.writeFrame(JoinCurated_node3)
job.commit()
