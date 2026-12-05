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

# Script generated for node Accelerometer Landing
AccelerometerLanding_node1 = glueContext.create_dynamic_frame.from_options(
    format_options={"multiline": False},
    connection_type="s3",
    format="json",
    connection_options={"paths": [f"s3://{BUCKET}/accelerometer/landing/"], "recurse": True},
    transformation_ctx="AccelerometerLanding_node1",
)

# Script generated for node Customer Trusted
CustomerTrusted_node2 = glueContext.create_dynamic_frame.from_catalog(
    database=DATABASE,
    table_name="customer_trusted",
    transformation_ctx="CustomerTrusted_node2",
)

# Script generated for node Join Privacy (customer_trusted + accelerometer_landing on email; accelerometer columns only)
JoinPrivacy_query = """
    select a.`user`, a.`timestamp`, a.x, a.y, a.z
    from accelerometer_landing a
    inner join customer_trusted c on a.`user` = c.email
"""
JoinPrivacy_node3 = sparkSqlQuery(
    glueContext,
    query=JoinPrivacy_query,
    mapping={"accelerometer_landing": AccelerometerLanding_node1, "customer_trusted": CustomerTrusted_node2},
    transformation_ctx="JoinPrivacy_node3",
)

# Script generated for node Accelerometer Trusted
# "Create a table in the Data Catalog and, on subsequent runs, update the schema and add new partitions"
sink = glueContext.getSink(
    path=f"s3://{BUCKET}/accelerometer/trusted/",
    connection_type="s3",
    updateBehavior="UPDATE_IN_DATABASE",
    partitionKeys=[],
    enableUpdateCatalog=True,
    transformation_ctx="JoinPrivacy_node3_sink",
)
sink.setCatalogInfo(catalogDatabase=DATABASE, catalogTableName="accelerometer_trusted")
sink.setFormat("json")
sink.writeFrame(JoinPrivacy_node3)
job.commit()
