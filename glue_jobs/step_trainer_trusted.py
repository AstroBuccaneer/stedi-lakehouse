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

# Script generated for node Step Trainer Landing
StepTrainerLanding_node1 = glueContext.create_dynamic_frame.from_options(
    format_options={"multiline": False},
    connection_type="s3",
    format="json",
    connection_options={"paths": [f"s3://{BUCKET}/step_trainer/landing/"], "recurse": True},
    transformation_ctx="StepTrainerLanding_node1",
)

# Script generated for node Customer Curated
CustomerCurated_node2 = glueContext.create_dynamic_frame.from_catalog(
    database=DATABASE,
    table_name="customer_curated",
    transformation_ctx="CustomerCurated_node2",
)

# Script generated for node Join Trusted (step_trainer_landing + customer_curated on serial number)
JoinTrusted_query = """
    select distinct s.*
    from step_trainer_landing s
    inner join customer_curated c on s.serialNumber = c.serialNumber
"""
JoinTrusted_node3 = sparkSqlQuery(
    glueContext,
    query=JoinTrusted_query,
    mapping={"step_trainer_landing": StepTrainerLanding_node1, "customer_curated": CustomerCurated_node2},
    transformation_ctx="JoinTrusted_node3",
)

# Script generated for node Step Trainer Trusted
# "Create a table in the Data Catalog and, on subsequent runs, update the schema and add new partitions"
sink = glueContext.getSink(
    path=f"s3://{BUCKET}/step_trainer/trusted/",
    connection_type="s3",
    updateBehavior="UPDATE_IN_DATABASE",
    partitionKeys=[],
    enableUpdateCatalog=True,
    transformation_ctx="JoinTrusted_node3_sink",
)
sink.setCatalogInfo(catalogDatabase=DATABASE, catalogTableName="step_trainer_trusted")
sink.setFormat("json")
sink.writeFrame(JoinTrusted_node3)
job.commit()
