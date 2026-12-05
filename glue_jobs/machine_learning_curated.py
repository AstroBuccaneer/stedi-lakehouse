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

# Script generated for node Step Trainer Trusted
StepTrainerTrusted_node1 = glueContext.create_dynamic_frame.from_catalog(
    database=DATABASE,
    table_name="step_trainer_trusted",
    transformation_ctx="StepTrainerTrusted_node1",
)

# Script generated for node Accelerometer Trusted
AccelerometerTrusted_node2 = glueContext.create_dynamic_frame.from_catalog(
    database=DATABASE,
    table_name="accelerometer_trusted",
    transformation_ctx="AccelerometerTrusted_node2",
)

# Script generated for node Join ML (step_trainer_trusted + accelerometer_trusted on sensor reading time = timestamp)
JoinML_query = """
    select s.sensorReadingTime, s.serialNumber, s.distanceFromObject, a.x, a.y, a.z
    from step_trainer_trusted s
    inner join accelerometer_trusted a on s.sensorReadingTime = a.`timestamp`
"""
JoinML_node3 = sparkSqlQuery(
    glueContext,
    query=JoinML_query,
    mapping={"step_trainer_trusted": StepTrainerTrusted_node1, "accelerometer_trusted": AccelerometerTrusted_node2},
    transformation_ctx="JoinML_node3",
)

# Script generated for node Machine Learning Curated
# "Create a table in the Data Catalog and, on subsequent runs, update the schema and add new partitions"
sink = glueContext.getSink(
    path=f"s3://{BUCKET}/machine_learning/curated/",
    connection_type="s3",
    updateBehavior="UPDATE_IN_DATABASE",
    partitionKeys=[],
    enableUpdateCatalog=True,
    transformation_ctx="JoinML_node3_sink",
)
sink.setCatalogInfo(catalogDatabase=DATABASE, catalogTableName="machine_learning_curated")
sink.setFormat("json")
sink.writeFrame(JoinML_node3)
job.commit()
