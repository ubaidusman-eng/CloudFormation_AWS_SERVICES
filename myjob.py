import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job

# Read job arguments
args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Input and output paths
input_path = "s3://my-glue-demo-bucket-ubaid/input/"
output_path = "s3://my-glue-demo-bucket-ubaid/output/"

# Read CSV data from S3
datasource = glueContext.create_dynamic_frame.from_options(
    format_options={"withHeader": True, "separator": ","},
    connection_type="s3",
    format="csv",
    connection_options={"paths": [input_path]},
    transformation_ctx="datasource"
)

# Drop rows with null fields
cleaned_data = DropNullFields.apply(frame=datasource)

# Write cleaned data back to S3 as Parquet
glueContext.write_dynamic_frame.from_options(
    frame=cleaned_data,
    connection_type="s3",
    format="parquet",
    connection_options={"path": output_path, "partitionKeys": []},
    transformation_ctx="output"
)

job.commit()
