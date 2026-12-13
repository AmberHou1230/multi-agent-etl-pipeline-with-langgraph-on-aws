import sys
import boto3
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job

# Fix: Dynamically collect fully expanded execution arguments
args = getResolvedOptions(
    sys.argv,
    [
        'JOB_NAME',
        'SCRIPT_LOCATION',
        'INPUT_PATH',
        'OUTPUT_PATH'
    ]
)

# Initialize Glue Engines
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Fix: Unpack path parameters into active local variables for the AI compilation scope
input_path = args['INPUT_PATH']
output_path = args['OUTPUT_PATH']

print(f"Bootloader Activated. Fetching script execution path targets from: {args['SCRIPT_LOCATION']}")

# Separate Bucket & Prefix strings from target script URI
path_stripped = args['SCRIPT_LOCATION'].replace("s3://", "")
bucket_name = path_stripped.split("/", 1)[0]
script_key = path_stripped.split("/", 1)[1]

# Download raw code string written by the Engineering Node
s3 = boto3.client('s3')
response = s3.get_object(Bucket=bucket_name, Key=script_key)
ai_generated_logic = response['Body'].read().decode('utf-8')

print("--------------------------------------------------")
print("INJECTING AI-GENERATED PYSPARK INFRASTRUCTURE CODE:")
print("--------------------------------------------------")

# Fix: Wrap the dynamic code evaluation in a runtime protection block
try:
    exec(ai_generated_logic)
except Exception as execution_error:
    print(f"AI EXECUTION FAILURE: {str(execution_error)}")
    raise execution_error

print("--------------------------------------------------")
print("WORKLOAD LOGIC SUCCESSFUL. COMMITTING FRAME TRANSACTION TRACES.")
print("--------------------------------------------------")

job.commit()