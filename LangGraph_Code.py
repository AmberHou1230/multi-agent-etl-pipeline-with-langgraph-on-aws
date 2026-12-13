import json
import boto3
import uuid
import os
import time
import re
import io
import zipfile
import xml.etree.ElementTree as ET
import traceback
import requests
from datetime import datetime
from typing import TypedDict, Literal
from langgraph.graph import StateGraph, END
from urllib.parse import unquote_plus

# --- AWS Infrastructure Clients ---
s3 = boto3.client('s3')
glue = boto3.client('glue')
dynamodb = boto3.resource('dynamodb')
sns = boto3.client('sns')

# --- Environment Variables ---
SNS_TOPIC_ARN = os.environ['SNS_TOPIC_ARN']
DYNAMO_TRACES_TABLE = os.environ['DYNAMO_TRACES_TABLE']
DYNAMO_METADATA_TABLE = os.environ['DYNAMO_METADATA_TABLE']
GLUE_JOB_NAME = os.environ['GLUE_JOB_NAME']
OPENAI_API_KEY = os.environ['OPENAI_API_KEY']  
DATABASE_NAME = 'autonomous_ai_database'

# ==========================================
# STATE DEFINITION
# ==========================================
class PipelineState(TypedDict):
    execution_id: str
    target_bucket: str
    target_key: str
    file_format: str
    inferred_metadata: dict
    generated_code: str
    current_retry_count: int
    last_error_log: str
    pipeline_status: str

# ==========================================
# SYNTAX VALIDATION
# ==========================================
def compile_check(code: str):
    try:
        compile(code, '<string>', 'exec')
        return True, None
    except SyntaxError as e:
        return False, f"SyntaxError at line {e.lineno}: {e.msg}"
    except Exception as e:
        return False, f"Compile error: {str(e)}"

# ==========================================
# IMMUTABLE SANITIZER & INJECTOR
# ==========================================
def sanitize_generated_pyspark(code: str) -> str:
    # 0. Prevent recursive boilerplate duplication during Healing Agent loops
    boilerplate_markers = [
        r"import sys\nimport re\nfrom awsglue\.utils import getResolvedOptions.*?\n\n",
        r"args\s*=\s*getResolvedOptions.*?\n",
        r"input_path\s*=\s*args\['INPUT_PATH'\]\n",
        r"output_path\s*=\s*args\['OUTPUT_PATH'\]\n",
        r"glueContext\s*=\s*GlueContext\(SparkContext\.getOrCreate\(\)\)\n",
        r"spark\s*=\s*glueContext\.spark_session\n",
        r"job\s*=\s*Job\(glueContext\)\n",
        r"job\.init\('autonomous_job',\s*args\)\n",
        r"job\.commit\(\)"
    ]
    for marker in boilerplate_markers:
        code = re.sub(marker, "", code, flags=re.DOTALL | re.MULTILINE)

    # 1. Destroy LLM variable assignments that break the pipeline context
    code = re.sub(r"^[ \t]*(input_path|output_path|silver_path|gold_path|path|paths)\s*=.*$", "", code, flags=re.MULTILINE)

    # 2. Map dynamic read/write invocations directly to environment keys
    code = re.sub(r"\.parquet\(['\"][^'\"]+?['\"]\)", ".parquet(input_path)", code)
    code = re.sub(r"\.csv\(['\"][^'\"]+?['\"]\)", ".csv(input_path)", code)
    code = re.sub(r"\.json\(['\"][^'\"]+?['\"]\)", ".json(input_path)", code)
    code = re.sub(r"\.orc\(['\"][^'\"]+?['\"]\)", ".orc(input_path)", code)
    code = re.sub(r"\.load\(['\"][^'\"]+?['\"]\)", ".load(input_path)", code)

    # 3. Aggressively replace floating file paths that hallucinate directories
    placeholder_patterns = [
        (r"['\"]path_to_your_input_file['\"]", "input_path"),
        (r"['\"]input_file_path['\"]", "input_path"),
        (r"['\"]your_input_path['\"]", "input_path"),
        (r"['\"]path_to_input['\"]", "input_path"),
        (r"['\"]input_data\.csv['\"]", "input_path"),
        (r"['\"]silver_data\.parquet['\"]", "input_path"),
        (r"['\"]path_to_your_output_file['\"]", "output_path"),
        (r"['\"]output_file_path['\"]", "output_path"),
        (r"['\"]your_output_path['\"]", "output_path"),
        (r"['\"]path_to_output['\"]", "output_path"),
        (r"['\"]s3://[^'\"]+?['\"]", "input_path"),
        (r"['\"]file:[^'\"]+?['\"]", "input_path"), 
        (r"['\"]/path/to/[^'\"]+?['\"]", "input_path"),
    ]
    for pattern, replacement in placeholder_patterns:
        code = re.sub(pattern, replacement, code, flags=re.IGNORECASE)

    # 4. Enforce overwrite mode and partition logic safely
    code = re.sub(r'(\.write(?:\.format\([^)]+\))?)(\s*\.save\()', r"\1.mode('overwrite')\2", code)
    code = re.sub(r'(\.write)(\s*\.(?:parquet|csv|json|orc|avro)\()', r"\1.mode('overwrite')\2", code)
    code = re.sub(r"(\.mode\('overwrite'\))+", ".mode('overwrite')", code)

    # 5. Strip LLM SparkSession instantiations to prevent collisions
    code = re.sub(r"spark\s*=\s*SparkSession\.builder\s*.*?\.getOrCreate\(\)", "", code, flags=re.DOTALL)
    code = re.sub(r"from pyspark\.sql import SparkSession", "", code)

    # 6. Restore missing imports natively (Now deeply robust to prevent NameErrors)
    imports_to_add = []
    if any(x in code for x in ["col(", "lit(", "current_date", "explode", "F."]):
        imports_to_add.append("from pyspark.sql.functions import col, lit, current_date, current_timestamp, explode")
    if "F." in code:
        imports_to_add.append("import pyspark.sql.functions as F")
    if "reduce(" in code:
        imports_to_add.append("from functools import reduce")
    if "Type" in code:
        imports_to_add.append("from pyspark.sql.types import StringType, DoubleType, IntegerType, BooleanType, DateType, TimestampType, ArrayType, StructType")

    for imp in imports_to_add:
        if imp not in code:
            code = imp + "\n" + code

    # 7. Inject Absolute Environment Execution Boilerplate
    glue_boilerplate = (
        "import sys\n"
        "import re\n"
        "from awsglue.utils import getResolvedOptions\n"
        "from pyspark.context import SparkContext\n"
        "from awsglue.context import GlueContext\n"
        "from awsglue.job import Job\n"
        "from pyspark.sql import SparkSession\n\n"
        "args = getResolvedOptions(sys.argv, ['INPUT_PATH', 'OUTPUT_PATH'])\n"
        "input_path = args['INPUT_PATH']\n"
        "output_path = args['OUTPUT_PATH']\n\n"
        "glueContext = GlueContext(SparkContext.getOrCreate())\n"
        "spark = glueContext.spark_session\n"
        "job = Job(glueContext)\n"
        "job.init('autonomous_job', args)\n\n"
    )
    
    code = glue_boilerplate + code.strip() + "\n\njob.commit()\n"
    return code

# ==========================================
# UTILITIES
# ==========================================
def repair_json_string(raw_string: str) -> str:
    cleaned = raw_string.strip()
    cleaned = re.sub(r"'\s*([a-zA-Z0-9_]+)\s*'\s*:", r'"\1":', cleaned)
    cleaned = re.sub(r":\s*'([^']*)'", r': "\1"', cleaned)
    cleaned = re.sub(r",\s*([\]}])", r"\1", cleaned)
    cleaned = re.sub(r'^[^{[]*', '', cleaned)
    cleaned = re.sub(r'[^}\]]*$', '', cleaned)
    return cleaned

def extract_clean_json(t: str) -> str:
    t = t.strip()
    if "```json" in t:
        return t.split("```json")[1].split("```")[0].strip()
    if "```" in t:
        return t.split("```", 1)[1].split("```", 1)[0].strip()
    match = re.search(r'(\{.*\})', t, re.DOTALL)
    if match:
        return match.group(1)
    return t

def clean_code_block(t: str) -> str:
    if "```python" in t:
        return t.split("```python")[1].split("```")[0].strip()
    if "```" in t:
        return t.split("```", 1)[1].split("```", 1)[0].strip()
    return t.strip()

def log_reasoning_trace(e_id: str, agent: str, thought: str):
    try:
        dynamodb.Table(DYNAMO_TRACES_TABLE).put_item(Item={
            'execution_id': e_id,
            'timestamp': datetime.now().isoformat(),
            'agent_node': agent,
            'reasoning_thought': thought
        })
    except Exception as e:
        print(f"Failed to log trace: {e}")

def fetch_cloudwatch_failure_context(run_id: str) -> str:
    try:
        return glue.get_job_run(JobName=GLUE_JOB_NAME, RunId=run_id)['JobRun'].get('ErrorMessage', 'Failed')
    except Exception:
        return "Glue Job Failed"

# ==========================================
# OPENAI REST API CLIENT
# ==========================================
def query_openai(sys_msg: str, user_msg: str) -> str:
    url = "https://api.openai.com/v1/chat/completions"
    headers = {
        "Authorization": f"Bearer {OPENAI_API_KEY}",
        "Content-Type": "application/json"
    }
    payload = {
        "model": "gpt-4o",
        "messages": [
            {"role": "system", "content": sys_msg},
            {"role": "user", "content": user_msg}
        ],
        "temperature": 0.0
    }
    try:
        resp = requests.post(url, json=payload, headers=headers)
        if resp.status_code == 200:
            data = resp.json()
            return data["choices"][0]["message"]["content"].strip()
        else:
            print(f"OpenAI API error {resp.status_code}: {resp.text}")
            return '{"format": "UNKNOWN", "inferred_schema": {}}'
    except Exception as e:
        print(f"OpenAI Error: {e}")
        return '{"format": "UNKNOWN", "inferred_schema": {}}'

# ==========================================
# MULTI-AGENT WORKFLOW ORCHESTRATION NODES
# ==========================================
def observer_dispatcher_agent(state: PipelineState) -> PipelineState:
    exec_id = str(uuid.uuid4())
    state['execution_id'] = exec_id
    state['current_retry_count'] = 0
    state['pipeline_status'] = "RUNNING"
    log_reasoning_trace(exec_id, "Observer/Dispatcher", f"Waking up for: s3://{state['target_bucket']}/{state['target_key']}")
    return state

def profiler_agent(state: PipelineState) -> PipelineState:
    log_reasoning_trace(state['execution_id'], "Profiler Agent", "Executing metadata extraction.")
    target_key_lower = state['target_key'].lower()
    is_excel = any(ext in target_key_lower for ext in ['.xlsx', '.xls', '.xlsm'])

    if is_excel:
        state['file_format'] = 'EXCEL'
        try:
            file_obj = s3.get_object(Bucket=state['target_bucket'], Key=state['target_key'])
            file_bytes = file_obj['Body'].read()
            headers = []
            with zipfile.ZipFile(io.BytesIO(file_bytes)) as z:
                shared_strings = []
                if 'xl/sharedStrings.xml' in z.namelist():
                    ss_xml = z.read('xl/sharedStrings.xml')
                    ss_root = ET.fromstring(ss_xml)
                    for t_node in ss_root.findall('.//{http://schemas.openxmlformats.org/spreadsheetml/2006/main}t'):
                        shared_strings.append(t_node.text)
                if 'xl/worksheets/sheet1.xml' in z.namelist():
                    sheet_xml = z.read('xl/worksheets/sheet1.xml')
                    sheet_root = ET.fromstring(sheet_xml)
                    row_1 = sheet_root.find('.//{http://schemas.openxmlformats.org/spreadsheetml/2006/main}row[@r="1"]')
                    if row_1 is not None:
                        for cell in row_1.findall('{http://schemas.openxmlformats.org/spreadsheetml/2006/main}c'):
                            cell_type = cell.get('t')
                            val_node = cell.find('{http://schemas.openxmlformats.org/spreadsheetml/2006/main}v')
                            if val_node is not None:
                                val_idx = int(val_node.text)
                                if cell_type == 's' and val_idx < len(shared_strings):
                                    headers.append(str(shared_strings[val_idx]).strip())
                                else:
                                    headers.append(str(val_idx).strip())
            if not headers:
                headers = ["extracted_column_" + str(i) for i in range(1, 10)]
        except Exception:
            headers = ["extracted_column_" + str(i) for i in range(1, 10)]

        system_prompt = "You are an Expert Data Architect. Analyze the headers and return JSON with keys: 'format', 'inferred_schema'."
        user_context = f"Format: EXCEL\nHeaders: {json.dumps(headers)}"
        ai_response = query_openai(system_prompt, user_context)
    else:
        response = s3.get_object(Bucket=state['target_bucket'], Key=state['target_key'], Range='bytes=0-200000')
        raw_sample_string = response['Body'].read().decode('utf-8', errors='ignore')
        system_prompt = "Analyze sample and determine format (CSV/JSON/etc) and schema. Return JSON with 'format', 'inferred_schema'."
        ai_response = query_openai(system_prompt, f"Raw Sample:\n{raw_sample_string}")

    try:
        cleaned = repair_json_string(extract_clean_json(ai_response))
        profile_results = json.loads(cleaned)
    except Exception as e:
        print(f"JSON parse error: {e}")
        profile_results = {"format": "UNKNOWN", "inferred_schema": {}}

    if is_excel:
        profile_results['format'] = 'EXCEL'

    state['file_format'] = profile_results.get('format', 'UNKNOWN').upper()
    state['inferred_metadata'] = profile_results

    dynamodb.Table(DYNAMO_METADATA_TABLE).put_item(Item={
        'dataset_id': state['target_key'],
        'detected_format': state['file_format'],
        'captured_schema': json.dumps(profile_results.get('inferred_schema')),
        'last_updated': datetime.now().isoformat()
    })
    return state

def engineer_agent(state: PipelineState) -> PipelineState:
    system_prompt = (
        "You are a Principal Enterprise Data Engineering Agent responsible for generating resilient, "
        "production-grade PySpark transformation pipelines for ANY raw dataset format.\n\n"
        "STRICT EXECUTION RULES:\n"
        "1. Do NOT define or declare variables named input_path or output_path manually. They exist globally.\n"
        "2. READ FORMATS:\n"
        " - EXCEL: import pandas as pd; pandas_df = pd.read_excel(input_path); df = spark.createDataFrame(pandas_df)\n"
        " - CSV: spark.read.option('header','true').option('inferSchema','true').csv(input_path)\n"
        " - JSON: spark.read.option('multiline','true').json(input_path)\n\n"
        "3. NESTED JSON FLATTENING: If the dataframe has only 1 root column, flatten it:\n"
        " import pyspark.sql.functions as F\n"
        " root_col = df.columns[0]\n"
        " if 'Array' in str(df.schema[root_col].dataType):\n"
        "    df = df.select(F.explode(root_col).alias('exp')).select('exp.*')\n"
        " else:\n"
        "    df = df.select(f'{root_col}.*')\n\n"
        "4. TRANSFORMATIONS:\n"
        "   1. STANDARDIZATION: Rename all columns to clean snake_case IMMEDIATELY using EXACTLY this logic:\n"
        "      df = df.toDF(*[re.sub(r'[^a-zA-Z0-9]+', '_', c).strip('_').lower() for c in df.columns])\n"
        "   2. DEDUPLICATION: Remove exact duplicate rows using dropDuplicates().\n"
        "   3. QUALITY ENFORCEMENT: Remove completely empty rows using df.dropna(how='all'). Do NOT guess primary keys.\n"
        "   4. DATA CASTING: Cast numeric-looking string columns to DoubleType or IntegerType dynamically.\n"
        "   5. METADATA ENRICHMENT: Add an 'ingestion_date' column (current_date) and an 'ingestion_timestamp' (current_timestamp).\n\n"
        "5. Final output MUST use: df.write.mode('overwrite').partitionBy('ingestion_date').parquet(output_path)\n"
        "Return ONLY executable PySpark code logic."
    )

    user_context = (
        f"Target Dataset Format: {state['file_format']}\n"
        f"Profile Parameters: {json.dumps(state['inferred_metadata'])}\n"
    )

    final_code = None
    last_error = ""

    for attempt in range(3):
        try:
            if last_error:
                retry_prompt = f"\nPrevious syntax error:\n{last_error}\nFix it and output clear valid python logic."
                response = query_openai(system_prompt, user_context + retry_prompt)
            else:
                response = query_openai(system_prompt, user_context)

            raw_code = clean_code_block(response)
            sanitized = sanitize_generated_pyspark(raw_code)
            ok, err = compile_check(sanitized)
            if ok:
                final_code = sanitized
                log_reasoning_trace(state['execution_id'], "Engineer Agent", f"Script generated successfully on attempt {attempt+1}.")
                break
            else:
                last_error = err
        except Exception as e:
            last_error = str(e)

    if final_code is None:
        error_msg = f"AI failed to generate valid PySpark after 3 attempts. Last error: {last_error}"
        log_reasoning_trace(state['execution_id'], "Engineer Agent", error_msg)
        raise RuntimeError(error_msg)

    state['generated_code'] = final_code
    s3.put_object(Bucket=state['target_bucket'], Key=f"scripts/{state['execution_id']}.py", Body=final_code)
    return state

def operator_agent(state: PipelineState) -> PipelineState:
    script_s3_uri = "s3://{}/scripts/{}.py".format(state['target_bucket'], state['execution_id'])
    input_path = "s3://{}/{}".format(state['target_bucket'], state['target_key'])
    output_path = "s3://{}/silver/{}/".format(state['target_bucket'], state['execution_id'])

    glue_arguments = {
        '--SCRIPT_LOCATION': script_s3_uri,
        '--INPUT_PATH': input_path,
        '--OUTPUT_PATH': output_path
    }
    if state['file_format'] == "EXCEL":
        glue_arguments['--additional-python-modules'] = 'openpyxl,pandas'

    try:
        run_response = glue.start_job_run(JobName=GLUE_JOB_NAME, Arguments=glue_arguments)
        job_run_id = run_response['JobRunId']
        while True:
            status = glue.get_job_run(JobName=GLUE_JOB_NAME, RunId=job_run_id)['JobRun']['JobRunState']
            if status in ['SUCCEEDED', 'FAILED', 'STOPPED', 'TIMEOUT']: break
            time.sleep(15)
        
        state['pipeline_status'] = "COMPUTE_SUCCESS" if status == 'SUCCEEDED' else "FAILED"
        if status != 'SUCCEEDED':
            state['last_error_log'] = fetch_cloudwatch_failure_context(job_run_id)
            log_reasoning_trace(state['execution_id'], "Operator Agent", f"Silver execution failed: {state['last_error_log']}")
    except Exception as error:
        state['pipeline_status'] = "FAILED"
        state['last_error_log'] = str(error)
    return state

def gold_analytics_agent(state: PipelineState) -> PipelineState:
    clean_dataset_name = state['target_key'].split('/')[-1]
    for ext in ['.csv', '.xlsx', '.json', '.parquet', '.avro', '.orc', '.tsv', '.log', '.logs']:
        clean_dataset_name = clean_dataset_name.replace(ext, '')
    clean_dataset_name = re.sub(r'[^a-zA-Z0-9_]', '_', clean_dataset_name)
    gold_path = f"s3://{state['target_bucket']}/gold/{clean_dataset_name}/"
    silver_path = f"s3://{state['target_bucket']}/silver/{state['execution_id']}/"

    system_prompt = (
        "You are an expert Data Engineer. Generate a robust PySpark aggregation script for the Gold Layer.\n"
        "STRICT RULES:\n"
        "1. Read Silver data using: df = spark.read.parquet(input_path)\n"
        "2. MANDATORY COLUMNS: You MUST always include 'ingestion_date' and 'ingestion_timestamp' in your logic.\n"
        "3. DYNAMIC DISCOVERY: Write Python logic to inspect df.dtypes. Identify numeric columns for SUM/AVG and categorical columns for grouping.\n"
        "4. MANDATORY GROUPING: You must group by the categorical columns AND 'ingestion_date'.\n"
        "5. OUTPUT: df.write.mode('overwrite').partitionBy('ingestion_date').parquet(output_path)\n"
        "6. Return ONLY executable Python code without markdown formatting."
    )
    
    final_gold_code = None
    last_error = ""

    for attempt in range(3):
        try:
            prompt_context = "Write the dynamic schema aggregation script based on the rules."
            if last_error:
                prompt_context += f"\n\nPrevious failure error log: {last_error}\nFix the logic."
            
            gold_code_raw = clean_code_block(query_openai(system_prompt, prompt_context))
            gold_code = sanitize_generated_pyspark(gold_code_raw)
            ok, err = compile_check(gold_code)
            if ok:
                final_gold_code = gold_code
                break
            else:
                last_error = err
        except Exception as e:
            last_error = str(e)

    if final_gold_code is None:
        state['pipeline_status'] = "GOLD_FAILED"
        state['last_error_log'] = f"Gold script generation failure: {last_error}"
        return state

    script_gold_key = f"scripts/gold_{state['execution_id']}.py"
    s3.put_object(Bucket=state['target_bucket'], Key=script_gold_key, Body=final_gold_code)

    try:
        run_response = glue.start_job_run(
            JobName=GLUE_JOB_NAME,
            Arguments={
                '--SCRIPT_LOCATION': f"s3://{state['target_bucket']}/{script_gold_key}",
                '--INPUT_PATH': silver_path,
                '--OUTPUT_PATH': gold_path
            }
        )
        gold_job_run_id = run_response['JobRunId']
        while True:
            status = glue.get_job_run(JobName=GLUE_JOB_NAME, RunId=gold_job_run_id)['JobRun']['JobRunState']
            if status in ['SUCCEEDED', 'FAILED', 'STOPPED', 'TIMEOUT']: break
            time.sleep(15)
        
        if status != 'SUCCEEDED':
            state['pipeline_status'] = "GOLD_FAILED"
            state['last_error_log'] = fetch_cloudwatch_failure_context(gold_job_run_id)
            log_reasoning_trace(state['execution_id'], "Gold Agent", f"Gold execution failed: {state['last_error_log']}")
            return state
    except Exception as gold_ex:
        state['pipeline_status'] = "GOLD_FAILED"
        state['last_error_log'] = str(gold_ex)
        return state


    # --- PURE GLUE CRAWLER CATALOGING FLOW ---
    table_name = f"gold_{clean_dataset_name.lower()}"
    try:
        glue.delete_table(DatabaseName=DATABASE_NAME, Name=table_name)
    except Exception:
        pass

    try:
        role = glue.get_job(JobName=GLUE_JOB_NAME)['Job']['Role']
        crawler_name = f"crawler_{table_name}"
        
        try:
            glue.update_crawler(
                Name=crawler_name, 
                Role=role, 
                DatabaseName=DATABASE_NAME,
                Targets={'S3Targets': [{'Path': gold_path}]},
                TablePrefix='gold_',
                SchemaChangePolicy={'UpdateBehavior': 'UPDATE_IN_DATABASE', 'DeleteBehavior': 'DEPRECATE_IN_DATABASE'},
                RecrawlPolicy={'RecrawlBehavior': 'CRAWL_EVERYTHING'}
            )
        except Exception:
            glue.create_crawler(
                Name=crawler_name, 
                Role=role, 
                DatabaseName=DATABASE_NAME,
                Targets={'S3Targets': [{'Path': gold_path}]},
                TablePrefix='gold_',
                SchemaChangePolicy={'UpdateBehavior': 'UPDATE_IN_DATABASE', 'DeleteBehavior': 'DEPRECATE_IN_DATABASE'},
                RecrawlPolicy={'RecrawlBehavior': 'CRAWL_EVERYTHING'}
            )
            
        glue.start_crawler(Name=crawler_name)
        while True:
            if glue.get_crawler(Name=crawler_name)['Crawler']['State'] == 'READY':
                break
            time.sleep(10)
    except Exception as crawler_error:
        state['pipeline_status'] = "GOLD_FAILED"
        state['last_error_log'] = f"Crawler Failure: {str(crawler_error)}"
        return state

    state['pipeline_status'] = "SUCCEEDED"
    return state

def healing_agent(state: PipelineState) -> PipelineState:
    state['current_retry_count'] += 1
    log_reasoning_trace(state['execution_id'], "Healing Agent", f"Attempting recovery #{state['current_retry_count']}")

    # =========================================================================
    # DETECTIVE STEP: INSPECT THE ENVIRONMENT
    # =========================================================================
    diagnostic_report = f"EXECUTION ID: {state['execution_id']}\n"
    
    # 1. Check if the Silver Layer (Output of previous step) is empty
    try:
        prefix = f"silver/{state['execution_id']}/"
        response = s3.list_objects_v2(Bucket=state['target_bucket'], Prefix=prefix)
        if 'Contents' not in response:
            diagnostic_report += "CRITICAL: Silver layer is empty. The previous transformation job dropped all data.\n"
        else:
            diagnostic_report += "Silver layer contains data. Transformation worked, likely a column mismatch in Gold.\n"
    except Exception as e:
        diagnostic_report += f"Could not inspect Silver S3 bucket: {str(e)}\n"

    # 2. Add Schema Context for the AI
    raw_schema = state['inferred_metadata'].get('inferred_schema', {})
    silver_columns = [re.sub(r'[^a-zA-Z0-9]+', '_', c).strip('_').lower() for c in raw_schema.keys()]
    silver_columns.extend(['ingestion_date', 'ingestion_timestamp'])
    diagnostic_report += f"\nEXPECTED SILVER COLUMNS: {silver_columns}\n"

    # =========================================================================
    # HEALING STEP: AI REPAIR WITH DIAGNOSTICS
    # =========================================================================
    system_prompt = (
        "You are a Senior Data Reliability Engineer. Your goal is to repair broken ETL pipelines.\n"
        "DIAGNOSTIC PROTOCOL:\n"
        "1. Analyze the 'DIAGNOSTIC REPORT' and 'EXECUTION FAILURE LOG'.\n"
        "2. If the report says Silver layer is empty, the issue is an OVER-AGGRESSIVE FILTER in the previous code. "
        "   RELAX the filter (e.g., use dropna(how='all') instead of dropping specific primary keys).\n"
        "3. If the error is 'Unresolved Column', you MUST ensure your PySpark logic explicitly references "
        "   columns from the 'EXPECTED SILVER COLUMNS' list provided.\n"
        "4. If the error is 'Partition column not found', ensure 'ingestion_date' is included in your groupBy() and write() operations.\n"
        "STRICT RULES:\n"
        "- Do NOT declare input_path or output_path.\n"
        "- Return ONLY clean, executable PySpark code. No markdown, no comments."
    )
    
    context = f"{diagnostic_report}\nPREVIOUS CODE:\n{state['generated_code']}\n\nFAILURE LOG:\n{state['last_error_log']}"

    final_code = None
    for attempt in range(3):
        try:
            repaired_raw = clean_code_block(query_openai(system_prompt, context))
            repaired = sanitize_generated_pyspark(repaired_raw)
            ok, err = compile_check(repaired)
            if ok:
                final_code = repaired
                break
            else:
                context += f"\n\nNew Linting Error: {err}. Fix this."
        except Exception as e:
            context += f"\n\nRetry failed due to: {str(e)}"

    if final_code is None:
        error_msg = "Healing Agent failed after 3 attempts. Manual intervention required."
        log_reasoning_trace(state['execution_id'], "Healing Agent", error_msg)
        raise RuntimeError(error_msg)

    state['generated_code'] = final_code
    s3.put_object(Bucket=state['target_bucket'], Key=f"scripts/{state['execution_id']}.py", Body=final_code)
    
    # Reset status so the pipeline tries the operator node again with the new code
    state['pipeline_status'] = "HEALED" 
    return state
    
    
def analyst_reporter_agent(state: PipelineState) -> PipelineState:
    issue_desc = "None" if state['pipeline_status'] in ["SUCCEEDED", "HEALED"] else state.get('last_error_log', '')
    sns.publish(TopicArn=SNS_TOPIC_ARN, Subject=f"Pipeline Alert - {state['pipeline_status']}", Message=f"File: {state['target_key']}\nStatus: {state['pipeline_status']}\nIssue: {issue_desc}")
    return state

# ==========================================
# RE-ROUTING CONDITIONAL WORKFLOW EDGES
# ==========================================
def operator_routing_conditional_edge(state: PipelineState) -> Literal["gold_analytics_node", "healing_node", "reporter_node"]:
    if state['pipeline_status'] == "COMPUTE_SUCCESS":
        return "gold_analytics_node"
    return "healing_node" if state['current_retry_count'] < 3 else "reporter_node"

def gold_routing_conditional_edge(state: PipelineState) -> Literal["reporter_node", "healing_node"]:
    if state['pipeline_status'] == "GOLD_FAILED" and state['current_retry_count'] < 3:
        return "healing_node"
    return "reporter_node"

def healing_routing_conditional_edge(state: PipelineState) -> Literal["operator_node", "gold_analytics_node"]:
    if state['pipeline_status'] == "GOLD_FAILED":
        return "gold_analytics_node"
    return "operator_node"

# ==========================================
# GRAPH DEFINITION
# ==========================================
workflow = StateGraph(PipelineState)
workflow.add_node("observer_node", observer_dispatcher_agent)
workflow.add_node("profiler_node", profiler_agent)
workflow.add_node("engineer_node", engineer_agent)
workflow.add_node("operator_node", operator_agent)
workflow.add_node("gold_analytics_node", gold_analytics_agent)
workflow.add_node("healing_node", healing_agent)
workflow.add_node("reporter_node", analyst_reporter_agent)

workflow.set_entry_point("observer_node")
workflow.add_edge("observer_node", "profiler_node")
workflow.add_edge("profiler_node", "engineer_node")
workflow.add_edge("engineer_node", "operator_node")

workflow.add_conditional_edges("operator_node", operator_routing_conditional_edge, {"gold_analytics_node": "gold_analytics_node", "healing_node": "healing_node", "reporter_node": "reporter_node"})
workflow.add_conditional_edges("gold_analytics_node", gold_routing_conditional_edge, {"healing_node": "healing_node", "reporter_node": "reporter_node"})
workflow.add_conditional_edges("healing_node", healing_routing_conditional_edge, {"operator_node": "operator_node", "gold_analytics_node": "gold_analytics_node"})
workflow.add_edge("reporter_node", END)

compiled_agent_brain = workflow.compile()

def lambda_handler(event, context):
    try:
        s3_record = event['Records'][0]['s3']
        target_bucket = s3_record['bucket']['name']
        target_key = unquote_plus(s3_record['object']['key'])
        if target_key.endswith("/") or not target_key.startswith("bronze/"):
            return {"status": "Ignored"}

        initial_state: PipelineState = {
            "execution_id": "", "target_bucket": target_bucket, "target_key": target_key,
            "file_format": "", "inferred_metadata": {}, "generated_code": "",
            "current_retry_count": 0, "last_error_log": "", "pipeline_status": "PENDING"
        }
        compiled_agent_brain.invoke(initial_state)
        return {"status": "Success"}
    except Exception as e:
        print(f"Lambda Error: {e}")
        return {"status": "Error"}