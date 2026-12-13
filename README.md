# Multi-Agent ETL Pipeline with LangGraph on AWS

## Business Overview

Data engineering teams receive files in formats such as CSV, JSON, XML, spreadsheets, and semi-structured logs. Onboarding new sources can require manual schema mapping, transformation development, monitoring, and troubleshooting. This project explores how agents can assist with those tasks across an AWS data lake.

## Importance of AI-Assisted Data Engineering

- **Dynamic schema understanding.** Profile new datasets and infer structure and data types.
- **Intelligent orchestration.** Coordinate ingestion, transformation, monitoring, and retries through shared workflow state.
- **Assisted recovery.** Use job failure context to propose corrections and retry failed runs.

## Key Features

- **Event-driven orchestration.** An S3 upload triggers an AWS Lambda function that runs the LangGraph workflow for profiling, transformation, recovery, analytics, and reporting.
- **Distributed ETL.** AWS Glue processes data through the Bronze, Silver, and Gold layers using PySpark.
- **Observability.** DynamoDB records metadata and agent traces, CloudWatch provides failure context, and SNS delivers notifications.

## Aim

Build an AWS ETL workflow that profiles datasets, generates transformations, runs distributed jobs, monitors failures, and assists with recovery to reduce repetitive engineering work.

## Tech Stack

| Component | Technology |
| --- | --- |
| Languages | Python, SQL |
| Libraries | LangGraph, LangChain, PySpark, Boto3 |
| AWS services | S3, Lambda, Glue, DynamoDB, SNS, CloudWatch, IAM, Athena |
| Model and API | GPT-4o-mini via the OpenAI API |

## Data Description

The design targets multiple domains and formats, including CSV, JSON, XML, Parquet, TSV, Excel, Avro, ORC, and semi-structured logs. These are formats listed in the solution design. Compatibility depends on the configured Glue runtime and the transformation used. The source archive provides JSON and CSV examples covering airports, on-time reporting, patient records, and supply chain data.

## Approach

1. Upload a raw dataset to the Bronze layer of the S3 data lake.
2. Use the S3 upload event to trigger the Lambda function that runs the LangGraph workflow.
3. Have the Profiler Agent identify the input format, schema, columns, and logical data types.
4. Record metadata and execution traces in DynamoDB.
5. Have the Engineer Agent generate PySpark transformation logic based on the inferred schema, then save the script in S3.
6. Run the transformation with AWS Glue and write cleaned data as Parquet in the Silver layer.
7. Have the Analytics Agent generate aggregations for downstream analysis in the Gold layer.
8. Save curated outputs in S3 and use a Glue crawler to register the dataset in the Glue Data Catalog for querying.
9. Use the Healing Agent to analyze failure context and regenerate transformation logic for a retry.
10. Send SNS notifications for monitoring and escalation.

## Note

- The workflow is a prototype for assisting data engineering teams. It can produce incorrect or incomplete transformations for unfamiliar inputs.
- The supplied Glue example executes generated Python. Use reviewed transformations and an isolated, least-privilege environment for any evaluation.
- The design uses an SNS notification to escalate failures for human review if automated recovery fails.
- OpenAI and AWS usage may incur charges. Monitor usage and remove unused AWS resources after evaluation.

## Architecture Diagram

![Original AWS architecture diagram for the multi-agent ETL pipeline](architecture.png)

*Diagram from the project’s Solution Methodology document.*

## Project Files

| File | What it does |
| --- | --- |
| [LangGraph_Code.py](LangGraph_Code.py) | Defines the workflow state, agent nodes, conditional routing, AWS service calls, and Lambda handler. |
| [AI_Glue_Sample_code.py](AI_Glue_Sample_code.py) | Provides the sample Glue job runner for PySpark transformations. |
| [GLUE_JOB_PARAMETERS.MD](GLUE_JOB_PARAMETERS.MD) | Documents additional Spark settings used by the Glue job. |
| [Lambda Layers.MD](Lambda%20Layers.MD) | Documents how to package dependencies into Lambda layers. |
| [architecture.png](architecture.png) | Contains the original diagram extracted from the solution PDF. |
