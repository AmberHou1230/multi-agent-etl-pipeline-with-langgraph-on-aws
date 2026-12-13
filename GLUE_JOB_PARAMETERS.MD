### Configure AWS Glue Job Parameters

Before running the autonomous pipeline, you need to configure an additional Spark parameter in your AWS Glue Job.

#### Step 1: Open the AWS Glue Job

- Go to the AWS Glue Console.
- Open your Glue Job (for example, AI Glue Job).
- Navigate to the Advanced properties section.
- Scroll down to Job parameters.
- Click Add new parameter.

Configure the parameter as follows:

 Key	    Value
--conf	    spark.eventLog.rolling.enabled=true --conf spark.sql.catalog.glue_catalog.glue.skip-name-validation=true

#### After adding the parameter, save the Glue Job.

Why is this configuration required?

This project dynamically generates and executes PySpark code using AI agents. During execution, Spark interacts with the AWS Glue Data Catalog and continuously writes Spark event logs. These additional Spark configurations improve compatibility and reliability for autonomous pipeline execution.

-- spark.eventLog.rolling.enabled=true

This enables rolling Spark event logs instead of creating one continuously growing log file.

