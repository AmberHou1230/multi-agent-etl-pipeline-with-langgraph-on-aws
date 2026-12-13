# Creating Lambda Layers

## 1. Agent Layer

### Build and Package
```bash
# Clean start
mkdir -p agent_layer/python && cd agent_layer

# Force pip to download Python 3.12 Linux-64 bit binaries
pip install \
    --platform manylinux2014_x86_64 \
    --implementation cp \
    --python-version 3.12 \
    --only-binary=:all: \
    -t python/ \
    langgraph langchain-core langchain-aws pydantic

# Zip up the python directory cleanly
zip -r langgraph_layer.zip python/


### Deploy to AWS
Upload langgraph_layer.zip to your S3 bucket.

- Go to AWS Lambda Console -> Layers -> Create layer.

- Choose "Upload a file from Amazon S3" and provide the S3 URL.

- Set compatible runtimes to Python 3.12 and create the layer.

- Add the newly created layer to your Lambda function.
```

## 2. Agent Layer
```bash

Build and Package
Bash
# Clean start
mkdir -p openai_layer/python
cd openai_layer

# Force pip to download Python 3.12 Linux-64 bit binaries
pip install \
    --platform manylinux2014_x86_64 \
    --implementation cp \
    --python-version 3.12 \
    --only-binary=:all: \
    -t python/ \
    openai

# Zip up the python directory cleanly
zip -r openai_layer.zip python/

# Upload directly to S3

- aws s3 cp openai_layer.zip s3://your-bucket-name/

### Deploy to AWS
- Go to AWS Lambda Console -> Layers -> Create layer.

- Name the layer openai-layer (or your preferred name).

- Choose "Upload a file from Amazon S3" and paste the S3 URL: https://your-bucket-name.s3.amazonaws.com/openai_layer.zip

- Set compatible runtimes to Python 3.12.

- Click Create.

- Navigate to your Lambda function, click Layers, then Add a layer.

- Choose Custom layers and select the openai-layer you just created.

- Click Add.

```

### IAM Policy

#### You just need to give your Lambda function's IAM Role the iam:PassRole permission. Here is exactly how to do it in the AWS Console:

- Open the AWS IAM Console (Identity and Access Management).

- On the left menu, click Roles.

- In the search bar, paste your Lambda's role name: Autonomous_Data_Orchestrator-role-gjfggprp and click on it.

- Under the Permissions tab, click the Add permissions dropdown button on the right, and select Create inline policy.

- Click on the JSON tab (instead of Visual).

- Delete whatever is in the box and paste this exact JSON:

{
    "Version": "2012-10-17",
    "Statement": [
        {
            "Effect": "Allow",
            "Action": "iam:PassRole",
            "Resource": "arn:aws:iam::000000000000:role/awsaiglue"
        }
    ]
}


- Click Next at the bottom.

- Give the policy a name (like AllowPassRoleToGlue).

- Click Create policy.
