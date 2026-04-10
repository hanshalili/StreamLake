# AWS Deployment Guide

## Prerequisites

- AWS account with the permissions listed below
- AWS CLI configured: `aws configure`
- Terraform 1.7+: https://terraform.io/downloads

## Required IAM Permissions

Your IAM identity needs:

```json
{
  "Effect": "Allow",
  "Action": [
    "s3:*",
    "glue:*",
    "athena:*",
    "iam:CreateRole",
    "iam:AttachRolePolicy",
    "iam:PutRolePolicy",
    "iam:PassRole",
    "iam:GetRole",
    "iam:ListRolePolicies",
    "iam:ListAttachedRolePolicies",
    "iam:DeleteRole",
    "iam:DetachRolePolicy",
    "iam:DeleteRolePolicy"
  ],
  "Resource": "*"
}
```

---

## Step 1: Initialize Terraform

```bash
cd infra
cp terraform.tfvars.example terraform.tfvars
# Edit terraform.tfvars — set aws_account_id to your 12-digit account ID
terraform init
```

---

## Step 2: Review the Infrastructure Plan

```bash
terraform plan
```

**Resources that will be created:**

| Resource | Count | Description |
|----------|-------|-------------|
| `aws_s3_bucket` | 1 | `stream-lake-{account_id}` with encryption + lifecycle |
| `aws_iam_role` | 2 | Glue crawler role + Flink access role |
| `aws_glue_catalog_database` | 1 | `stream_lake-dev` metastore database |
| `aws_glue_crawler` | 3 | bronze, silver, gold crawlers (hourly) |
| `aws_athena_workgroup` | 1 | `stream-lake-dev` with S3 output |
| `aws_athena_named_query` | 5 | Pre-built analytics queries |
| `aws_s3_object` | 9 | S3 prefix placeholders for warehouse structure |

Estimated monthly cost (dev, 10 events/sec): **~$3.50/month**

---

## Step 3: Apply Infrastructure

```bash
terraform apply
```

Type `yes` when prompted. Note the outputs:

```
bucket_name      = "stream-lake-123456789012"
glue_database    = "stream_lake-dev"
athena_workgroup = "stream-lake-dev"
flink_role_arn   = "arn:aws:iam::123456789012:role/stream-lake-flink-dev"
warehouse_path   = "s3://stream-lake-123456789012/warehouse"
```

---

## Step 4: Update Local Environment

Update `.env` with Terraform outputs:

```bash
S3_BUCKET_NAME=stream-lake-123456789012
GLUE_DATABASE=stream_lake-dev
GLUE_CATALOG_ID=123456789012
S3_WAREHOUSE_PATH=s3://stream-lake-123456789012/warehouse
```

---

## Step 5: Verify Glue Catalog

```bash
python lakehouse/glue_catalog.py --action verify
# Expected: "Database 'stream_lake-dev' exists"

python lakehouse/glue_catalog.py --action list-tables
# Initially empty — tables register when Flink jobs first run
```

---

## Step 6: Run the Pipeline

With AWS infrastructure in place, start Flink locally writing to AWS S3:

```bash
make up          # Start Kafka + Flink in Docker
make topics      # Create Kafka topics
make submit-all  # Submit all 3 Flink jobs → they write to S3
make produce     # Start event generator
```

Verify data arriving in S3:

```bash
aws s3 ls s3://stream-lake-123456789012/warehouse/bronze/events/ --recursive | head
```

---

## Step 7: Query with Athena

1. Open **AWS Console → Athena**
2. Switch workgroup to `stream-lake-dev`
3. Select database `stream_lake-dev`
4. Use pre-built saved queries or run from `analytics/gold_queries.sql`:

```sql
-- Revenue in the last hour
SELECT window_start, ROUND(total_revenue, 2) AS revenue, order_count
FROM gold_revenue_per_minute
WHERE window_start >= NOW() - INTERVAL '1' HOUR
ORDER BY window_start DESC;
```

---

## Production Considerations

### Flink on AWS (Amazon Managed Service for Apache Flink)

For production workloads, deploy Flink jobs to Amazon MSF instead of Docker:

1. Package Python job:
   ```bash
   zip -r bronze_job.zip flink/jobs/bronze_job.py
   aws s3 cp bronze_job.zip s3://stream-lake-{account}/jobs/
   ```
2. Create MSF application via AWS Console pointing to the job ZIP
3. Set environment variables (S3_BUCKET_NAME, GLUE_CATALOG_ID, etc.) in MSF app config

### Kafka on AWS (Amazon MSK)

Replace Docker Kafka with Amazon MSK for production:
- Update `KAFKA_BOOTSTRAP_SERVERS` in `.env` to MSK broker endpoints
- No other code changes required

---

## Cleanup

```bash
cd infra
terraform destroy
```

> **Warning:** This destroys the S3 bucket and all data. For dev environments
> `force_destroy = true` is set, so all objects are deleted automatically.
> In production, disable `force_destroy` before running destroy.

---

## Cost Estimate

| Service | Usage (dev) | Monthly Cost |
|---------|-------------|--------------|
| S3 (50 GB + requests) | ~50 GB stored | ~$1.25 |
| Athena | 100 queries × 1 MB avg | ~$0.05 |
| Glue Crawlers | 3 crawlers × hourly | ~$2.16 |
| Glue Catalog | First million objects | Free |
| **Total** | | **~$3.46/month** |

Production at 10K events/sec: Amazon MSF (~$300/mo) + MSK (~$200/mo) + larger S3.
