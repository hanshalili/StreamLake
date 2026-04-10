# Local Development Setup

## Prerequisites

| Tool | Minimum Version | Install |
|------|----------------|---------|
| Docker Desktop | 4.x | https://docker.com/desktop |
| Docker Compose | v2 | Included with Docker Desktop |
| Python | 3.11 | https://python.org |
| make | any | macOS: `xcode-select --install` |
| AWS CLI | 2.x | https://aws.amazon.com/cli/ |

---

## Step 1: Clone and Configure

```bash
git clone https://github.com/yourusername/stream-lake.git
cd stream-lake
cp .env.example .env
```

Edit `.env` with your AWS credentials:

```bash
AWS_ACCESS_KEY_ID=your_access_key
AWS_SECRET_ACCESS_KEY=your_secret_key
AWS_DEFAULT_REGION=us-east-1
S3_BUCKET_NAME=stream-lake-123456789012   # your 12-digit account ID
GLUE_CATALOG_ID=123456789012
```

> **AWS required for Flink jobs.** Flink writes directly to S3 and registers tables
> in Glue. For local Kafka + producer testing only, AWS credentials are not needed.

---

## Step 2: Start the Stack

```bash
make up
```

This starts (in order):
- **Zookeeper** — Kafka coordination (port 2181)
- **Kafka** — event broker (ports 9092 external, 29092 internal)
- **Kafka UI** — http://localhost:8080
- **Flink JobManager** — http://localhost:8081
- **Flink TaskManager** — 4 task slots
- **Producer** — starts generating events automatically

Wait ~30 seconds for services to become healthy:

```bash
make status
```

All containers should show `healthy` or `running`.

---

## Step 3: Create Kafka Topics

```bash
make topics
```

Verify topics exist:

```bash
make list-topics
```

Expected output:
```
retail.orders
retail.payments
retail.shipments
retail.returns
```

---

## Step 4: Verify Event Flow

Open **Kafka UI** at http://localhost:8080 → select cluster `stream-lake` → Topics.
You should see messages flowing into all 4 topics.

Alternatively, run the producer in dry-run mode to see event JSON:

```bash
make produce-dry-run
```

---

## Step 5: Submit Flink Jobs

Submit all three jobs in dependency order:

```bash
make submit-all
```

Or individually:

```bash
make submit-bronze    # Job 1: Kafka → Bronze Iceberg
make submit-silver    # Job 2: Bronze → Silver Iceberg
make submit-gold      # Job 3: Silver → 5 Gold Iceberg tables
```

Monitor jobs at **Flink UI** → http://localhost:8081.
All jobs should show status `RUNNING`.

---

## Step 6: Verify Data in S3

```bash
aws s3 ls s3://stream-lake-{your-account-id}/warehouse/bronze/events/ --recursive | head -20
```

You should see Parquet files being written within 1–2 minutes of the bronze job starting.

---

## Step 7: Query with Athena

1. Open AWS Athena console
2. Select workgroup: `stream-lake-dev`
3. Select database: `stream_lake-dev`
4. Run a test query:

```sql
SELECT event_type, COUNT(*) AS cnt
FROM bronze_events
GROUP BY event_type;
```

For richer analytics, use the pre-built queries in `analytics/gold_queries.sql`.

---

## Useful Commands

```bash
make logs             # Tail all service logs
make logs-producer    # Producer logs only
make logs-flink       # Flink JobManager + TaskManager logs
make flink-jobs       # List running Flink jobs
make kafka-ui         # Open Kafka UI in browser
make flink-ui         # Open Flink UI in browser
```

---

## Troubleshooting

**Kafka not ready / producer can't connect:**
```bash
docker compose exec kafka kafka-broker-api-versions --bootstrap-server localhost:29092
```

**Flink job fails immediately:**
```bash
make logs-flink
```
Most common cause: missing JARs. Rebuild the Flink image:
```bash
docker compose build flink-jobmanager flink-taskmanager
```

**No data appearing in S3:**
- Confirm AWS credentials in `.env` are valid
- Check Flink job is RUNNING (not FAILED) in the Flink UI
- Verify S3 bucket exists: `aws s3 ls s3://stream-lake-{account}/`

**Glue tables not visible in Athena:**
Run the Glue crawler manually:
```bash
aws glue start-crawler --name stream-lake-bronze-crawler-dev
```
Or verify the catalog:
```bash
python lakehouse/glue_catalog.py --action list-tables
```

---

## Stopping / Resetting

```bash
make down      # Stop containers, preserve volume data
make clean     # Stop containers + delete all volumes (full reset)
make reset     # Full reset then restart with fresh topics
```
