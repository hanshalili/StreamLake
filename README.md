# Stream Lake

**Real-time streaming lakehouse pipeline** — retail events flow from a Python producer through Apache Kafka, get processed by Apache Flink across three Medallion layers, and land as ACID-compliant Apache Iceberg tables on AWS S3, queryable with standard SQL via Amazon Athena.

![Python](https://img.shields.io/badge/Python-3.11-3776AB?style=flat-square&logo=python&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-3.6-231F20?style=flat-square&logo=apache-kafka&logoColor=white)
![Apache Flink](https://img.shields.io/badge/Apache%20Flink-1.18-E6526F?style=flat-square&logo=apache-flink&logoColor=white)
![Apache Iceberg](https://img.shields.io/badge/Apache%20Iceberg-1.5.2-00A8D6?style=flat-square)
![AWS](https://img.shields.io/badge/AWS-S3%20%7C%20Glue%20%7C%20Athena-FF9900?style=flat-square&logo=amazonaws&logoColor=white)
![Terraform](https://img.shields.io/badge/Terraform-1.7+-623CE4?style=flat-square&logo=terraform&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?style=flat-square&logo=docker&logoColor=white)
![License](https://img.shields.io/badge/License-MIT-22C55E?style=flat-square)

---

## Overview

Stream Lake ingests a continuous stream of retail commerce events — orders, payments, shipments, and returns — and processes them end-to-end through a modern streaming lakehouse:

```
Python Producer ──► Kafka ──────────────────► Flink ──────────────────► Iceberg on S3
~10 events/sec      retail.orders              bronze_job.py               bronze/events/
Pydantic v2         retail.payments            silver_job.py               silver/events/
4 event types       retail.shipments           gold_job.py                 gold/ (5 tables)
                    retail.returns
                                                                           ▼
                                                                    AWS Glue Catalog
                                                                           ▼
                                                                    Amazon Athena
```

Five analytics-ready Gold tables are updated every minute and queryable instantly from Athena — no infrastructure to manage at query time.

---

## What This Demonstrates

This project implements the full end-to-end streaming lakehouse pattern that is typically split across multiple systems in real-world deployments:

- **Exactly-once delivery** — Kafka `acks=all` → Flink `EXACTLY_ONCE` checkpoints → Iceberg 2-phase transactional commits
- **Event-time processing** — watermark-based TUMBLE window aggregations that handle late-arriving events correctly
- **Lakehouse table format** — Apache Iceberg with hidden partitioning, schema evolution, and time-travel queries
- **Medallion architecture** — Bronze (raw) → Silver (validated + enriched) → Gold (aggregated) separation
- **Infrastructure as code** — one `terraform apply` provisions all AWS resources reproducibly
- **One-command local dev** — `make up` spins the full stack via Docker Compose

---

## Architecture

```
┌────────────────────────── LOCAL  (Docker Compose) ──────────────────────────┐
│                                                                               │
│  Python Producer ──► Kafka 3.6 ──────────────────────► Apache Flink 1.18    │
│  (Pydantic v2)       retail.orders                      ┌─ bronze_job.py     │
│  ~10 events/sec      retail.payments                    │  Kafka → Bronze    │
│                      retail.shipments                   ├─ silver_job.py     │
│                      retail.returns                     │  Bronze → Silver   │
│                                                         └─ gold_job.py       │
│                                                            Silver → Gold     │
└─────────────────────────────────────────────────────────────┬───────────────┘
                                                              │  S3FileIO
┌─────────────────────────────── AWS ────────────────────────▼───────────────┐
│                                                                               │
│  Amazon S3  s3://bucket/warehouse/                                            │
│  ├── bronze/events/          raw strings, Kafka metadata, ingest_time        │
│  ├── silver/events/          typed fields, total_amount, is_high_value       │
│  └── gold/                                                                    │
│      ├── orders_per_minute/       order count + revenue per region           │
│      ├── revenue_by_region/       avg order value + transaction count        │
│      ├── failed_payment_metrics/  failure count + failure rate               │
│      ├── top_categories/          revenue + order count per category         │
│      └── revenue_per_minute/      overall revenue summary                   │
│                                                                               │
│  AWS Glue Data Catalog  ◄── Iceberg metastore (no crawlers required)        │
│  Amazon Athena          ◄── Engine v3, reads Iceberg metadata directly       │
│  Terraform              ──► S3, Glue, Athena, IAM (all reproducible)        │
└───────────────────────────────────────────────────────────────────────────────┘
```

---

## Tech Stack

| Layer | Technology | Version | Purpose |
|-------|-----------|---------|---------|
| Event Streaming | Apache Kafka | 3.6.0 | Durable message bus, 4 partitioned topics |
| Stream Processing | Apache Flink (PyFlink) | 1.18.1 | Stateful processing, windowed aggregations |
| Table Format | Apache Iceberg | 1.5.2 | ACID tables, hidden partitioning, time-travel |
| Object Storage | Amazon S3 | — | Parquet file storage via S3FileIO |
| Metastore | AWS Glue Data Catalog | — | Iceberg catalog, schema registry |
| SQL Analytics | Amazon Athena | Engine v3 | Serverless queries on Iceberg tables |
| Infrastructure | Terraform | 1.7+ | S3, Glue, Athena, IAM provisioning |
| Event Producer | Python + Pydantic v2 | 3.11 | Validated synthetic event generation |
| Local Dev | Docker Compose v2 | — | Kafka, Flink, Kafka UI — one command |

---

## Data Model

### Event Schema

All 4 event types share this base schema:

| Field | Type | Description |
|-------|------|-------------|
| `event_id` | UUID | Unique identifier — used as Kafka message key |
| `event_type` | string | `order` \| `payment` \| `shipment` \| `return` |
| `event_time` | ISO-8601 | Business timestamp used for event-time windowing |
| `order_id` | string | Associated order reference |
| `customer_id` | string | Customer identifier |
| `product_id` | string | Product identifier |
| `category` | string | Electronics, Clothing, Books, Home, Sports, Beauty |
| `quantity` | int | 1–10 |
| `unit_price` | float | USD, rounded to 2 decimal places |
| `payment_status` | string | pending, completed, failed, refunded |
| `shipment_status` | string | pending, processing, shipped, delivered, returned |
| `region` | string | US-East, US-West, EU-West, EU-Central, APAC, LATAM |

### Medallion Layers

```
Bronze                      Silver                       Gold
──────────────────────      ───────────────────────      ─────────────────────────
All fields as strings       Typed + enriched             1-min TUMBLE windows
Kafka metadata preserved    total_amount derived         5 tables every minute:
  offset, partition,        is_high_value flag             orders_per_minute
  topic, ingest_time        Filtered: qty>0, price>0       revenue_by_region
Partition: days(ingest_time) Partition: days(event_time)   failed_payment_metrics
                              + event_type                  top_categories
                                                            revenue_per_minute
                                                          Partition: days(window_start)
```

---

## Project Structure

```
stream-lake/
├── docker-compose.yml          # Full local stack: Kafka, Flink, Kafka UI
├── .env.example                # All required env vars with descriptions
├── Makefile                    # Developer commands — run `make help`
├── pyproject.toml              # pytest + ruff config
│
├── producer/                   # Python event generator (Dockerized)
│   ├── models.py               # Pydantic v2 schemas — 4 event types + validators
│   ├── generator.py            # Weighted random event generator
│   ├── kafka_producer.py       # Confluent Kafka producer with delivery callbacks
│   ├── config.py               # pydantic-settings — all config from env vars
│   ├── main.py                 # CLI entrypoint: --rate, --duration, --dry-run
│   └── Dockerfile              # Non-root appuser for security
│
├── flink/
│   └── jobs/
│       ├── bronze_job.py       # Kafka → Bronze Iceberg (watermarks, EXACTLY_ONCE)
│       ├── silver_job.py       # Bronze → Silver (streaming read, TRY_CAST, filter)
│       └── gold_job.py         # Silver → 5 Gold tables (TUMBLE windows, StatementSet)
│
├── kafka/
│   └── create_topics.sh        # Idempotent topic creation (--if-not-exists)
│
├── lakehouse/schemas/          # Reference DDL for Bronze, Silver, Gold tables
│
├── infra/                      # Terraform — all AWS infrastructure
│   ├── main.tf
│   └── modules/
│       ├── s3/                 # Bucket + lifecycle + encryption + versioning
│       ├── glue/               # Glue databases + least-privilege IAM roles
│       └── athena/             # Workgroup + named queries
│
├── analytics/
│   ├── bronze_queries.sql      # Raw layer exploration
│   ├── silver_queries.sql      # Data quality queries
│   └── gold_queries.sql        # 10 business analytics queries
│
└── tests/
    ├── test_models.py          # Pydantic validation — boundary values, invalid inputs
    ├── test_generator.py       # Weight distribution, batch generation
    ├── test_kafka_producer.py  # Topic routing, delivery callbacks (mocked Kafka)
    └── test_config.py          # Env var defaults and overrides
```

---

## Quickstart

### Prerequisites

| Tool | Version | Notes |
|------|---------|-------|
| Docker Desktop | 4.0+ | Allocate at least 6 GB RAM |
| Python | 3.11+ | For running tests locally |
| Terraform | 1.7+ | For AWS infrastructure |
| AWS CLI | 2.x | Configured with credentials |

### Part A — Local Stack (no AWS required)

**1. Clone and configure**

```bash
# Replace with your own fork URL after cloning
git clone https://github.com/your-username/stream-lake.git
cd stream-lake
cp .env.example .env
# Edit .env — AWS vars can be left as placeholders for local-only testing
```

**2. Start the stack**

```bash
make up
```

| Service | URL |
|---------|-----|
| Kafka UI | http://localhost:8080 |
| Flink Web UI | http://localhost:8081 |

**3. Create Kafka topics**

```bash
make topics
# Creates: retail.orders, retail.payments, retail.shipments, retail.returns
```

**4. Start the event producer**

```bash
make produce
# ~10 events/sec across all 4 topics — inspect live at http://localhost:8080
```

**5. Submit Flink jobs**

```bash
make submit-all
# Submits bronze_job → silver_job → gold_job
# Monitor running jobs at http://localhost:8081
```

Jobs run continuously. Bronze data appears within seconds. Gold aggregations flush after each 1-minute window closes.

---

### Part B — AWS Infrastructure + Athena

**Required credentials** — add these to your `.env` after completing the steps below:

| Variable | Where to get it | Example |
|----------|----------------|---------|
| `AWS_ACCESS_KEY_ID` | IAM → Security credentials | `AKIA...` |
| `AWS_SECRET_ACCESS_KEY` | IAM → Security credentials | `wJalr...` |
| `AWS_DEFAULT_REGION` | Your preferred region | `us-east-1` |
| `S3_BUCKET_NAME` | Output of `terraform apply` | `stream-lake-warehouse-abc123` |
| `GLUE_CATALOG_ID` | Your 12-digit AWS account ID | `123456789012` |

**6. Provision AWS infrastructure**

```bash
cp infra/terraform.tfvars.example infra/terraform.tfvars
# Edit terraform.tfvars — set your AWS account ID and bucket name prefix

make tf-init
make tf-apply
# Outputs: S3 bucket name, Glue database names, Athena workgroup ARN
# Copy S3_BUCKET_NAME and GLUE_CATALOG_ID into your .env, then restart: make reset
```

**7. Query with Athena**

Open the AWS Athena console → select the `stream-lake` workgroup → run:

```sql
SELECT
    region,
    ROUND(SUM(revenue), 2) AS total_revenue,
    SUM(transaction_count) AS transactions
FROM gold.revenue_by_region
WHERE window_start >= NOW() - INTERVAL '1' HOUR
GROUP BY region
ORDER BY total_revenue DESC;
```

See [`analytics/gold_queries.sql`](analytics/gold_queries.sql) for 10 production-ready queries.

---

## Flink Jobs

| Job | Source → Sink | Checkpoint |
|-----|--------------|------------|
| `bronze_job.py` | Kafka (4 topics) → `bronze.events` | 60s, EXACTLY_ONCE |
| `silver_job.py` | `bronze.events` → `silver.events` | 60s, EXACTLY_ONCE |
| `gold_job.py` | `silver.events` → 5 Gold tables | 60s, EXACTLY_ONCE |

All jobs use:
- `EXACTLY_ONCE` checkpointing at 60-second intervals
- 120-second checkpoint timeout, 30-second min pause between checkpoints
- Parallelism: 2

---

## Example Analytics Queries

**Payment failure rate by hour:**
```sql
SELECT
    HOUR(window_start)                  AS hour_of_day,
    ROUND(AVG(failure_rate) * 100, 2)   AS failure_rate_pct
FROM gold.failed_payment_metrics
WHERE DATE(window_start) = CURRENT_DATE
GROUP BY HOUR(window_start)
ORDER BY hour_of_day;
```

**Top product categories — last 24 hours:**
```sql
SELECT category, ROUND(SUM(revenue), 2) AS revenue, SUM(order_count) AS orders
FROM gold.top_categories
WHERE window_start >= NOW() - INTERVAL '24' HOUR
GROUP BY category
ORDER BY revenue DESC;
```

**Time travel — compare revenue before and after an incident:**
```sql
-- Current state
SELECT SUM(total_revenue) FROM gold.revenue_per_minute
WHERE window_start >= TIMESTAMP '2024-01-15 10:00:00';

-- State as of a prior snapshot
SELECT SUM(total_revenue) FROM gold.revenue_per_minute
FOR TIMESTAMP AS OF TIMESTAMP '2024-01-15 09:55:00'
WHERE window_start >= TIMESTAMP '2024-01-15 10:00:00';
```

---

## Make Commands

```
make help                Show all available commands

── Local Stack ──────────────────────────────────────────────
make up                  Start all Docker services (detached)
make down                Stop all services
make status              Show container status
make logs                Follow all service logs
make clean               Stop containers and remove volumes
make reset               Full reset: clean → restart → recreate topics

── Kafka ────────────────────────────────────────────────────
make topics              Create all 4 Kafka topics (idempotent)
make list-topics         List topics on the broker

── Producer ─────────────────────────────────────────────────
make produce             Run producer at 10 events/sec (Ctrl+C to stop)
make produce-dry-run     Print events to stdout without sending to Kafka

── Flink Jobs ───────────────────────────────────────────────
make submit-bronze       Submit bronze_job.py
make submit-silver       Submit silver_job.py
make submit-gold         Submit gold_job.py
make submit-all          Submit all three jobs in order
make flink-jobs          List running Flink jobs
make cancel-jobs         Cancel all running Flink jobs

── Web UIs ──────────────────────────────────────────────────
make flink-ui            Open Flink UI  (http://localhost:8081)
make kafka-ui            Open Kafka UI  (http://localhost:8080)

── Infrastructure ───────────────────────────────────────────
make tf-init             Initialize Terraform
make tf-plan             Preview infrastructure changes
make tf-apply            Apply AWS infrastructure
make tf-destroy          Destroy all AWS resources (5-second prompt)
make tf-output           Show Terraform outputs

── Testing & Quality ────────────────────────────────────────
make test                Run all unit tests
make test-coverage       Run tests with coverage report
make lint                Lint with ruff
make format              Format with ruff
make typecheck           Run mypy type checking
```

---

## Key Engineering Decisions

**Why Iceberg over Delta Lake or Hudi?**
Iceberg's hidden partitioning eliminates the class of partition-skew bugs common in Hive-style tables. AWS Glue is a first-class Iceberg catalog, and Athena Engine v3 reads Iceberg metadata directly — no crawlers, no manual partition registration, no `MSCK REPAIR TABLE`.

**Why a TEMPORARY TABLE for Bronze and Silver Iceberg reads?**
Flink's Iceberg connector treats a bare catalog table reference as a bounded snapshot read — the job processes existing data and exits. To read new Iceberg commits continuously, a `TEMPORARY TABLE` must be declared with `'streaming'='true'` and `'monitor-interval'`. For the Gold job, the TEMPORARY TABLE also carries the WATERMARK declaration required for event-time TUMBLE windows — Iceberg sink tables cannot hold a rowtime attribute.

**Why `event_id` as the Kafka message key?**
Routing by `event_id` ensures all events for the same entity land in the same partition, preserving relative ordering. It also enables idempotent deduplication in downstream consumers where needed.

**Why Bronze stores everything as strings?**
Bronze is an immutable archive of what Kafka received. If Silver's type-casting logic has a bug, you can replay the full history from Bronze without touching Kafka. This is the canonical raw-zone pattern — parse once, preserve always.

**Why exactly-once end-to-end?**
Kafka `acks=all` + Flink `EXACTLY_ONCE` checkpoints + Iceberg's 2-phase commit protocol give a transactional guarantee from producer to table. Without this, a Flink restart after a failure would either re-process events (duplicates in Gold) or skip them (gaps in metrics).

---

## Running Tests

```bash
make test
# With coverage:
make test-coverage
```

**Coverage:**
- `test_models.py` — Pydantic validation: all 4 event types, boundary values, invalid category/region/status inputs
- `test_generator.py` — weight distribution, batch generation, single event correctness
- `test_kafka_producer.py` — topic routing for all event types, delivery callbacks, error counting, config merging (mocked Kafka)
- `test_config.py` — env var defaults and overrides via `monkeypatch`

---

## License

MIT — see [LICENSE](LICENSE) for details.

---

## Resume Bullets

```
• Built Stream Lake: a real-time streaming lakehouse (Python → Kafka → PyFlink → Iceberg → Athena)
  with end-to-end exactly-once semantics and event-time TUMBLE window aggregations

• Implemented Medallion architecture (Bronze/Silver/Gold) using Apache Iceberg 1.5 on S3 with
  AWS Glue as the metastore, enabling time-travel queries and schema evolution without crawlers

• Diagnosed and resolved a PyFlink bounded-read bug: Iceberg catalog tables require a TEMPORARY
  TABLE with streaming=true for continuous reads; bare catalog references produce single-snapshot
  batch reads that silently exit — applied fix to both Silver and Gold jobs

• Provisioned reproducible AWS infrastructure (S3, Glue, Athena, IAM) with Terraform using
  modular design and least-privilege IAM roles; one terraform apply deploys the full stack

• Containerized the producer with a non-root Docker user, added idempotent Kafka topic creation,
  and configured ruff + pytest with 40+ unit tests covering models, generator, and producer
```
