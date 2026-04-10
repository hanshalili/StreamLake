# Stream Lake — Architecture

## Overview

Stream Lake is a real-time streaming lakehouse that ingests retail commerce events
(orders, payments, shipments, returns), processes them in a bronze/silver/gold quality
pipeline via Apache Flink, stores them as Apache Iceberg tables on AWS S3, and exposes
them for analytics via Amazon Athena.

---

## Architecture Diagram

```
┌──────────────────────────────────────────────────────────────────────────┐
│                         LOCAL (Docker Compose)                           │
│                                                                          │
│  ┌──────────────────┐    ┌──────────────────────────────────────────┐   │
│  │  Python Producer  │    │             Apache Kafka 3.6              │   │
│  │                  │    │                                          │   │
│  │  OrderEvent      │───▶│  retail.orders    (3 partitions, 24h)   │   │
│  │  PaymentEvent    │    │  retail.payments  (3 partitions, 24h)   │   │
│  │  ShipmentEvent   │    │  retail.shipments (3 partitions, 24h)   │   │
│  │  ReturnEvent     │    │  retail.returns   (3 partitions, 24h)   │   │
│  │                  │    │                                          │   │
│  │  ~10 events/sec  │    └──────────────────┬───────────────────────┘   │
│  │  Pydantic v2     │                       │                           │
│  └──────────────────┘                       │                           │
│                                             ▼                           │
│                          ┌──────────────────────────────┐              │
│                          │      Apache Flink 1.18        │              │
│                          │                              │              │
│                          │  ┌──────────────────────┐   │              │
│                          │  │ Job 1: bronze_job.py  │   │              │
│                          │  │  KafkaSource (4 top.) │   │              │
│                          │  │  Watermark 10s OOO    │   │              │
│                          │  │  Checkpoint 60s EOSC  │   │              │
│                          │  └──────────┬───────────┘   │              │
│                          │             │                │              │
│                          │  ┌──────────▼───────────┐   │              │
│                          │  │ Job 2: silver_job.py  │   │              │
│                          │  │  Type casting         │   │              │
│                          │  │  total_amount derived │   │              │
│                          │  │  Malformed filtered   │   │              │
│                          │  └──────────┬───────────┘   │              │
│                          │             │                │              │
│                          │  ┌──────────▼───────────┐   │              │
│                          │  │  Job 3: gold_job.py   │   │              │
│                          │  │  TUMBLE(1 min) × 5    │   │              │
│                          │  │  metrics tables       │   │              │
│                          │  └──────────┬───────────┘   │              │
│                          └─────────────┼────────────────┘              │
└────────────────────────────────────────┼─────────────────────────────── ┘
                                         │ AWS S3FileIO
                                         │
┌────────────────────────────────────────┼─────────────────────────────── ┐
│                             AWS        │                                 │
│                                        ▼                                │
│  ┌─────────────────────────────────────────────────────────────────┐   │
│  │                         Amazon S3                               │   │
│  │  s3://stream-lake-{account}/warehouse/                          │   │
│  │  ├── bronze/events/          (raw strings, kafka metadata)      │   │
│  │  ├── silver/events/          (typed, validated, enriched)       │   │
│  │  └── gold/                                                      │   │
│  │      ├── orders_per_minute/                                     │   │
│  │      ├── revenue_by_region/                                     │   │
│  │      ├── failed_payment_metrics/                                │   │
│  │      ├── top_categories/                                        │   │
│  │      └── revenue_per_minute/                                    │   │
│  └──────────────────────────┬───────────────────────────────────── ┘   │
│                              │ Iceberg metadata                         │
│  ┌───────────────────────────▼──────────────────────────────────────┐  │
│  │               AWS Glue Data Catalog                              │  │
│  │  Database: stream_lake-dev                                       │  │
│  │  Tables: bronze_events, silver_events, gold_*  (7 total)         │  │
│  │  Crawlers: bronze (hourly), silver (hourly), gold (hourly+5min)  │  │
│  └──────────────────────────┬───────────────────────────────────── ─┘  │
│                              │                                          │
│  ┌───────────────────────────▼────────────────────────────────────────┐ │
│  │                       Amazon Athena                               │ │
│  │  Workgroup: stream-lake-dev                                       │ │
│  │  Results → s3://stream-lake-{account}/athena-results/             │ │
│  │  Named queries: 5 pre-built portfolio showcase queries            │ │
│  └────────────────────────────────────────────────────────────────── ┘ │
└──────────────────────────────────────────────────────────────────────── ┘
```

---

## Component Descriptions

### Python Producer (`producer/`)
Generates synthetic retail events at a configurable rate (default 10/sec).
Pydantic v2 enforces schema correctness before any event reaches Kafka.
Events are routed by type to separate Kafka topics for independent consumer scaling.

**Key design decisions:**
- Separate topics per event type allow Flink parallelism per topic
- Faker generates realistic but synthetic customer/product/order data
- `--dry-run` mode enables local testing without a running Kafka cluster

### Apache Kafka (`kafka/`)
Durable, ordered event log. Three partitions per topic allow Flink to read in
parallel (one subtask per partition). 24-hour retention keeps data available for
late-arriving Flink consumers after restarts.

**Topics:** `retail.orders`, `retail.payments`, `retail.shipments`, `retail.returns`

### Apache Flink 1.18 (`flink/jobs/`)

| Job | Source | Sink | Key Logic |
|-----|--------|------|-----------|
| `bronze_job.py` | Kafka (all 4 topics) | `bronze_events` Iceberg | Raw ingestion, BoundedOutOfOrderness(10s) watermarks, exactly-once checkpoints |
| `silver_job.py` | `bronze_events` Iceberg | `silver_events` Iceberg | Type casting, `total_amount = qty × price`, `is_high_value` flag, filter qty≤0 or price≤0 |
| `gold_job.py` | `silver_events` Iceberg | 5 Gold Iceberg tables | `TUMBLE(event_time, INTERVAL '1' MINUTE)` aggregations |

**Fault tolerance:** Exactly-once semantics, 60-second checkpoint interval, 120-second timeout.

### Apache Iceberg + AWS S3 (`lakehouse/schemas/`)
ACID-compliant table format on S3. Enables schema evolution, time-travel, and
partition pruning. The Glue catalog acts as the shared metastore between Flink
(writer) and Athena (reader).

### AWS Glue Data Catalog (`infra/modules/glue/`)
Managed metastore. Three crawlers (bronze, silver, gold) run hourly to refresh
table statistics so Athena query planning is accurate.

### Amazon Athena (`infra/modules/athena/`)
Serverless SQL. No cluster to manage. Queries all three lakehouse layers using
the Iceberg format via the Glue catalog. Named queries in the workgroup serve as
a built-in query library.

---

## Data Flow (End-to-End)

```
1. Producer generates OrderEvent → validates with Pydantic → publishes JSON to retail.orders

2. bronze_job reads retail.orders (+ 3 other topics) → stores raw JSON fields as strings
   → writes to bronze_events Iceberg table partitioned by ingest date

3. silver_job reads bronze_events → casts types, computes total_amount, filters bad rows
   → writes to silver_events Iceberg table partitioned by event_date + event_type

4. gold_job reads silver_events → groups into 1-minute tumbling windows
   → writes 5 aggregated metrics tables to gold/ prefix in S3

5. Glue Crawlers update table statistics hourly so Athena's query planner stays current

6. Analysts run SQL in Athena workgroup stream-lake-dev — sub-second results from gold layer
```

---

## Technology Choices

| Technology | Version | Rationale |
|------------|---------|-----------|
| Python | 3.11 | Pydantic v2 support, PyFlink compatibility |
| Apache Kafka (Confluent) | 3.6 | Industry-standard event streaming, Docker-friendly images |
| Apache Flink | 1.18 | Stable Iceberg connector, mature PyFlink Table API |
| Apache Iceberg | 1.5.2 | ACID lakehouse format with native Athena support |
| AWS Glue | — | Zero-ops managed metastore, seamless Flink + Athena integration |
| Amazon Athena | — | Serverless SQL, pay-per-query, no cluster provisioning |
| Terraform | 1.7+ | Reproducible, version-controlled AWS infrastructure |
| Docker Compose v2 | — | Single-command local dev environment |
