-- =============================================================================
-- Bronze Layer Analytics Queries
-- Raw event exploration. Run in Athena workgroup: stream-lake-dev
-- =============================================================================

-- Query 1: Recent raw events (latest 100 ingested)
-- Use for: debugging ingestion, verifying producer output
SELECT
    event_id,
    event_type,
    event_time,
    order_id,
    customer_id,
    category,
    quantity,
    unit_price,
    payment_status,
    region,
    kafka_topic,
    kafka_partition,
    kafka_offset,
    ingest_time
FROM bronze_events
ORDER BY ingest_time DESC
LIMIT 100;

-- Query 2: Event volume by type and hour (last 24h)
-- Use for: understanding event distribution and producer throughput
SELECT
    DATE_TRUNC('hour', ingest_time)        AS hour,
    event_type,
    COUNT(*)                               AS event_count,
    COUNT(DISTINCT order_id)               AS unique_orders,
    COUNT(DISTINCT customer_id)            AS unique_customers
FROM bronze_events
WHERE ingest_time >= NOW() - INTERVAL '24' HOUR
GROUP BY
    DATE_TRUNC('hour', ingest_time),
    event_type
ORDER BY hour DESC, event_type;

-- Query 3: Kafka topic ingestion balance (last hour)
-- Use for: monitoring partition balance and consumer lag
SELECT
    kafka_topic,
    kafka_partition,
    COUNT(*)                                          AS messages_ingested,
    MIN(kafka_offset)                                 AS min_offset,
    MAX(kafka_offset)                                 AS max_offset,
    MAX(kafka_offset) - MIN(kafka_offset) + 1         AS offset_range
FROM bronze_events
WHERE ingest_time >= NOW() - INTERVAL '1' HOUR
GROUP BY kafka_topic, kafka_partition
ORDER BY kafka_topic, kafka_partition;

-- Query 4: Identify potentially malformed events at raw layer
-- Use for: data quality monitoring, upstream producer debugging
SELECT
    event_id,
    event_type,
    ingest_time,
    CASE
        WHEN event_id IS NULL OR event_id = ''       THEN 'missing event_id'
        WHEN order_id IS NULL OR order_id = ''       THEN 'missing order_id'
        WHEN TRY_CAST(quantity AS INTEGER) IS NULL   THEN 'non-numeric quantity'
        WHEN TRY_CAST(quantity AS INTEGER) <= 0      THEN 'invalid quantity'
        WHEN TRY_CAST(unit_price AS DOUBLE) IS NULL  THEN 'non-numeric unit_price'
        WHEN TRY_CAST(unit_price AS DOUBLE) <= 0     THEN 'invalid unit_price'
        WHEN region IS NULL OR region = ''           THEN 'missing region'
        ELSE 'unknown issue'
    END AS issue
FROM bronze_events
WHERE
    event_id IS NULL OR event_id = ''
    OR order_id IS NULL OR order_id = ''
    OR TRY_CAST(quantity AS INTEGER) IS NULL
    OR TRY_CAST(quantity AS INTEGER) <= 0
    OR TRY_CAST(unit_price AS DOUBLE) IS NULL
    OR TRY_CAST(unit_price AS DOUBLE) <= 0
ORDER BY ingest_time DESC
LIMIT 50;

-- Query 5: Regional event distribution in raw data (last hour)
-- Use for: verifying synthetic data covers all configured regions
SELECT
    region,
    event_type,
    COUNT(*)                                                       AS events,
    ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 2)            AS pct_of_total
FROM bronze_events
WHERE ingest_time >= NOW() - INTERVAL '1' HOUR
GROUP BY region, event_type
ORDER BY region, event_type;
