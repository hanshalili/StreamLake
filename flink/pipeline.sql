-- One Flink job that reads the shop's messages from Kafka and keeps Iceberg tables in three layers:
--
--   bronze   every message exactly as it arrived
--   silver   the valid events, one typed column for each field
--   gold     sales and payments per minute
--
-- Every checkpoint saves how far Flink has read and then publishes the new rows. After a crash it
-- goes back to the last checkpoint, so that no message is lost and none is counted twice.

SET 'pipeline.name' = 'streamlake';
SET 'parallelism.default' = '2';
SET 'table.local-time-zone' = 'UTC';
SET 'execution.checkpointing.interval' = '20 s';
SET 'execution.checkpointing.dir' = 'file:///checkpoints';
SET 'execution.checkpointing.externalized-checkpoint-retention' = 'RETAIN_ON_CANCELLATION';


-- Kafka ------------------------------------------------------------------------------------------

CREATE TEMPORARY TABLE messages (
    payload STRING,
    kafka_partition INT METADATA FROM 'partition' VIRTUAL,
    kafka_offset BIGINT METADATA FROM 'offset' VIRTUAL,
    arrived_at TIMESTAMP(3) METADATA FROM 'timestamp' VIRTUAL,
    sent_at AS TO_TIMESTAMP(
        JSON_VALUE(payload, '$.event_time'), 'yyyy-MM-dd''T''HH:mm:ss.SSS''Z'''
    ),
    -- A message without a readable time still needs a place in the stream: when it arrived.
    event_time AS COALESCE(
        TO_TIMESTAMP(JSON_VALUE(payload, '$.event_time'), 'yyyy-MM-dd''T''HH:mm:ss.SSS''Z'''),
        arrived_at
    ),
    -- A minute is added up once events from 10 seconds after it have been seen.
    WATERMARK FOR event_time AS event_time - INTERVAL '10' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'events',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'streamlake',
    'scan.startup.mode' = 'earliest-offset',
    'scan.watermark.idle-timeout' = '30 s',
    'format' = 'raw'
);

CREATE TEMPORARY VIEW events AS
SELECT
    event_time,
    JSON_VALUE(payload, '$.event_id') AS event_id,
    JSON_VALUE(payload, '$.event_type') AS event_type,
    JSON_VALUE(payload, '$.order_id') AS order_id,
    JSON_VALUE(payload, '$.region') AS region,
    JSON_VALUE(payload, '$.category') AS category,
    TRY_CAST(JSON_VALUE(payload, '$.quantity') AS INT) AS quantity,
    TRY_CAST(JSON_VALUE(payload, '$.unit_price') AS DECIMAL(10, 2)) AS unit_price,
    TRY_CAST(JSON_VALUE(payload, '$.amount') AS DECIMAL(10, 2)) AS amount,
    JSON_VALUE(payload, '$.method') AS payment_method,
    JSON_VALUE(payload, '$.status') AS payment_status,
    JSON_VALUE(payload, '$.carrier') AS carrier,
    JSON_VALUE(payload, '$.reason') AS return_reason,
    kafka_partition,
    kafka_offset
FROM messages
WHERE JSON_VALUE(payload, '$.event_id') IS NOT NULL
    AND JSON_VALUE(payload, '$.event_type') IN ('order', 'payment', 'shipment', 'return')
    AND JSON_VALUE(payload, '$.order_id') IS NOT NULL
    AND sent_at IS NOT NULL;


-- Tables -----------------------------------------------------------------------------------------

CREATE DATABASE IF NOT EXISTS lake.bronze;
CREATE DATABASE IF NOT EXISTS lake.silver;
CREATE DATABASE IF NOT EXISTS lake.gold;

CREATE TABLE IF NOT EXISTS lake.bronze.messages (
    arrived_at TIMESTAMP(6),
    kafka_partition INT,
    kafka_offset BIGINT,
    payload STRING
);

CREATE TABLE IF NOT EXISTS lake.silver.events (
    event_time TIMESTAMP(6),
    event_id STRING,
    event_type STRING,
    order_id STRING,
    region STRING,
    category STRING,
    quantity INT,
    unit_price DECIMAL(10, 2),
    amount DECIMAL(10, 2),
    payment_method STRING,
    payment_status STRING,
    carrier STRING,
    return_reason STRING,
    kafka_partition INT,
    kafka_offset BIGINT
);

CREATE TABLE IF NOT EXISTS lake.gold.sales_per_minute (
    minute_start TIMESTAMP(6),
    region STRING,
    category STRING,
    orders BIGINT,
    amount DECIMAL(38, 2)
);

CREATE TABLE IF NOT EXISTS lake.gold.payments_per_minute (
    minute_start TIMESTAMP(6),
    payment_method STRING,
    payments BIGINT,
    failed BIGINT,
    collected DECIMAL(38, 2)
);


-- The job ----------------------------------------------------------------------------------------

EXECUTE STATEMENT SET
BEGIN

INSERT INTO lake.bronze.messages
SELECT arrived_at, kafka_partition, kafka_offset, payload
FROM messages;

INSERT INTO lake.silver.events
SELECT
    event_time, event_id, event_type, order_id, region, category, quantity, unit_price, amount,
    payment_method, payment_status, carrier, return_reason, kafka_partition, kafka_offset
FROM events;

INSERT INTO lake.gold.sales_per_minute
SELECT window_start, region, category, COUNT(*), SUM(quantity * unit_price)
FROM TUMBLE(TABLE events, DESCRIPTOR(event_time), INTERVAL '1' MINUTE)
WHERE event_type = 'order'
GROUP BY window_start, window_end, region, category;

INSERT INTO lake.gold.payments_per_minute
SELECT
    window_start,
    payment_method,
    COUNT(*),
    COUNT(*) FILTER (WHERE payment_status = 'failed'),
    SUM(amount) FILTER (WHERE payment_status = 'completed')
FROM TUMBLE(TABLE events, DESCRIPTOR(event_time), INTERVAL '1' MINUTE)
WHERE event_type = 'payment'
GROUP BY window_start, window_end, payment_method;

END;
