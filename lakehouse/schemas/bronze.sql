-- =============================================================================
-- Bronze Layer: Raw Iceberg Table
-- All fields stored as strings to preserve raw event fidelity.
-- Partitioned by ingestion date for efficient time-based queries.
-- Created via Flink Table API / Glue Catalog at runtime.
-- =============================================================================

CREATE TABLE IF NOT EXISTS glue_catalog.`stream_lake-dev`.bronze_events (
    -- Core event fields (all stored as raw strings)
    event_id          VARCHAR,
    event_type        VARCHAR,
    event_time        VARCHAR,
    order_id          VARCHAR,
    customer_id       VARCHAR,
    product_id        VARCHAR,
    category          VARCHAR,
    quantity          VARCHAR,
    unit_price        VARCHAR,
    payment_status    VARCHAR,
    shipment_status   VARCHAR,
    region            VARCHAR,

    -- Type-specific overflow fields stored as raw JSON
    extra_fields      VARCHAR,

    -- Kafka metadata
    kafka_offset      BIGINT,
    kafka_partition   INTEGER,
    kafka_topic       VARCHAR,

    -- System timestamp (when event was ingested by Flink)
    ingest_time       TIMESTAMP(6) WITH TIME ZONE
)
PARTITIONED BY (day(ingest_time))
LOCATION 's3://stream-lake-ACCOUNT_ID/warehouse/bronze/events/'
TBLPROPERTIES (
    'table_type'                    = 'ICEBERG',
    'format'                        = 'parquet',
    'write_compression'             = 'snappy',
    'optimize_rewrite_delete_file_threshold' = '10',
    'optimize_rewrite_data_file_threshold'   = '5'
);
