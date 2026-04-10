-- =============================================================================
-- Silver Layer: Validated and Enriched Events
-- All fields are properly typed. Derived fields added.
-- Filtered: quantity > 0 AND unit_price > 0.
-- Partitioned by event date and event type for efficient analytics.
-- =============================================================================

CREATE TABLE IF NOT EXISTS glue_catalog.`stream_lake-dev`.silver_events (
    -- Core event fields (typed)
    event_id          VARCHAR         NOT NULL,
    event_type        VARCHAR         NOT NULL,
    event_time        TIMESTAMP(6) WITH TIME ZONE,
    order_id          VARCHAR,
    customer_id       VARCHAR,
    product_id        VARCHAR,
    category          VARCHAR,
    quantity          INTEGER,
    unit_price        DOUBLE,
    payment_status    VARCHAR,
    shipment_status   VARCHAR,
    region            VARCHAR,

    -- Derived fields
    total_amount      DOUBLE,         -- quantity * unit_price
    is_high_value     BOOLEAN,        -- total_amount > 500

    -- System fields
    processing_time   TIMESTAMP(6) WITH TIME ZONE,
    source_topic      VARCHAR,
    source_partition  INTEGER,
    source_offset     BIGINT
)
PARTITIONED BY (day(event_time), event_type)
LOCATION 's3://stream-lake-ACCOUNT_ID/warehouse/silver/events/'
TBLPROPERTIES (
    'table_type'                    = 'ICEBERG',
    'format'                        = 'parquet',
    'write_compression'             = 'snappy',
    'optimize_rewrite_delete_file_threshold' = '10',
    'optimize_rewrite_data_file_threshold'   = '5'
);
