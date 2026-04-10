-- =============================================================================
-- Gold Layer: Aggregated Metrics Tables
-- All tables use 1-minute tumbling windows on event_time.
-- Partitioned by window date.
-- =============================================================================

-- -----------------------------------------------------------------------------
-- Table 1: Orders Per Minute
-- Window-level order counts and revenue by region
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS glue_catalog.`stream_lake-dev`.gold_orders_per_minute (
    window_start    TIMESTAMP(6) WITH TIME ZONE    NOT NULL,
    window_end      TIMESTAMP(6) WITH TIME ZONE    NOT NULL,
    region          VARCHAR                         NOT NULL,
    order_count     BIGINT,
    total_revenue   DOUBLE
)
PARTITIONED BY (day(window_start))
LOCATION 's3://stream-lake-ACCOUNT_ID/warehouse/gold/orders_per_minute/'
TBLPROPERTIES (
    'table_type'        = 'ICEBERG',
    'format'            = 'parquet',
    'write_compression' = 'snappy'
);

-- -----------------------------------------------------------------------------
-- Table 2: Revenue by Region
-- Detailed revenue breakdown per region per window
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS glue_catalog.`stream_lake-dev`.gold_revenue_by_region (
    window_start       TIMESTAMP(6) WITH TIME ZONE    NOT NULL,
    window_end         TIMESTAMP(6) WITH TIME ZONE    NOT NULL,
    region             VARCHAR                         NOT NULL,
    revenue            DOUBLE,
    avg_order_value    DOUBLE,
    transaction_count  BIGINT
)
PARTITIONED BY (day(window_start))
LOCATION 's3://stream-lake-ACCOUNT_ID/warehouse/gold/revenue_by_region/'
TBLPROPERTIES (
    'table_type'        = 'ICEBERG',
    'format'            = 'parquet',
    'write_compression' = 'snappy'
);

-- -----------------------------------------------------------------------------
-- Table 3: Failed Payment Metrics
-- Payment failure rate per 1-minute window
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS glue_catalog.`stream_lake-dev`.gold_failed_payment_metrics (
    window_start    TIMESTAMP(6) WITH TIME ZONE    NOT NULL,
    window_end      TIMESTAMP(6) WITH TIME ZONE    NOT NULL,
    failed_count    BIGINT,
    total_count     BIGINT,
    failure_rate    DOUBLE    -- failed_count / total_count (0.0 - 1.0)
)
PARTITIONED BY (day(window_start))
LOCATION 's3://stream-lake-ACCOUNT_ID/warehouse/gold/failed_payment_metrics/'
TBLPROPERTIES (
    'table_type'        = 'ICEBERG',
    'format'            = 'parquet',
    'write_compression' = 'snappy'
);

-- -----------------------------------------------------------------------------
-- Table 4: Top Categories by Revenue
-- Revenue and order count per category per window
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS glue_catalog.`stream_lake-dev`.gold_top_categories (
    window_start    TIMESTAMP(6) WITH TIME ZONE    NOT NULL,
    window_end      TIMESTAMP(6) WITH TIME ZONE    NOT NULL,
    category        VARCHAR                         NOT NULL,
    revenue         DOUBLE,
    order_count     BIGINT
)
PARTITIONED BY (day(window_start))
LOCATION 's3://stream-lake-ACCOUNT_ID/warehouse/gold/top_categories/'
TBLPROPERTIES (
    'table_type'        = 'ICEBERG',
    'format'            = 'parquet',
    'write_compression' = 'snappy'
);

-- -----------------------------------------------------------------------------
-- Table 5: Revenue Per Minute
-- Global revenue aggregated across all regions per window
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS glue_catalog.`stream_lake-dev`.gold_revenue_per_minute (
    window_start       TIMESTAMP(6) WITH TIME ZONE    NOT NULL,
    window_end         TIMESTAMP(6) WITH TIME ZONE    NOT NULL,
    total_revenue      DOUBLE,
    order_count        BIGINT,
    avg_order_value    DOUBLE
)
PARTITIONED BY (day(window_start))
LOCATION 's3://stream-lake-ACCOUNT_ID/warehouse/gold/revenue_per_minute/'
TBLPROPERTIES (
    'table_type'        = 'ICEBERG',
    'format'            = 'parquet',
    'write_compression' = 'snappy'
);
