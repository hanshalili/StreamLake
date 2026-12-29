"""
Gold Aggregations Job
=====================
Reads validated events from the Silver Iceberg table and computes
five sets of 1-minute tumbling window aggregations written to Gold tables.

Gold tables produced:
1. orders_per_minute      - order count + revenue per region per minute
2. revenue_by_region      - detailed revenue metrics per region per minute
3. failed_payment_metrics - payment failure rate per minute
4. top_categories         - revenue and order count per category per minute
5. revenue_per_minute     - overall revenue summary per minute
"""
import os

from pyflink.datastream import StreamExecutionEnvironment, CheckpointingMode
from pyflink.table import StreamTableEnvironment, EnvironmentSettings


def main() -> None:
    s3_bucket = os.environ["S3_BUCKET_NAME"]
    aws_region = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")
    glue_catalog_id = os.environ.get("GLUE_CATALOG_ID", "")
    warehouse = f"s3://{s3_bucket}/warehouse"

    env = StreamExecutionEnvironment.get_execution_environment()
    env.enable_checkpointing(60_000)
    env.get_checkpoint_config().set_checkpointing_mode(CheckpointingMode.EXACTLY_ONCE)
    env.get_checkpoint_config().set_min_pause_between_checkpoints(30_000)
    env.get_checkpoint_config().set_checkpoint_timeout(120_000)
    env.set_parallelism(2)

    settings = EnvironmentSettings.new_instance().in_streaming_mode().build()
    t_env = StreamTableEnvironment.create(env, environment_settings=settings)

    # --- Register Glue catalog ---
    t_env.execute_sql(f"""
        CREATE CATALOG glue_catalog WITH (
            'type'            = 'iceberg',
            'catalog-impl'    = 'org.apache.iceberg.aws.glue.GlueCatalog',
            'warehouse'       = '{warehouse}',
            'io-impl'         = 'org.apache.iceberg.aws.s3.S3FileIO',
            'glue.region'     = '{aws_region}',
            'glue.account-id' = '{glue_catalog_id}'
        )
    """)
    t_env.execute_sql("CREATE DATABASE IF NOT EXISTS glue_catalog.gold")

    # ------------------------------------------------------------------ #
    # Gold sink tables
    # ------------------------------------------------------------------ #

    t_env.execute_sql(f"""
        CREATE TABLE IF NOT EXISTS glue_catalog.gold.orders_per_minute (
            window_start    TIMESTAMP(3),
            window_end      TIMESTAMP(3),
            region          STRING,
            order_count     BIGINT,
            total_revenue   DOUBLE
        ) PARTITIONED BY (days(window_start))
        WITH (
            'connector'          = 'iceberg',
            'catalog-name'       = 'glue_catalog',
            'catalog-database'   = 'gold',
            'catalog-table'      = 'orders_per_minute',
            'write.format.default' = 'parquet'
        )
    """)

    t_env.execute_sql(f"""
        CREATE TABLE IF NOT EXISTS glue_catalog.gold.revenue_by_region (
            window_start        TIMESTAMP(3),
            window_end          TIMESTAMP(3),
            region              STRING,
            revenue             DOUBLE,
            avg_order_value     DOUBLE,
            transaction_count   BIGINT
        ) PARTITIONED BY (days(window_start))
        WITH (
            'connector'          = 'iceberg',
            'catalog-name'       = 'glue_catalog',
            'catalog-database'   = 'gold',
            'catalog-table'      = 'revenue_by_region',
            'write.format.default' = 'parquet'
        )
    """)

    t_env.execute_sql(f"""
        CREATE TABLE IF NOT EXISTS glue_catalog.gold.failed_payment_metrics (
            window_start    TIMESTAMP(3),
            window_end      TIMESTAMP(3),
            failed_count    BIGINT,
            total_count     BIGINT,
            failure_rate    DOUBLE
        ) PARTITIONED BY (days(window_start))
        WITH (
            'connector'          = 'iceberg',
            'catalog-name'       = 'glue_catalog',
            'catalog-database'   = 'gold',
            'catalog-table'      = 'failed_payment_metrics',
            'write.format.default' = 'parquet'
        )
    """)

    t_env.execute_sql(f"""
        CREATE TABLE IF NOT EXISTS glue_catalog.gold.top_categories (
            window_start    TIMESTAMP(3),
            window_end      TIMESTAMP(3),
            category        STRING,
            revenue         DOUBLE,
            order_count     BIGINT
        ) PARTITIONED BY (days(window_start))
        WITH (
            'connector'          = 'iceberg',
            'catalog-name'       = 'glue_catalog',
            'catalog-database'   = 'gold',
            'catalog-table'      = 'top_categories',
            'write.format.default' = 'parquet'
        )
    """)

    t_env.execute_sql(f"""
        CREATE TABLE IF NOT EXISTS glue_catalog.gold.revenue_per_minute (
            window_start     TIMESTAMP(3),
            window_end       TIMESTAMP(3),
            total_revenue    DOUBLE,
            order_count      BIGINT,
            avg_order_value  DOUBLE
        ) PARTITIONED BY (days(window_start))
        WITH (
            'connector'          = 'iceberg',
            'catalog-name'       = 'glue_catalog',
            'catalog-database'   = 'gold',
            'catalog-table'      = 'revenue_per_minute',
            'write.format.default' = 'parquet'
        )
    """)

    # ------------------------------------------------------------------ #
    # Silver source table with watermark declaration
    # Iceberg sink tables do not carry a rowtime attribute; we must
    # declare a separate TEMPORARY TABLE with WATERMARK so that TUMBLE
    # event-time windows can advance and close.
    # ------------------------------------------------------------------ #
    t_env.execute_sql(f"""
        CREATE TEMPORARY TABLE silver_source (
            event_id         STRING,
            event_type       STRING,
            event_time       TIMESTAMP(3),
            order_id         STRING,
            customer_id      STRING,
            product_id       STRING,
            category         STRING,
            quantity         INT,
            unit_price       DOUBLE,
            payment_status   STRING,
            shipment_status  STRING,
            region           STRING,
            total_amount     DOUBLE,
            is_high_value    BOOLEAN,
            processing_time  TIMESTAMP(3),
            WATERMARK FOR event_time AS event_time - INTERVAL '10' SECOND
        ) WITH (
            'connector'          = 'iceberg',
            'catalog-name'       = 'glue_catalog',
            'catalog-database'   = 'silver',
            'catalog-table'      = 'events',
            'streaming'          = 'true',
            'monitor-interval'   = '10s'
        )
    """)

    # ------------------------------------------------------------------ #
    # Aggregation queries
    # Silver holds all four event types and each carries a total_amount, so
    # revenue and order counts use orders only, and failure rates payments only.
    # ------------------------------------------------------------------ #

    statement_set = t_env.create_statement_set()

    statement_set.add_insert_sql("""
        INSERT INTO glue_catalog.gold.orders_per_minute
        SELECT
            TUMBLE_START(event_time, INTERVAL '1' MINUTE) AS window_start,
            TUMBLE_END(event_time,   INTERVAL '1' MINUTE) AS window_end,
            region,
            COUNT(*)            AS order_count,
            SUM(total_amount)   AS total_revenue
        FROM silver_source
        WHERE event_type = 'order'
        GROUP BY
            TUMBLE(event_time, INTERVAL '1' MINUTE),
            region
    """)

    statement_set.add_insert_sql("""
        INSERT INTO glue_catalog.gold.revenue_by_region
        SELECT
            TUMBLE_START(event_time, INTERVAL '1' MINUTE) AS window_start,
            TUMBLE_END(event_time,   INTERVAL '1' MINUTE) AS window_end,
            region,
            SUM(total_amount)                              AS revenue,
            AVG(total_amount)                              AS avg_order_value,
            COUNT(*)                                       AS transaction_count
        FROM silver_source
        WHERE event_type = 'order'
        GROUP BY
            TUMBLE(event_time, INTERVAL '1' MINUTE),
            region
    """)

    statement_set.add_insert_sql("""
        INSERT INTO glue_catalog.gold.failed_payment_metrics
        SELECT
            TUMBLE_START(event_time, INTERVAL '1' MINUTE)   AS window_start,
            TUMBLE_END(event_time,   INTERVAL '1' MINUTE)   AS window_end,
            COUNT(CASE WHEN payment_status = 'failed' THEN 1 END) AS failed_count,
            COUNT(*)                                              AS total_count,
            CAST(
                COUNT(CASE WHEN payment_status = 'failed' THEN 1 END) AS DOUBLE
            ) / NULLIF(COUNT(*), 0)                              AS failure_rate
        FROM silver_source
        WHERE event_type = 'payment'
        GROUP BY
            TUMBLE(event_time, INTERVAL '1' MINUTE)
    """)

    statement_set.add_insert_sql("""
        INSERT INTO glue_catalog.gold.top_categories
        SELECT
            TUMBLE_START(event_time, INTERVAL '1' MINUTE) AS window_start,
            TUMBLE_END(event_time,   INTERVAL '1' MINUTE) AS window_end,
            category,
            SUM(total_amount)   AS revenue,
            COUNT(*)            AS order_count
        FROM silver_source
        WHERE event_type = 'order'
        GROUP BY
            TUMBLE(event_time, INTERVAL '1' MINUTE),
            category
    """)

    statement_set.add_insert_sql("""
        INSERT INTO glue_catalog.gold.revenue_per_minute
        SELECT
            TUMBLE_START(event_time, INTERVAL '1' MINUTE) AS window_start,
            TUMBLE_END(event_time,   INTERVAL '1' MINUTE) AS window_end,
            SUM(total_amount)   AS total_revenue,
            COUNT(*)            AS order_count,
            AVG(total_amount)   AS avg_order_value
        FROM silver_source
        WHERE event_type = 'order'
        GROUP BY
            TUMBLE(event_time, INTERVAL '1' MINUTE)
    """)

    statement_set.execute().get_job_client().get_job_execution_result().result()


if __name__ == "__main__":
    main()
