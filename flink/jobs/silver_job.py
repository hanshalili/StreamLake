"""
Silver Transform Job
====================
Reads raw events from the Bronze Iceberg table, validates and enriches them,
then writes to the Silver Iceberg table (stream_lake.silver.events).

Transformations applied:
- Parse event_time string → TIMESTAMP
- Cast quantity → INT, unit_price → DOUBLE
- Compute total_amount = quantity * unit_price
- Derive is_high_value flag (total_amount > 500)
- Add processing_time (PROCTIME)
- Filter rows where quantity <= 0 or unit_price <= 0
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
    t_env.execute_sql("CREATE DATABASE IF NOT EXISTS glue_catalog.silver")

    # --- Silver events sink table (no WATERMARK — sink tables don't support it) ---
    t_env.execute_sql(f"""
        CREATE TABLE IF NOT EXISTS glue_catalog.silver.events (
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
            processing_time  TIMESTAMP(3)
        ) PARTITIONED BY (days(event_time), event_type)
        WITH (
            'connector'                    = 'iceberg',
            'catalog-name'                 = 'glue_catalog',
            'catalog-database'             = 'silver',
            'catalog-table'                = 'events',
            'write.format.default'         = 'parquet',
            'write.target-file-size-bytes' = '134217728'
        )
    """)

    # --- Bronze source table for continuous streaming read ---
    # Reading directly from glue_catalog.bronze.events in the INSERT would be a
    # bounded snapshot read and the job would stop after processing existing data.
    # A TEMPORARY TABLE with 'streaming'='true' keeps the job running and picks
    # up new Iceberg snapshots as bronze_job commits them.
    t_env.execute_sql("""
        CREATE TEMPORARY TABLE bronze_source (
            event_id         STRING,
            event_type       STRING,
            event_time       STRING,
            order_id         STRING,
            customer_id      STRING,
            product_id       STRING,
            category         STRING,
            quantity         STRING,
            unit_price       STRING,
            payment_status   STRING,
            shipment_status  STRING,
            region           STRING,
            extra_fields     STRING,
            kafka_offset     BIGINT,
            kafka_partition  INT,
            kafka_topic      STRING,
            ingest_time      TIMESTAMP(3)
        ) WITH (
            'connector'          = 'iceberg',
            'catalog-name'       = 'glue_catalog',
            'catalog-database'   = 'bronze',
            'catalog-table'      = 'events',
            'streaming'          = 'true',
            'monitor-interval'   = '10s'
        )
    """)

    # --- Transform and insert ---
    statement_set = t_env.create_statement_set()
    statement_set.add_insert_sql("""
        INSERT INTO glue_catalog.silver.events
        SELECT
            event_id,
            event_type,
            TO_TIMESTAMP(REPLACE(event_time, 'Z', ''), 'yyyy-MM-dd''T''HH:mm:ss.SSSSSS')
                AS event_time,
            order_id,
            customer_id,
            product_id,
            category,
            CAST(quantity   AS INT)    AS quantity,
            CAST(unit_price AS DOUBLE) AS unit_price,
            payment_status,
            shipment_status,
            region,
            CAST(quantity AS DOUBLE) * CAST(unit_price AS DOUBLE)   AS total_amount,
            CASE
                WHEN CAST(quantity AS DOUBLE) * CAST(unit_price AS DOUBLE) > 500
                THEN TRUE
                ELSE FALSE
            END AS is_high_value,
            CURRENT_TIMESTAMP AS processing_time
        FROM bronze_source
        WHERE
            TRY_CAST(quantity   AS INT)    > 0
            AND TRY_CAST(unit_price AS DOUBLE) > 0
            AND event_time IS NOT NULL
            AND event_time <> ''
    """)

    statement_set.execute().get_job_client().get_job_execution_result().result()


if __name__ == "__main__":
    main()
