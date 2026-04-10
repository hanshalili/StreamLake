"""
Bronze Ingestion Job
====================
Reads raw events from all 4 Kafka topics and writes them to the Bronze
Iceberg table (stream_lake.bronze.events) in S3 via the Glue catalog.

Checkpoint: 60 seconds, EXACTLY_ONCE semantics.
Watermark strategy: BoundedOutOfOrderness(10 seconds).
"""
import os

from pyflink.common import WatermarkStrategy, Duration
from pyflink.datastream import StreamExecutionEnvironment, CheckpointingMode
from pyflink.table import StreamTableEnvironment, EnvironmentSettings


def main() -> None:
    s3_bucket = os.environ["S3_BUCKET_NAME"]
    aws_region = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")
    glue_catalog_id = os.environ.get("GLUE_CATALOG_ID", "")
    warehouse = f"s3://{s3_bucket}/warehouse"

    # --- Streaming execution environment ---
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
    t_env.execute_sql("CREATE DATABASE IF NOT EXISTS glue_catalog.bronze")

    # --- Bronze events table (sink — no WATERMARK on sink tables) ---
    t_env.execute_sql(f"""
        CREATE TABLE IF NOT EXISTS glue_catalog.bronze.events (
            event_id          STRING,
            event_type        STRING,
            event_time        STRING,
            order_id          STRING,
            customer_id       STRING,
            product_id        STRING,
            category          STRING,
            quantity          STRING,
            unit_price        STRING,
            payment_status    STRING,
            shipment_status   STRING,
            region            STRING,
            extra_fields      STRING,
            kafka_offset      BIGINT,
            kafka_partition   INT,
            kafka_topic       STRING,
            ingest_time       TIMESTAMP(3)
        ) PARTITIONED BY (days(ingest_time))
        WITH (
            'connector'                    = 'iceberg',
            'catalog-name'                 = 'glue_catalog',
            'catalog-database'             = 'bronze',
            'catalog-table'                = 'events',
            'write.format.default'         = 'parquet',
            'write.target-file-size-bytes' = '134217728',
            'write.upsert.enabled'         = 'false'
        )
    """)

    kafka_bootstrap = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
    topic_prefix = os.environ.get("KAFKA_TOPIC_PREFIX", "retail")
    topics = f"{topic_prefix}.orders;{topic_prefix}.payments;{topic_prefix}.shipments;{topic_prefix}.returns"

    # --- Kafka source table ---
    t_env.execute_sql(f"""
        CREATE TEMPORARY TABLE kafka_source (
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
            kafka_offset     BIGINT          METADATA FROM 'offset',
            kafka_partition  INT             METADATA FROM 'partition',
            kafka_topic      STRING          METADATA FROM 'topic',
            ingest_time      TIMESTAMP(3)    METADATA FROM 'timestamp',
            WATERMARK FOR ingest_time AS ingest_time - INTERVAL '10' SECOND
        ) WITH (
            'connector'                    = 'kafka',
            'topic'                        = '{topics}',
            'properties.bootstrap.servers' = '{kafka_bootstrap}',
            'properties.group.id'          = 'flink-bronze-consumer',
            'scan.startup.mode'            = 'earliest-offset',
            'format'                       = 'json',
            'json.ignore-parse-errors'     = 'true',
            'json.timestamp-format.standard' = 'ISO-8601'
        )
    """)

    # --- Ingest raw events into bronze ---
    statement_set = t_env.create_statement_set()
    statement_set.add_insert_sql("""
        INSERT INTO glue_catalog.bronze.events
        SELECT
            COALESCE(event_id,        'unknown'),
            COALESCE(event_type,      'unknown'),
            COALESCE(event_time,      ''),
            COALESCE(order_id,        ''),
            COALESCE(customer_id,     ''),
            COALESCE(product_id,      ''),
            COALESCE(category,        ''),
            COALESCE(quantity,        '0'),
            COALESCE(unit_price,      '0'),
            COALESCE(payment_status,  ''),
            COALESCE(shipment_status, ''),
            COALESCE(region,          ''),
            extra_fields,
            kafka_offset,
            kafka_partition,
            kafka_topic,
            ingest_time
        FROM kafka_source
    """)

    statement_set.execute().get_job_client().get_job_execution_result().result()


if __name__ == "__main__":
    main()
