-- Every message from Kafka is in bronze exactly once
-- Kafka numbers the messages of a partition without gaps, so a gap is a lost message.
SELECT
    kafka_partition,
    COUNT(*) AS messages,
    COUNT(DISTINCT kafka_offset) AS different_messages,
    MAX(kafka_offset) - MIN(kafka_offset) + 1 AS expected
FROM bronze.messages
GROUP BY kafka_partition
HAVING messages <> expected OR different_messages <> expected;
