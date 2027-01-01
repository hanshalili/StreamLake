-- Messages that were left out of silver, by reason
SELECT
    CASE WHEN payload LIKE '%}' THEN 'has no time' ELSE 'is cut off' END AS reason,
    COUNT(*) AS messages,
    MAX(arrived_at) AS newest
FROM bronze.messages AS message
WHERE NOT EXISTS (
    SELECT 1
    FROM silver.events AS event
    WHERE event.kafka_partition = message.kafka_partition
        AND event.kafka_offset = message.kafka_offset
)
GROUP BY 1
ORDER BY messages DESC;
