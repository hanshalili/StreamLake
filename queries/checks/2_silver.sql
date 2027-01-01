-- Every valid message is in silver exactly once, and nothing else is
WITH valid AS (
    SELECT DISTINCT kafka_partition, kafka_offset, payload ->> '$.event_id' AS event_id
    FROM bronze.messages
    WHERE json_valid(payload) AND payload ->> '$.event_time' IS NOT NULL
),

silver AS (
    SELECT kafka_partition, kafka_offset, event_id
    FROM silver.events
)

(SELECT 'missing' AS problem, * FROM (FROM valid EXCEPT ALL FROM silver))
UNION ALL
(SELECT 'not expected' AS problem, * FROM (FROM silver EXCEPT ALL FROM valid));
