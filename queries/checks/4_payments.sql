-- The payments per minute add up to the payments in silver
WITH expected AS (
    SELECT
        date_trunc('minute', event_time) AS minute_start,
        payment_method,
        COUNT(*) AS payments,
        COUNT(*) FILTER (payment_status = 'failed') AS failed,
        SUM(amount) FILTER (payment_status = 'completed') AS collected
    FROM silver.events
    WHERE event_type = 'payment'
    GROUP BY ALL
    HAVING minute_start <= (SELECT MAX(minute_start) FROM gold.payments_per_minute)
)

(SELECT 'missing' AS problem, * FROM (FROM expected EXCEPT ALL FROM gold.payments_per_minute))
UNION ALL
(SELECT 'not expected' AS problem, * FROM (FROM gold.payments_per_minute EXCEPT ALL FROM expected));
