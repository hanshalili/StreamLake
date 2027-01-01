-- The sales per minute add up to the orders in silver
WITH expected AS (
    SELECT
        date_trunc('minute', event_time) AS minute_start,
        region,
        category,
        COUNT(*) AS orders,
        SUM(quantity * unit_price) AS amount
    FROM silver.events
    WHERE event_type = 'order'
    GROUP BY ALL
    HAVING minute_start <= (SELECT MAX(minute_start) FROM gold.sales_per_minute)
)

(SELECT 'missing' AS problem, * FROM (FROM expected EXCEPT ALL FROM gold.sales_per_minute))
UNION ALL
(SELECT 'not expected' AS problem, * FROM (FROM gold.sales_per_minute EXCEPT ALL FROM expected));
