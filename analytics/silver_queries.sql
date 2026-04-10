-- =============================================================================
-- Silver Layer Analytics Queries
-- Validated, typed, enriched events. Use for clean analytics and QA.
-- =============================================================================

-- Query 1: High-value orders in the last hour
-- Use for: real-time premium transaction monitoring (total_amount > $500)
SELECT
    event_id,
    order_id,
    customer_id,
    product_id,
    category,
    quantity,
    unit_price,
    total_amount,
    payment_status,
    region,
    event_time
FROM silver_events
WHERE
    is_high_value = TRUE
    AND event_type = 'order'
    AND event_time >= NOW() - INTERVAL '1' HOUR
ORDER BY total_amount DESC
LIMIT 50;

-- Query 2: Payment status distribution (last 24h)
-- Use for: payment health baseline and anomaly detection
SELECT
    payment_status,
    COUNT(*)                                                  AS event_count,
    ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 2)       AS pct_of_total,
    ROUND(SUM(total_amount), 2)                               AS total_revenue
FROM silver_events
WHERE event_time >= NOW() - INTERVAL '24' HOUR
GROUP BY payment_status
ORDER BY event_count DESC;

-- Query 3: Average order value by category and region (last 24h)
-- Use for: category-regional pricing analysis and segmentation
SELECT
    category,
    region,
    COUNT(*)                       AS order_count,
    ROUND(AVG(total_amount), 2)    AS avg_order_value,
    ROUND(MIN(total_amount), 2)    AS min_order_value,
    ROUND(MAX(total_amount), 2)    AS max_order_value,
    ROUND(SUM(total_amount), 2)    AS total_revenue
FROM silver_events
WHERE
    event_type = 'order'
    AND event_time >= NOW() - INTERVAL '24' HOUR
GROUP BY category, region
ORDER BY total_revenue DESC;

-- Query 4: Return analysis by category (last 7 days)
-- Use for: identifying return patterns and refund exposure
SELECT
    category,
    COUNT(*)                       AS return_count,
    ROUND(SUM(total_amount), 2)    AS gross_return_value,
    ROUND(AVG(total_amount), 2)    AS avg_return_value
FROM silver_events
WHERE
    event_type = 'return'
    AND event_time >= NOW() - INTERVAL '7' DAY
GROUP BY category
ORDER BY gross_return_value DESC;

-- Query 5: Multi-event customers (repeat buyers, last 30 days)
-- Use for: customer segmentation and retention analysis
SELECT
    customer_id,
    COUNT(*)                                                        AS total_events,
    COUNT(CASE WHEN event_type = 'order'   THEN 1 END)             AS orders,
    COUNT(CASE WHEN event_type = 'return'  THEN 1 END)             AS returns,
    ROUND(SUM(total_amount), 2)                                     AS lifetime_value,
    MIN(event_time)                                                 AS first_seen,
    MAX(event_time)                                                 AS last_seen
FROM silver_events
WHERE event_time >= NOW() - INTERVAL '30' DAY
GROUP BY customer_id
HAVING COUNT(CASE WHEN event_type = 'order' THEN 1 END) > 1
ORDER BY lifetime_value DESC
LIMIT 100;
