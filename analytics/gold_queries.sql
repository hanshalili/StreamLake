-- =============================================================================
-- Gold Layer Analytics Queries
-- Pre-aggregated metrics — instant results for dashboards and reporting.
-- All queries target the 5 gold tables written by gold_job.py.
-- =============================================================================

-- Query 1: Revenue trend for the last 24 hours (minute-by-minute)
-- Use for: real-time revenue dashboard sparkline
SELECT
    window_start                             AS minute,
    ROUND(total_revenue, 2)                  AS revenue,
    order_count,
    ROUND(avg_order_value, 2)                AS avg_order_value
FROM gold_revenue_per_minute
WHERE window_start >= NOW() - INTERVAL '24' HOUR
ORDER BY window_start ASC;

-- Query 2: Top 5 regions by revenue today
-- Use for: regional performance leaderboard widget
SELECT
    region,
    ROUND(SUM(revenue), 2)                                              AS total_revenue,
    SUM(transaction_count)                                              AS transactions,
    ROUND(SUM(revenue) / NULLIF(SUM(transaction_count), 0), 2)         AS avg_order_value,
    RANK() OVER (ORDER BY SUM(revenue) DESC)                            AS revenue_rank
FROM gold_revenue_by_region
WHERE CAST(window_start AS DATE) = CURRENT_DATE
GROUP BY region
ORDER BY total_revenue DESC
LIMIT 5;

-- Query 3: Failed payment rate trend (last 6 hours, by minute)
-- Use for: payment health monitoring, alerting if rate > 10%
SELECT
    window_start                                                        AS period,
    failed_count,
    total_count,
    ROUND(failure_rate * 100, 2)                                        AS failure_rate_pct
FROM gold_failed_payment_metrics
WHERE window_start >= NOW() - INTERVAL '6' HOUR
ORDER BY period DESC;

-- Query 4: Top 10 product categories by revenue (rolling 7 days)
-- Use for: category merchandising and inventory decisions
SELECT
    category,
    ROUND(SUM(revenue), 2)                                              AS total_revenue,
    SUM(order_count)                                                    AS total_orders,
    ROUND(SUM(revenue) / NULLIF(SUM(order_count), 0), 2)               AS revenue_per_order,
    RANK() OVER (ORDER BY SUM(revenue) DESC)                            AS revenue_rank
FROM gold_top_categories
WHERE window_start >= NOW() - INTERVAL '7' DAY
GROUP BY category
ORDER BY total_revenue DESC
LIMIT 10;

-- Query 5: Hourly order volume heatmap (last 7 days)
-- Use for: traffic pattern analysis, capacity planning
SELECT
    DAY_OF_WEEK(window_start)                                           AS day_of_week,
    HOUR(window_start)                                                  AS hour_of_day,
    SUM(order_count)                                                    AS total_orders,
    ROUND(SUM(total_revenue), 2)                                        AS total_revenue,
    ROUND(AVG(total_revenue / NULLIF(order_count, 0)), 2)              AS avg_order_value
FROM gold_orders_per_minute
WHERE window_start >= NOW() - INTERVAL '7' DAY
GROUP BY DAY_OF_WEEK(window_start), HOUR(window_start)
ORDER BY day_of_week, hour_of_day;

-- Query 6: Revenue vs. returns ratio by category (last 30 days)
-- Use for: category profitability analysis and return policy review
WITH category_revenue AS (
    SELECT
        category,
        SUM(revenue)      AS revenue,
        SUM(order_count)  AS orders
    FROM gold_top_categories
    WHERE window_start >= NOW() - INTERVAL '30' DAY
    GROUP BY category
),
category_returns AS (
    SELECT
        category,
        COUNT(*)              AS return_count,
        SUM(total_amount)     AS return_value
    FROM silver_events
    WHERE
        event_type = 'return'
        AND event_time >= NOW() - INTERVAL '30' DAY
    GROUP BY category
)
SELECT
    r.category,
    ROUND(r.revenue, 2)                                                   AS gross_revenue,
    r.orders                                                              AS total_orders,
    COALESCE(ret.return_count, 0)                                         AS returns,
    ROUND(COALESCE(ret.return_value, 0), 2)                               AS return_value,
    ROUND(
        COALESCE(ret.return_value, 0) * 100.0 / NULLIF(r.revenue, 0), 2
    )                                                                     AS return_rate_pct
FROM category_revenue r
LEFT JOIN category_returns ret ON r.category = ret.category
ORDER BY gross_revenue DESC;

-- Query 7: Peak revenue minutes of all time (top 20)
-- Use for: identifying promotional spikes and event-driven surges
SELECT
    window_start                             AS window,
    ROUND(total_revenue, 2)                  AS revenue,
    order_count,
    ROUND(avg_order_value, 2)                AS avg_order_value,
    RANK() OVER (ORDER BY total_revenue DESC) AS revenue_rank
FROM gold_revenue_per_minute
ORDER BY total_revenue DESC
LIMIT 20;

-- Query 8: Regional performance vs. global average (today)
-- Use for: identifying over/underperforming regions
WITH global_avg AS (
    SELECT AVG(revenue) AS avg_revenue
    FROM gold_revenue_by_region
    WHERE CAST(window_start AS DATE) = CURRENT_DATE
),
regional_totals AS (
    SELECT
        region,
        SUM(revenue)            AS total_revenue,
        SUM(transaction_count)  AS total_transactions
    FROM gold_revenue_by_region
    WHERE CAST(window_start AS DATE) = CURRENT_DATE
    GROUP BY region
)
SELECT
    rt.region,
    ROUND(rt.total_revenue, 2)                                              AS total_revenue,
    rt.total_transactions,
    ROUND(ga.avg_revenue, 2)                                                AS global_avg_per_window,
    ROUND(
        (rt.total_revenue - ga.avg_revenue) * 100.0 / NULLIF(ga.avg_revenue, 0), 2
    )                                                                       AS pct_vs_avg
FROM regional_totals rt
CROSS JOIN global_avg ga
ORDER BY total_revenue DESC;

-- Query 9: Rolling 1-hour revenue (sliding window over minute data)
-- Use for: live dashboard KPI showing rolling revenue trend
SELECT
    window_start                                                          AS period_end,
    SUM(total_revenue) OVER (
        ORDER BY window_start
        ROWS BETWEEN 59 PRECEDING AND CURRENT ROW
    )                                                                     AS rolling_1h_revenue,
    SUM(order_count) OVER (
        ORDER BY window_start
        ROWS BETWEEN 59 PRECEDING AND CURRENT ROW
    )                                                                     AS rolling_1h_orders
FROM gold_revenue_per_minute
WHERE window_start >= NOW() - INTERVAL '2' HOUR
ORDER BY period_end DESC;

-- Query 10: Daily revenue summary with week-over-week comparison
-- Use for: executive reporting, business review meetings
WITH daily AS (
    SELECT
        CAST(window_start AS DATE)  AS event_date,
        SUM(total_revenue)          AS revenue,
        SUM(order_count)            AS orders
    FROM gold_revenue_per_minute
    WHERE window_start >= NOW() - INTERVAL '14' DAY
    GROUP BY CAST(window_start AS DATE)
)
SELECT
    d.event_date,
    ROUND(d.revenue, 2)                                                   AS revenue,
    d.orders,
    ROUND(d.revenue / NULLIF(d.orders, 0), 2)                            AS avg_order_value,
    ROUND(
        (d.revenue - LAG(d.revenue, 7) OVER (ORDER BY d.event_date)) * 100.0
        / NULLIF(LAG(d.revenue, 7) OVER (ORDER BY d.event_date), 0),
        2
    )                                                                     AS wow_revenue_change_pct
FROM daily d
ORDER BY event_date DESC;
