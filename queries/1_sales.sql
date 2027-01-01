-- Sales by region
SELECT
    region,
    SUM(orders) AS orders,
    SUM(amount) AS sales,
    ROUND(SUM(amount) / SUM(orders), 2) AS average_order
FROM gold.sales_per_minute
GROUP BY region
ORDER BY sales DESC;
