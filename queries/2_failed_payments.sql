-- Payments that failed, by method
SELECT
    payment_method,
    SUM(payments) AS payments,
    SUM(failed) AS failed,
    ROUND(100.0 * SUM(failed) / SUM(payments), 1) AS percent_failed
FROM gold.payments_per_minute
GROUP BY payment_method
ORDER BY percent_failed DESC;
