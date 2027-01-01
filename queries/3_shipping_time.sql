-- From order to shipment, by carrier
SELECT
    shipped.carrier,
    COUNT(*) AS shipments,
    ROUND(AVG(date_diff('second', ordered.event_time, shipped.event_time)), 1) AS average_seconds
FROM silver.events AS ordered
JOIN silver.events AS shipped ON shipped.order_id = ordered.order_id
WHERE ordered.event_type = 'order' AND shipped.event_type = 'shipment'
GROUP BY shipped.carrier
ORDER BY average_seconds;
