WITH customer_value AS (
    SELECT o.customer_id,
           COUNT(*)            AS order_count,
           SUM(o.total_amount) AS lifetime_value
    FROM orders o
    GROUP BY o.customer_id
)
SELECT c.customer_segment,
       COUNT(*)                                   AS customers,
       ROUND(AVG(cv.lifetime_value), 2)           AS avg_lifetime_value,
       ROUND(AVG(cv.lifetime_value / cv.order_count), 2) AS avg_order_value,
       ROUND(100.0 * SUM(cv.lifetime_value)
             / (SELECT SUM(total_amount) FROM orders), 1) AS revenue_share_pct,
       ROUND(100.0 * COUNT(*) FILTER (
             WHERE cv.lifetime_value > (SELECT AVG(lifetime_value) FROM customer_value))
             / COUNT(*), 1)                       AS pct_above_avg_ltv
FROM customer_value cv
JOIN customers c ON c.customer_id = cv.customer_id
GROUP BY c.customer_segment
ORDER BY avg_lifetime_value DESC;
