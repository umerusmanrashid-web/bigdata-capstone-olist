SELECT p.category,
       c.country,
       COUNT(DISTINCT o.order_id)                              AS orders,
       SUM(oi.quantity)                                        AS units_sold,
       SUM(oi.line_total)                                      AS revenue,
       SUM(oi.line_total - p.cost_price * oi.quantity)         AS gross_margin,
       ROUND(100 * SUM(oi.line_total - p.cost_price * oi.quantity)
                 / SUM(oi.line_total), 1)                      AS margin_pct
FROM orders o
JOIN order_items oi ON oi.order_id   = o.order_id
JOIN products    p  ON p.product_id  = oi.product_id
JOIN customers   c  ON c.customer_id = o.customer_id
GROUP BY p.category, c.country
ORDER BY revenue DESC
LIMIT 10;
