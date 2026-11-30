WITH account_orders AS (
    SELECT o.customer_id,
           o.order_id,
           o.order_date,
           o.total_amount,
           RANK() OVER (PARTITION BY o.customer_id ORDER BY o.total_amount DESC) AS value_rank,
           LAG(o.order_date) OVER (PARTITION BY o.customer_id
                                   ORDER BY o.order_date, o.order_id)            AS prev_order_date,
           SUM(o.total_amount) OVER (PARTITION BY o.customer_id
                                     ORDER BY o.order_date, o.order_id)          AS running_total
    FROM orders o
    WHERE o.customer_id IN (258, 678, 948)
)
SELECT customer_id, order_id, order_date, total_amount, value_rank,
       order_date - prev_order_date AS days_since_prev_order,
       running_total
FROM account_orders
ORDER BY customer_id, order_date, order_id;
