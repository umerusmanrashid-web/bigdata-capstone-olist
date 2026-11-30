WITH monthly AS (
    SELECT region,
           DATE_TRUNC('month', order_date)::date AS month,
           COUNT(*)                               AS orders,
           COUNT(DISTINCT order_date)             AS trading_days,
           SUM(total_amount)                      AS revenue
    FROM orders
    GROUP BY region, DATE_TRUNC('month', order_date)
)
SELECT region,
       month,
       orders,
       trading_days,
       revenue,
       ROUND(100.0 * (revenue - LAG(revenue) OVER w)
             / LAG(revenue) OVER w, 1)                         AS mom_revenue_change_pct,
       ROUND(revenue / trading_days, 0)                        AS revenue_per_trading_day,
       ROUND(AVG(revenue) OVER (w ROWS BETWEEN 2 PRECEDING AND CURRENT ROW), 0)
                                                               AS rolling_3m_avg_revenue
FROM monthly
WINDOW w AS (PARTITION BY region ORDER BY month)
ORDER BY region, month;
