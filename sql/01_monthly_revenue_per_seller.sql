-- Monthly item revenue (excluding freight) per seller, with a running total.
-- Canceled and unavailable orders are excluded.
WITH monthly AS (
    SELECT
        f.seller_id,
        date_trunc('month', f.purchase_date) AS month,
        sum(f.price) AS revenue
    FROM fact_order_items f
    WHERE f.order_status NOT IN ('canceled', 'unavailable')
    GROUP BY ALL
)
SELECT
    seller_id,
    month,
    revenue,
    sum(revenue) OVER (PARTITION BY seller_id ORDER BY month) AS running_revenue,
    rank() OVER (PARTITION BY month ORDER BY revenue DESC) AS rank_in_month
FROM monthly
ORDER BY month, rank_in_month, seller_id;
