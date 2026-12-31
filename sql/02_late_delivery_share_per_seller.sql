-- Share of each seller's delivered orders that arrived after the estimated date.
-- One row per (seller, order) first, so multi-item orders count once.
WITH seller_orders AS (
    SELECT DISTINCT seller_id, order_id, is_late
    FROM fact_order_items
    WHERE is_late IS NOT NULL
)
SELECT
    seller_id,
    count(*) AS delivered_orders,
    count(*) FILTER (WHERE is_late) AS late_orders,
    round(avg(is_late::INTEGER), 4) AS late_share
FROM seller_orders
GROUP BY seller_id
-- With a few days loaded most sellers have very few orders; raise this once
-- you have loaded more history.
HAVING count(*) >= 1
ORDER BY late_share DESC, delivered_orders DESC, seller_id;
