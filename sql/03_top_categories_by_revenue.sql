-- Top 10 product categories by item revenue, with each one's share of the total.
WITH by_category AS (
    SELECT p.category, sum(f.price) AS revenue
    FROM fact_order_items f
    JOIN dim_product p USING (product_id)
    WHERE f.order_status NOT IN ('canceled', 'unavailable')
    GROUP BY p.category
),
ranked AS (
    SELECT
        category,
        revenue,
        row_number() OVER (ORDER BY revenue DESC, category) AS position,
        round(revenue / sum(revenue) OVER (), 4) AS revenue_share
    FROM by_category
)
SELECT position, category, revenue, revenue_share
FROM ranked
WHERE position <= 10
ORDER BY position;
