-- No PRIMARY KEY constraints: uniqueness is enforced by the quality gate and
-- by the delete-then-insert load.
CREATE TABLE IF NOT EXISTS dim_seller (
    seller_id VARCHAR, zip_prefix VARCHAR, city VARCHAR, state VARCHAR
);
CREATE TABLE IF NOT EXISTS dim_product (
    product_id VARCHAR, category VARCHAR,
    weight_g DOUBLE, length_cm DOUBLE, height_cm DOUBLE, width_cm DOUBLE
);
CREATE TABLE IF NOT EXISTS dim_date (
    date_key INTEGER, "date" DATE, "year" INTEGER, "quarter" INTEGER,
    "month" INTEGER, "day" INTEGER, day_name VARCHAR, is_weekend BOOLEAN
);
CREATE TABLE IF NOT EXISTS fact_order_items (
    order_id VARCHAR, order_item_id INTEGER, customer_id VARCHAR, customer_unique_id VARCHAR,
    product_id VARCHAR, seller_id VARCHAR, order_status VARCHAR,
    date_key INTEGER, purchase_date DATE, purchase_ts TIMESTAMP, delivered_ts TIMESTAMP,
    estimated_delivery_date DATE, is_late BOOLEAN,
    price DECIMAL(12,2), freight_value DECIMAL(12,2)
);
