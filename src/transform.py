"""Curated zone: build three dimensions and one fact table with PySpark.

Cleaning rules:
  * Text columns are trimmed; empty strings become null.
  * Dimensions are de-duplicated on their key.
  * Order items drop only exact duplicate rows. Two *different* rows with the
    same key are a data problem, so they are left for the quality gate.
  * Missing product category -> "unknown". Missing freight -> 0.
  * Missing or negative price is NOT fixed here; the quality gate rejects it.
"""
import logging
import os
import sys

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.config import load_config, parse_day, partition

log = logging.getLogger(__name__)

MONEY = "decimal(12,2)"


def get_spark(cfg):
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    return (
        SparkSession.builder.appName("olist-pipeline")
        .master(cfg["spark"]["master"])
        .config("spark.sql.shuffle.partitions", cfg["spark"]["shuffle_partitions"])
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


def clean_strings(df: DataFrame) -> DataFrame:
    columns = []
    for name, dtype in df.dtypes:
        if dtype == "string":
            value = F.trim(F.col(name))
            columns.append(F.when(value != "", value).alias(name))
        else:
            columns.append(F.col(name))
    return df.select(columns)


def build_dim_seller(sellers: DataFrame) -> DataFrame:
    return (
        clean_strings(sellers)
        .dropna(subset=["seller_id"])
        .dropDuplicates(["seller_id"])
        .select(
            "seller_id",
            F.col("seller_zip_code_prefix").alias("zip_prefix"),  # text keeps leading zeros
            F.lower("seller_city").alias("city"),
            F.upper("seller_state").alias("state"),
        )
    )


def build_dim_product(products: DataFrame, translation: DataFrame) -> DataFrame:
    translation = clean_strings(translation).dropDuplicates(["product_category_name"])
    return (
        clean_strings(products)
        .dropna(subset=["product_id"])
        .dropDuplicates(["product_id"])
        .join(translation, "product_category_name", "left")
        .select(
            "product_id",
            F.coalesce(
                "product_category_name_english", "product_category_name", F.lit("unknown")
            ).alias("category"),
            F.col("product_weight_g").cast("double").alias("weight_g"),
            F.col("product_length_cm").cast("double").alias("length_cm"),
            F.col("product_height_cm").cast("double").alias("height_cm"),
            F.col("product_width_cm").cast("double").alias("width_cm"),
        )
    )


def build_fact_order_items(orders: DataFrame, items: DataFrame, customers: DataFrame) -> DataFrame:
    """One row per order item. Orders without items do not appear."""
    orders = clean_strings(orders).dropna(subset=["order_id"]).dropDuplicates(["order_id"])
    customers = (
        clean_strings(customers)
        .dropDuplicates(["customer_id"])
        .select("customer_id", "customer_unique_id")
    )
    items = clean_strings(items).dropDuplicates()

    joined = items.join(orders, "order_id", "inner").join(customers, "customer_id", "left")
    purchase_ts = F.to_timestamp("order_purchase_timestamp")
    delivered_ts = F.to_timestamp("order_delivered_customer_date")
    estimated = F.to_date(F.to_timestamp("order_estimated_delivery_date"))

    return joined.select(
        "order_id",
        F.col("order_item_id").cast("int").alias("order_item_id"),
        "customer_id",
        "customer_unique_id",
        "product_id",
        "seller_id",
        "order_status",
        F.date_format(purchase_ts, "yyyyMMdd").cast("int").alias("date_key"),
        F.to_date(purchase_ts).alias("purchase_date"),
        purchase_ts.alias("purchase_ts"),
        delivered_ts.alias("delivered_ts"),
        estimated.alias("estimated_delivery_date"),
        # null = not delivered (or no estimate), so it is neither late nor on time
        (F.to_date(delivered_ts) > estimated).alias("is_late"),
        F.col("price").cast(MONEY).alias("price"),
        F.coalesce(F.col("freight_value").cast(MONEY), F.lit(0).cast(MONEY)).alias("freight_value"),
    )


def build_dim_date(fact: DataFrame) -> DataFrame:
    """One row per purchase date; fact.date_key joins to it."""
    d = F.col("purchase_date")
    return fact.select("date_key", "purchase_date").dropDuplicates().select(
        "date_key",
        d.alias("date"),
        F.year(d).alias("year"),
        F.quarter(d).alias("quarter"),
        F.month(d).alias("month"),
        F.dayofmonth(d).alias("day"),
        F.date_format(d, "EEEE").alias("day_name"),
        F.dayofweek(d).isin(1, 7).alias("is_weekend"),
    )


def transform(day, cfg=None, spark=None):
    cfg = cfg or load_config()
    day = parse_day(day)
    owns_spark = spark is None
    spark = spark or get_spark(cfg)
    try:
        def raw(table):
            return spark.read.parquet(str(partition(cfg, "raw", day, table)))

        fact = build_fact_order_items(raw("orders"), raw("order_items"), raw("customers"))
        outputs = {
            "dim_seller": build_dim_seller(raw("sellers")),
            "dim_product": build_dim_product(raw("products"), raw("category_translation")),
            "dim_date": build_dim_date(fact),
            "fact_order_items": fact,
        }
        counts = {}
        for name, df in outputs.items():
            path = str(partition(cfg, "curated", day, name))
            df.coalesce(1).write.mode("overwrite").parquet(path)
            counts[name] = spark.read.parquet(path).count()
        log.info("transform %s: %s", day, counts)
        return counts
    finally:
        if owns_spark:
            spark.stop()
