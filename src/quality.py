"""Quality gate. Each check raises DataQualityError on failure."""
import logging

import pandas as pd

from src.config import load_config, parse_day, partition

log = logging.getLogger(__name__)

KEY = ["order_id", "order_item_id"]


class DataQualityError(Exception):
    pass


def check_no_null_order_ids(df):
    bad = int(df["order_id"].isna().sum())
    if bad:
        raise DataQualityError(f"{bad} rows have a null order_id")


def check_unique_order_items(df):
    bad = int(df.duplicated(subset=KEY, keep=False).sum())
    if bad:
        raise DataQualityError(f"{bad} rows share a duplicate (order_id, order_item_id) key")


def check_row_counts(curated, raw_items):
    """The fact table must have one row per distinct raw order-item row."""
    expected = len(raw_items.drop_duplicates())
    if len(curated) != expected:
        raise DataQualityError(f"row count mismatch: raw={expected}, curated={len(curated)}")


def check_no_negative_prices(df):
    price = pd.to_numeric(df["price"])
    bad = int((price.isna() | (price < 0)).sum())
    if bad:
        raise DataQualityError(f"{bad} rows have a missing or negative price")


def run_checks(day, cfg=None):
    cfg = cfg or load_config()
    day = parse_day(day)
    fact = pd.read_parquet(partition(cfg, "curated", day, "fact_order_items"))
    raw_items = pd.read_parquet(partition(cfg, "raw", day, "order_items"))

    check_no_null_order_ids(fact)
    check_unique_order_items(fact)
    check_row_counts(fact, raw_items)
    check_no_negative_prices(fact)
    log.info("quality %s: all checks passed (%d rows)", day, len(fact))
    return len(fact)
