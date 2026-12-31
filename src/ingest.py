"""Raw zone: copy one day's rows from the source CSVs to Parquet, unchanged.

Every column is kept as text. Typing and cleaning happen in transform.py.
Geolocation is not ingested because no downstream table uses it.
"""
import logging
import shutil

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from src.config import load_config, parse_day

log = logging.getLogger(__name__)


def _read(cfg, name):
    path = cfg["paths"]["source"] / cfg["source_files"][name]
    return pd.read_csv(path, dtype=str, encoding="utf-8-sig")


def _write(df, path):
    # Sorted rows and an explicit schema make reruns produce identical files,
    # and keep all-empty columns as strings instead of an untyped null column.
    df = df.sort_values(list(df.columns), na_position="last")
    schema = pa.schema([(column, pa.string()) for column in df.columns])
    table = pa.Table.from_pandas(df, schema=schema, preserve_index=False)
    pq.write_table(table.replace_schema_metadata(None), path)


def ingest(day, cfg=None):
    """Write the rows for orders purchased on `day`. Overwrites that day's folder."""
    cfg = cfg or load_config()
    day = parse_day(day)

    orders = _read(cfg, "orders")
    orders = orders[orders["order_purchase_timestamp"].str[:10] == day]
    order_ids = orders["order_id"].dropna()

    items = _read(cfg, "order_items")
    items = items[items["order_id"].isin(order_ids)]

    tables = {"orders": orders, "order_items": items}
    for name, key, wanted in [
        ("payments", "order_id", order_ids),
        ("reviews", "order_id", order_ids),
        ("customers", "customer_id", orders["customer_id"]),
        ("products", "product_id", items["product_id"]),
        ("sellers", "seller_id", items["seller_id"]),
    ]:
        df = _read(cfg, name)
        tables[name] = df[df[key].isin(wanted.dropna())]

    translation = _read(cfg, "category_translation")
    tables["category_translation"] = translation[
        translation["product_category_name"].isin(tables["products"]["product_category_name"].dropna())
    ]

    final_dir = cfg["paths"]["raw"] / f"dt={day}"
    tmp_dir = final_dir.with_name(f".tmp-dt={day}")
    shutil.rmtree(tmp_dir, ignore_errors=True)
    tmp_dir.mkdir(parents=True)
    for name, df in tables.items():
        _write(df, tmp_dir / f"{name}.parquet")
    shutil.rmtree(final_dir, ignore_errors=True)
    tmp_dir.rename(final_dir)

    counts = {name: len(df) for name, df in tables.items()}
    log.info("ingest %s: %s", day, counts)
    return counts
