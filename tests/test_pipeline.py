"""End to end: backfill, safe reruns, and the quality gate stopping a bad load."""
import duckdb
import pandas as pd
import pytest

from src.ingest import ingest
from src.quality import DataQualityError
from src.run import run_day
from tests.conftest import DAYS

TABLES = ["dim_seller", "dim_product", "dim_date", "fact_order_items"]


def counts(cfg):
    with duckdb.connect(str(cfg["paths"]["warehouse"])) as con:
        return {t: con.execute(f"SELECT count(*) FROM {t}").fetchone()[0] for t in TABLES}


def raw_bytes(cfg, day):
    folder = cfg["paths"]["raw"] / f"dt={day}"
    return {p.name: p.read_bytes() for p in sorted(folder.iterdir())}


def test_ingest_rerun_writes_identical_files(cfg):
    ingest(DAYS[0], cfg)
    first = raw_bytes(cfg, DAYS[0])
    ingest(DAYS[0], cfg)
    assert raw_bytes(cfg, DAYS[0]) == first


def test_backfill_then_rerun_keeps_counts(cfg, spark):
    for day in DAYS:
        run_day(day, cfg, spark)
    before = counts(cfg)
    assert before == {"dim_seller": 3, "dim_product": 3, "dim_date": 3, "fact_order_items": 18}
    run_day(DAYS[1], cfg, spark)
    assert counts(cfg) == before


def test_day_without_orders_is_a_no_op(cfg, spark):
    assert run_day("2017-01-01", cfg, spark) == 0


def test_bad_row_stops_the_load(cfg, spark):
    run_day(DAYS[0], cfg, spark)
    before = counts(cfg)

    path = cfg["paths"]["source"] / cfg["source_files"]["order_items"]
    items = pd.read_csv(path, dtype=str)
    bad = items.iloc[[0]].assign(order_item_id="99", price="-5.00")
    pd.concat([items, bad]).to_csv(path, index=False)

    with pytest.raises(DataQualityError, match="negative price"):
        run_day(DAYS[0], cfg, spark)
    assert counts(cfg) == before
