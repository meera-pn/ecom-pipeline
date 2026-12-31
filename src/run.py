"""Run the pipeline without Airflow.

    python -m src.run 2017-11-24
    python -m src.run 2017-11-24 2017-11-26    # backfill, inclusive
"""
import argparse
import logging
import time
from datetime import date, timedelta

from src.config import load_config, setup_logging
from src.ingest import ingest
from src.load import load
from src.quality import run_checks
from src.transform import get_spark, transform

log = logging.getLogger("pipeline")


def run_day(day, cfg, spark):
    ingest(day, cfg)
    transform(day, cfg, spark)
    run_checks(day, cfg)  # raises before load if the data is bad
    return load(day, cfg)["fact_order_items"]


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("start", type=date.fromisoformat)
    parser.add_argument("end", type=date.fromisoformat, nargs="?")
    args = parser.parse_args(argv)
    end = args.end or args.start
    if end < args.start:
        parser.error("end date is before start date")

    cfg = load_config()
    setup_logging(cfg)
    started = time.perf_counter()
    spark = get_spark(cfg)
    rows = 0
    try:
        day = args.start
        while day <= end:
            rows += run_day(day.isoformat(), cfg, spark)
            day += timedelta(days=1)
    finally:
        spark.stop()
    log.info("done: %d fact rows processed in %.1f s", rows, time.perf_counter() - started)


if __name__ == "__main__":
    main()
