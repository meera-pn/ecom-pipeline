"""Load one day into DuckDB: delete that day's rows, then insert, in one transaction."""
import logging

import duckdb

from src.config import ROOT, load_config, parse_day, partition

log = logging.getLogger(__name__)

# Dimension rows are shared between days, so they are replaced by key.
DIMENSIONS = {"dim_seller": "seller_id", "dim_product": "product_id", "dim_date": "date_key"}


def load(day, cfg=None):
    cfg = cfg or load_config()
    day = parse_day(day)
    db_path = cfg["paths"]["warehouse"]
    db_path.parent.mkdir(parents=True, exist_ok=True)

    with duckdb.connect(str(db_path)) as con:
        con.execute((ROOT / "sql" / "schema.sql").read_text())
        con.execute("BEGIN")
        try:
            counts = {}
            for table in [*DIMENSIONS, "fact_order_items"]:
                files = str(partition(cfg, "curated", day, table) / "*.parquet")
                if table in DIMENSIONS:
                    key = DIMENSIONS[table]
                    con.execute(
                        f"DELETE FROM {table} WHERE {key} IN (SELECT {key} FROM read_parquet(?, hive_partitioning = false))",
                        [files],
                    )
                else:
                    con.execute(f"DELETE FROM {table} WHERE purchase_date = CAST(? AS DATE)", [day])
                con.execute(f"INSERT INTO {table} BY NAME SELECT * FROM read_parquet(?, hive_partitioning = false)", [files])
                counts[table] = con.execute("SELECT count(*) FROM read_parquet(?, hive_partitioning = false)", [files]).fetchone()[0]
            con.execute("COMMIT")
        except Exception:
            con.execute("ROLLBACK")
            raise

    log.info("load %s: %s", day, counts)
    return counts
