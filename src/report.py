"""Run every query in sql/ (except the schema) and print the first rows."""
import duckdb

from src.config import ROOT, load_config


def main():
    cfg = load_config()
    with duckdb.connect(str(cfg["paths"]["warehouse"]), read_only=True) as con:
        for path in sorted((ROOT / "sql").glob("[0-9]*.sql")):
            print(f"\n=== {path.stem} ===")
            con.sql(path.read_text()).show(max_rows=15)


if __name__ == "__main__":
    main()
