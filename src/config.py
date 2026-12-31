"""Load settings from config/settings.yaml."""
import logging
import os
from datetime import date
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]


def load_config(path=None):
    path = Path(path or os.environ.get("PIPELINE_CONFIG", ROOT / "config" / "settings.yaml"))
    cfg = yaml.safe_load(path.read_text())
    cfg["paths"] = {
        name: Path(value) if Path(value).is_absolute() else ROOT / value
        for name, value in cfg["paths"].items()
    }
    return cfg


def setup_logging(cfg):
    logging.basicConfig(
        level=cfg["logging"]["level"],
        format="%(asctime)s %(levelname)s %(name)s - %(message)s",
    )


def parse_day(day):
    """Validate a YYYY-MM-DD string (it ends up in folder names and SQL)."""
    return date.fromisoformat(str(day)).isoformat()


def partition(cfg, zone, day, table):
    """data/raw/dt=<day>/<table>  or  data/curated/<table>/dt=<day>."""
    if zone == "raw":
        return cfg["paths"]["raw"] / f"dt={day}" / f"{table}.parquet"
    return cfg["paths"]["curated"] / table / f"dt={day}"
