"""Daily Olist pipeline: ingest >> transform >> quality_checks >> load."""
import sys
from datetime import datetime, timedelta
from pathlib import Path

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))


# Imports live inside the functions so the scheduler can parse this file quickly.
def _ingest(day):
    from src.ingest import ingest
    ingest(day)


def _transform(day):
    from src.transform import transform
    transform(day)


def _quality_checks(day):
    from src.quality import run_checks
    run_checks(day)


def _load(day):
    from src.load import load
    load(day)


with DAG(
    dag_id="olist_pipeline",
    schedule="@daily",
    # The dataset is historical, so the schedule is bounded to its date range.
    start_date=datetime(2016, 9, 1),
    end_date=datetime(2018, 10, 31),
    catchup=False,
    max_active_runs=1,  # DuckDB allows one writer at a time
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
    tags=["olist"],
) as dag:
    ingest_task, transform_task, quality_task, load_task = [
        PythonOperator(task_id=task_id, python_callable=fn, op_kwargs={"day": "{{ ds }}"})
        for task_id, fn in [
            ("ingest", _ingest),
            ("transform", _transform),
            ("quality_checks", _quality_checks),
            ("load", _load),
        ]
    ]
    ingest_task >> transform_task >> quality_task >> load_task
