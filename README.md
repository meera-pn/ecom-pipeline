# Olist daily pipeline

A batch pipeline over the [Olist Brazilian E-Commerce dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce):
CSV -> raw Parquet -> PySpark star schema -> quality gate -> DuckDB, orchestrated by Airflow.

```
data/source/*.csv --ingest--> data/raw/dt=D/ --transform--> data/curated/<table>/dt=D/
                                              --quality_checks--> --load--> DuckDB
```

## Quick start
Requirements: Python 3.12, Java 17 or 21, Docker Desktop (for Airflow). On Windows use WSL2.

1. Clone the repo.
2. Download the dataset and unzip the nine CSVs into `data/source/`.
3. Run one day, then the queries:

```bash
./run.sh 2017-11-24
./run.sh report
```

Other commands: `./run.sh 2017-11-24 2017-11-26` (backfill), `./run.sh test`.

## Airflow
```bash
./run.sh airflow
```
The first build takes several minutes. Open http://localhost:8080 and sign in as `admin`.
The generated password is printed in the container log, or:

```bash
docker compose exec airflow cat /opt/airflow/simple_auth_manager_passwords.json.generated
```

Unpause `olist_pipeline`, then in a second terminal:

```bash
# one day
docker compose exec airflow airflow dags trigger olist_pipeline --logical-date 2017-11-27
# three-day backfill
docker compose exec airflow airflow backfill create --dag-id olist_pipeline \
    --from-date 2017-11-24 --to-date 2017-11-26
```
To rerun a day that already has a run, clear that run in the UI.
Stop with `docker compose down`. Don't run `./run.sh` while a DAG is loading: DuckDB allows one writer.

![Airflow graph](docs/airflow_graph.png)

## Data model
| Table | Grain |
|---|---|
| `fact_order_items` | one row per order item |
| `dim_seller` | one row per seller |
| `dim_product` | one row per product |
| `dim_date` | one row per purchase date |

## Design choices
* **Idempotent:** each step overwrites its date; the load deletes then inserts in one transaction.
* **Raw stays raw:** all columns are text; typing and cleaning happen in the transform.
* **Quality gate:** null order IDs, duplicate order-item keys, raw/curated row counts, missing or negative prices.
  A failure stops the run before the load (Airflow retries twice first).
* Geolocation is not ingested because nothing downstream uses it.
* Dimensions keep the latest loaded version of each row (no history).

## Settings
Paths, file names, Spark size and log level are in `config/settings.yaml`.
The Docker setup expects the data paths to stay under `data/`.

## Results
| Date | Orders | Fact Rows | Quality Checks |
|---|---|---|---|
| 2017-11-24 | 1,176 | 1,366 | passed |
| 2017-11-25 | 499 | 580 | passed |
| 2017-11-26 | 391 | 456 | passed |
| **Total** | **2,066** | **2,402** | |

A single day (2017-11-24) ran in about 12 s on a MacBook Air.


