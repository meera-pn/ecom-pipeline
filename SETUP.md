# Setup (steps 1-3)

## Create the repo
Needs [Git](https://git-scm.com) and the [GitHub CLI](https://cli.github.com) (`gh auth login` once).

```bash
cd olist-pipeline
git init -b main
git add .
git commit -m "First commit: Olist pipeline"
gh repo create olist-pipeline --private --source=. --push
```

## Get the data
1. Make a free account at kaggle.com.
2. Download https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce
3. Unzip the nine CSVs into `data/source/`.

## Install tools
* Python 3.12
* Java 17 or 21 (PySpark will not start without it). Check with `java -version`.
* Docker Desktop
* Windows: run everything inside WSL2 (Ubuntu). Local PySpark on native Windows needs extra setup.

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements-dev.txt
python -c "import pyspark, duckdb"
```
