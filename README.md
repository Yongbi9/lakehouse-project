# Lakehouse Ingestion Project

This project demonstrates a **data lakehouse ingestion pipeline** using **Dagster**, **Apache Spark**, **Delta Lake**, and **MinIO (S3)**. The pipeline reads raw CSV data, cleans it, computes exposures, and writes the results to Delta tables organized in Bronze, Silver, and Gold layers.

---

## Table of Contents

- [Architecture](#architecture)
- [Prerequisites](#prerequisites)
- [Setup](#setup)
- [Configuration](#configuration)
- [Dagster Assets](#dagster-assets)
- [Delta Table Optimization](#delta-table-optimization)
- [Running the Pipeline](#running-the-pipeline)

---

## Architecture
- **Bronze**: Raw data ingestion (`market_data_raw`, `positions_raw`)  
- **Silver**: Cleaned data (`market_data_clean`, `positions_clean`)  
- **Gold**: Aggregated data (`daily_exposure`)  

---

## Prerequisites
- Download Java 11 and set JAVA_HOME
- Download, unzip hadoop-3.3.4 and set HAHOOP_HOME
    - If winutils.exe does not exist, download binaries from https://github.com/steveloughran/winutils/tree/master/hadoop-3.0.0/bin and replace the bin folder
- Download, unzip spark-3.5.0-bin-hadoop3 and Set SPARK_HOME
- Download Docker
---

## Setup

1. Clone the repository:
```bash
git clone https://github.com/Yongbi9/lakehouse-project.git
cd lakehouse_challenge
```

2. Create a virtual environment and install dependencies:
```bash
python -m venv venv_lakehouse
source venv_lakehouse/bin/activate
pip install -r requirements.txt
```

3. Add .env file at project root:
```bash
MINIO_ROOT_USER=change_root_user
MINIO_ROOT_PASSWORD=change_root_password
```

---

## Configuration
Configuration file config/local.yaml contains S3 info and paths to CSVs:

```yaml
s3:
  endpoint: "http://127.0.0.1:9000"
  access_key: "${MINIO_ROOT_USER}"
  secret_key: "${MINIO_ROOT_PASSWORD}"
  bucket: "lakehouse"

paths:
  market_data: "data/market_data.csv"
  positions: "data/positions.csv"
```

## Dagster Assets
### Bronze Layer
* market_data_raw – Reads raw market data CSV and writes to Bronze Delta table.
* positions_raw – Reads raw positions CSV and writes to Bronze Delta table

#### Partitioning choice:
* Market data: partitioned by date and asset_id to improve queries by date and asset.
* Positions: partitioned by date because asset-level cardinality is high; partitioning by asset_id would create too many small files.

### Silver Layer
* market_data_clean – Removes invalid or null prices and keeps the first source per (date, asset_id). Partitioned by date, ZORDER by asset_id
* positions_clean – Selects relevant columns and partitions by date, ZORDER by asset_id

#### Justification:
* Partitioning by date reduces the scan size for time-based queries
* ZORDER by asset_id improves join performance on (date, asset_id) without creating too many partitions

#### Gold Layer
* daily_exposure – Joins market_data_clean and positions_clean on (date, asset_id), computes exposure, and writes to Gold Delta layer partitioned by date and book, ZORDER by asset_id.

#### Justification:
* Partitioning by date + book allows efficient slicing by time and portfolio
* ZORDER by asset_id accelerates joins and filters on asset-level queries

## Delta Table Optimization
1. Partitioning: Reduces the amount of data scanned for queries filtered on partition columns.

2. Z-Ordering: Physically clusters data for faster queries on non-partition columns, e.g., asset_id in joins.

3. OPTIMIZE:
```python
spark.sql(f"""
    OPTIMIZE delta.`{s3_path}`
    ZORDER BY (asset_id)
""")

```

## Running the Pipeline

1. Start MinIO and project environment with Docker Compose:
```bash
docker-compose up -d
```

2. Start Dagster UI:
```bash
dagster dev
```