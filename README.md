# Iowa Wholesale Retailer Intelligence

[![Python syntax](https://github.com/Amartya1299/iowa-spirits-market-intelligence/actions/workflows/python-syntax.yml/badge.svg)](https://github.com/Amartya1299/iowa-spirits-market-intelligence/actions/workflows/python-syntax.yml)

An end-to-end PySpark and Power BI project that converts Iowa's public liquor
purchase records into reproducible wholesale market intelligence and
retailer-level segments. The pipeline is designed for Databricks Volumes or
conventional Spark/HDFS and keeps business claims separate from model
validation.

## Verified project results

The committed summary outputs cover **2023-01-02 through 2025-12-31**.

| Metric | Verified result |
|---|---:|
| Valid purchase records | 7,712,070 |
| Wholesale revenue | $1.319B |
| Bottles purchased | 93.19M |
| Stores represented in market reporting | 2,462 |
| Retailers eligible for segmentation | 2,447 |
| Selected clusters | 2 |
| Silhouette score | 0.4840 |

The 15-store difference is intentional: segmentation requires at least 12 valid
transactions per store, while market reporting retains every valid store.

### Retailer profiles

| Segment | Stores | Median revenue | Median transactions/month | Median categories | Median vendors |
|---|---:|---:|---:|---:|---:|
| High-value, diversified retailers | 1,090 | $508.7K | 119.6 | 42 | 49 |
| Core retailers | 1,357 | $97.0K | 34.4 | 28 | 23 |

The labels describe purchasing behavior in the wholesale data. They do not
claim to represent end consumers.

## Architecture

```mermaid
flowchart LR
    A[Raw Iowa purchase CSVs] --> B[PySpark validation and ETL]
    B --> C[Silver Parquet transactions]
    C --> D[Spark SQL market tables]
    C --> E[Store-level feature engineering]
    E --> F[K-Means candidates k=2..8]
    F --> G[Candidate stability comparison]
    G --> H[Selected retailer segments]
    D --> I[Power BI-ready CSV tables]
    H --> I
    I --> J[Four-page Power BI report]
```

## What the pipeline does

| Stage | Module | Output |
|---|---|---|
| Validate and clean | `src/etl.py` | Typed, deduplicated Parquet transactions |
| Analyze the market | `src/spark_sql_analytics.py` | Revenue, volume, trend, geography, category, vendor, and store tables |
| Engineer features | `src/build_store_features.py` | One analytical record per eligible retailer |
| Select cluster count | `src/select_k.py` | Metrics for candidates from k=2 through k=8 |
| Compare candidates | `src/compare_candidates.py` | Stability and separation evidence |
| Train final model | `src/train_segments.py` | Segment assignments and profiles |
| Validate outputs | `src/validate_pipeline.py` | Pipeline quality checks |

`run_all.py` executes these stages in dependency order.

## Repository structure

```text
.
|-- .github/workflows/python-syntax.yml
|-- dashboard/
|   `-- Iowa_Wholesale_Retailer_Intelligence.pbix
|-- docs/POWER_BI.md
|-- results/
|   |-- README.md
|   |-- market_summary.csv
|   |-- monthly_sales.csv
|   |-- segment_profiles.csv
|   |-- model_summary.json
|   `-- top_*.csv
|-- src/
|   |-- etl.py
|   |-- spark_sql_analytics.py
|   |-- build_store_features.py
|   |-- select_k.py
|   |-- compare_candidates.py
|   |-- train_segments.py
|   `-- validate_pipeline.py
|-- Run_Databricks.py
|-- run_all.py
`-- requirements.txt
```

Large raw files, generated Parquet data, and Spark checkpoints are
intentionally excluded from version control. Compact verified tables are
committed under `results/` so reviewers can inspect the evidence without
downloading the source dataset. The reviewed four-page Power BI workbook is
included under `dashboard/` because the portfolio artifact is small enough to
download directly.

## Run on Databricks

1. Import this repository as a Databricks Git folder.
2. Create a Unity Catalog Volume and upload the Iowa CSV files.
3. Open `Run_Databricks.py` as a notebook.
4. Set the `input_path` and `output_root` widgets to your Volume paths.
5. Select **Run all**.

The notebook reuses the active Databricks Spark session and calls the same
modules used by a conventional Spark deployment.

## Run with Spark or HDFS

Install the Python dependency and provide paths through environment variables:

```bash
python -m pip install -r requirements.txt
export IOWA_INPUT_PATH="hdfs:///data/iowa/*.csv"
export IOWA_OUTPUT_ROOT="hdfs:///projects/iowa/output"
spark-submit run_all.py
```

Optional controls are `IOWA_MIN_TRANSACTIONS` (default `12`), `IOWA_MIN_K`
(default `2`), and `IOWA_MAX_K` (default `8`).

## Modeling approach

Each eligible retailer is represented by seven standardized features:

- recency in days
- transaction frequency per active month
- total wholesale revenue
- average order value
- bottles purchased
- distinct categories purchased
- distinct vendors purchased

K-Means candidates from 2 through 8 clusters are evaluated with silhouette
score and within-cluster sum of squares. The selected candidate must also keep
its smallest cluster at or above 2% of eligible retailers, with a hard minimum
of 30 stores. A fixed random seed makes training reproducible.

## Power BI

The four-page report covers executive KPIs, market trends and geography,
category/vendor/store performance, and retailer segmentation. The report design
and metric mapping are documented in [`docs/POWER_BI.md`](docs/POWER_BI.md).

[Download the Power BI workbook](dashboard/Iowa_Wholesale_Retailer_Intelligence.pbix)
and open it with Power BI Desktop to explore the interactive report.

## Data source and interpretation

Source: [Iowa Liquor Sales, Iowa Data Portal](https://data.iowa.gov/Sales-Distribution/Iowa-Liquor-Sales/m3tr-qhgy)

This dataset records wholesale purchases by Iowa Class E liquor licensees. It
does not contain consumer identities, item-level retail purchases, margin, or
profit. Accordingly, this project describes retailer purchasing behavior and
wholesale revenue—not consumer personas or profitability.

## Author

**Amartya Mishra**

M.S. Computer Science, Purdue University Northwest

[LinkedIn](https://www.linkedin.com/in/amartya-mishra/) · [GitHub](https://github.com/Amartya1299)
