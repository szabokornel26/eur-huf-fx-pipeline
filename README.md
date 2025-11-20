EUR/HUF FX Data Pipeline (Airflow + PySpark + Docker + PostgreSQL)
This project is a fully containerized data engineering pipeline built with
Docker, Apache Airflow, PySpark, and PostgreSQL.
The pipeline fetches the daily EUR → HUF exchange rate from a public API,
stores the raw response as JSON, processes it using PySpark (including calculated
features such as daily changes and rolling averages), and loads the results into a
PostgreSQL database as a clean time-series dataset.
This repository demonstrates a realistic, production-style ETL/ELT workflow
in a minimal, reproducible local environment.
🔧 Tech Stack
Docker & Docker Compose
Apache Airflow (Orchestration)
PySpark (Transformations)
PostgreSQL (Data storage)
Python 3.12
Public FX API (Frankfurter API)
📁 Project Structure
airflow_project/
│
├── dags/                   # Airflow DAGs
│   └── eur_huf_fx_pipeline.py
│
├── spark_jobs/             # PySpark transformation scripts
│   └── process_eur_huf.py
│
├── data/                   # Local data folder (ignored in Git)
│   ├── raw/                # Raw API JSON snapshots
│   └── processed/          # (optional)
│
├── sql/                    # SQL schemas / setup files
│
├── docker-compose.yaml     # Entire local environment definition
├── .gitignore              # Ignore volumes, logs, secrets
└── README.md               # ← YOU ARE HERE
🚀 How the Pipeline Works
1️⃣ Fetch Task (Airflow → PythonOperator)
Calls the public Frankfurter API
Extracts:
date
EUR/HUF exchange rate
Saves raw response as JSON into data/raw/ (e.g. eur_huf_2025-11-20.json)
2️⃣ Process Task (Airflow → BashOperator → PySpark)
Reads all raw JSON files:
spark.read.json(f"{RAW_DIR}/*.json")
Derives additional features:
daily absolute change
daily percentage change
7-day rolling average
7-day rolling volatility
direction flag: "up" | "down" | "flat"
Produces a clean, analytics-ready table.
3️⃣ Load Phase (PySpark → Pandas → PostgreSQL)
The entire dataset is refreshed on each run (if_exists="replace"),
ensuring a fully reproducible historical time-series.
Postgres table:
eur_huf_rates
┌────────────┬──────────────┬─────────────────┬─────────────────┬────────────────┬───────────────────────┬────────────────┬──────────────┐
│    date    │ rate_eur_huf │ daily_change_abs │ daily_change_pct │ rolling_7d_avg │ rolling_7d_volatility │ direction_flag │ created_at   │
└────────────┴──────────────┴─────────────────┴─────────────────┴────────────────┴───────────────────────┴────────────────┴──────────────┘
🐳 Run Locally With Docker
Clone the repo:
git clone https://github.com/<your-username>/eur-huf-data-pipeline.git
cd eur_huf_data_pipeline
Start the Airflow + Spark + Postgres environment:
docker-compose up -d
Open Airflow:
http://localhost:8080
Enable the DAG: eur_huf_fx_pipeline
Trigger it manually (▶️) or wait for scheduled runs.
📊 What You Get
Fully functioning data pipeline
Daily FX snapshots as raw JSON
Clean time-series dataset in PostgreSQL
Spark-based transformations and rolling metrics
Realistic orchestration DAG
Modular, production-style folder structure
Perfect for:
Data Engineering portfolio
CV / LinkedIn showcase
Interview talking point
Real-world orchestration practice
📈 Sample Architecture Diagram (ASCII)
      +--------------------+
      |  Frankfurter API   |
      +---------+----------+
                |
                | JSON (EUR/HUF)
                v
       +--------+---------+
       |  Airflow: Fetch  |
       +------------------+
                |
                | raw/*.json
                v
       +--------+---------+
       | PySpark Process  |
       |  daily metrics   |
       +--------+---------+
                |
                | cleaned data
                v
       +--------+---------+
       |   PostgreSQL     |
       +------------------+
📌 Future Improvements (optional)
Add Plotly/Streamlit dashboard
Migrate storage → MinIO or BigQuery
Use Delta Lake or Parquet for raw data
Add unit tests for transformation logic
Add CI/CD (GitHub Actions)
👤 Author
Kornél Szabó
(EUR/HUF FX Pipeline is part of portfolio)