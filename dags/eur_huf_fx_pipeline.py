from datetime import datetime, timedelta
import os
import json
import requests

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

RAW_DIR = "/opt/airflow/data/raw"
API_URL = "https://api.frankfurter.app/latest?from=EUR&to=HUF"

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


def fetch_eur_huf(**context):
    # Airflow által adott dátum (execution date)
    ds = context["ds"]  # 'YYYY-MM-DD'

    resp = requests.get(API_URL, timeout=10)
    resp.raise_for_status()
    data = resp.json()

    # Frankfurter struktúra:
    # {"amount":1.0,"base":"EUR","date":"2025-11-20","rates":{"HUF":382.5}}
    date_str = data.get("date", ds)
    rate = data["rates"]["HUF"]

    os.makedirs(RAW_DIR, exist_ok=True)
    out_path = os.path.join(RAW_DIR, f"eur_huf_{date_str}.json")

    payload = {
        "date": date_str,
        "rate": rate,
        "raw": data,
    }

    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False)

    print(f"Saved FX data to {out_path}")


with DAG(
    dag_id="eur_huf_fx_pipeline",
    default_args=default_args,
    description="Fetch EUR/HUF FX rate and store as raw JSON",
    schedule_interval="0 8 * * *",  # napi 8:00
    start_date=datetime(2025, 11, 20),
    catchup=False,
    tags=["fx", "demo"],
) as dag:
    fetch_task = PythonOperator(
        task_id="fetch_eur_huf_rate",
        python_callable=fetch_eur_huf,
        provide_context=True,
    )

    process_task = BashOperator(
        task_id="process_eur_huf_with_pyspark",
        bash_command=(
            "python /opt/airflow/spark_jobs/process_eur_huf.py"
        ),
        env={
            "RAW_DIR": "/opt/airflow/data/raw",
            "PG_URL": "jdbc:postgresql://postgres:5432/airflow",
            "PG_USER": "airflow",
            "PG_PASSWORD": "airflow",
            "PG_TABLE": "eur_huf_rates",
            "JAVA_HOME": "/usr/lib/jvm/java-17-openjdk-arm64",
        },
    )

    fetch_task >> process_task

    