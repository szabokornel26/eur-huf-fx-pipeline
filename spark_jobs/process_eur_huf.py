import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

import pandas as pd
from sqlalchemy import create_engine



def main():
    
    raw_dir = os.getenv("RAW_DIR", "/opt/airflow/data/raw")
    pg_url = os.getenv("PG_URL", "jdbc:postgresql://postgres:5432/airflow")
    pg_user = os.getenv("PG_USER", "airflow")
    pg_password = os.getenv("PG_PASSWORD", "airflow")
    pg_table = os.getenv("PG_TABLE", "eur_huf_rates")

    spark = (
        SparkSession.builder
        .appName("EUR_HUF_FX_PROCESS")
        .getOrCreate()
    )

    # RAW data read
    df_raw = spark.read.json(f"{raw_dir}/*.json")

    
    # "date" (YYYY-MM-DD)
    # "rate" (EUR/HUF)
    df = (
        df_raw
        .select(
            F.to_date("date").alias("date"),
            F.col("rate").cast("double").alias("rate_eur_huf"),
        )
        .dropna(subset=["date", "rate_eur_huf"])
        .dropDuplicates(["date"])
    )

    # Order by date
    window_spec = Window.orderBy("date")

    # Previous day rate
    df = df.withColumn(
        "prev_rate",
        F.lag("rate_eur_huf").over(window_spec),
    )

    # Daily change absolute
    df = df.withColumn(
        "daily_change_abs",
        F.when(
            F.col("prev_rate").isNotNull(),
            F.col("rate_eur_huf") - F.col("prev_rate"),
        ),
    )

    # Daily change percentage
    df = df.withColumn(
        "daily_change_pct",
        F.when(
            F.col("prev_rate").isNotNull() & (F.col("prev_rate") != 0),
            (F.col("rate_eur_huf") - F.col("prev_rate")) / F.col("prev_rate"),
        ),
    )

    # 7 days rolling window
    rolling_window = Window.orderBy("date").rowsBetween(-6, 0)

    df = df.withColumn(
        "rolling_7d_avg",
        F.avg("rate_eur_huf").over(rolling_window),
    ).withColumn(
        "rolling_7d_volatility",
        F.stddev("rate_eur_huf").over(rolling_window),
    )

    # Indicator flag
    df = df.withColumn(
        "direction_flag",
        F.when(F.col("daily_change_pct") > 0.0005, F.lit("up"))
         .when(F.col("daily_change_pct") < -0.0005, F.lit("down"))
         .otherwise(F.lit("flat")),
    )

    # Outputs
    df_out = df.select(
        "date",
        "rate_eur_huf",
        "daily_change_abs",
        "daily_change_pct",
        "rolling_7d_avg",
        "rolling_7d_volatility",
        "direction_flag",
    )

    # Load into postgres via pandas
    # Spark DF -> Pandas DF
    pdf = df_out.toPandas()

    # SQLAlchemy engine
    pg_user = os.getenv("PG_USER", "airflow")
    pg_password = os.getenv("PG_PASSWORD", "airflow")
    pg_host = os.getenv("PG_HOST", "postgres")
    pg_db = os.getenv("PG_DB", "airflow")

    engine = create_engine(f"postgresql+psycopg2://{pg_user}:{pg_password}@{pg_host}:5432/{pg_db}")

    # if_exist append if you want to change
    pdf.to_sql("eur_huf_rates", engine, if_exists="replace", index=False)

    spark.stop()



if __name__ == "__main__":
    main()
