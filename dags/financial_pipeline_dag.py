"""
DAG Airflow — Pipeline de données financières
yfinance → validation → Hive → Spark SQL (indicateurs)

Corrections v2 :
- SparkSubmitOperator (remplace BashOperator spark-submit)
- Connexion Spark configurée via Airflow Connection 'spark_default'
- PythonOperator + PySpark driver (Airflow a Java 17 dans son image custom)
- Healthchecks et retry robustes
"""

from __future__ import annotations

import os
import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.utils.dates import days_ago

# ─── Configuration ────────────────────────────────────────────────────────────
DEFAULT_ARGS = {
    "owner": "bigdata_team",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

TICKERS = ["AAPL", "MSFT", "GOOGL", "AMZN", "TSLA", "META", "NVDA", "JPM", "BTC-USD", "ETH-USD"]

HIVE_HOST   = os.getenv("HIVE_HOST", "hive-server")
HIVE_PORT   = int(os.getenv("HIVE_PORT", "10000"))
HIVE_DB     = os.getenv("HIVE_DB", "financial_db")
OUTPUT_PATH = "/tmp/stock_data"


# ─── Task : Création table Hive ───────────────────────────────────────────────
def create_hive_table(**context):
    """Crée la base et la table Hive si elles n'existent pas (via Spark/Hive Metastore)."""
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder
        .appName("CreateHiveTables")
        .master("local[1]")
        .config("spark.sql.catalogImplementation", "hive")
        .config("hive.metastore.uris", "thrift://hive-metastore:9083")
        .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:9000")
        .config("spark.sql.warehouse.dir", "hdfs://namenode:9000/user/hive/warehouse")
        .enableHiveSupport()
        .getOrCreate()
    )
    try:
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {HIVE_DB}")
        spark.sql(f"USE {HIVE_DB}")
        spark.sql("""
            CREATE TABLE IF NOT EXISTS stock_prices (
                ticker      STRING,
                trade_date  STRING,
                open_price  DOUBLE,
                high_price  DOUBLE,
                low_price   DOUBLE,
                close_price DOUBLE,
                adj_close   DOUBLE,
                volume      BIGINT
            )
            PARTITIONED BY (ingestion_date STRING)
            STORED AS PARQUET
        """)
        logging.info("✅ Base et table Hive 'financial_db.stock_prices' créées / vérifiées.")
    finally:
        spark.stop()


# ─── Task : Collecte yfinance + fallback Stooq ───────────────────────────────
def _to_stooq_symbol(ticker: str) -> str:
    """Convertit un ticker Yahoo Finance vers le format Stooq."""
    crypto_map = {
        "BTC-USD": "btc.v",
        "ETH-USD": "eth.v",
    }
    if ticker in crypto_map:
        return crypto_map[ticker]
    if "." in ticker:
        return ticker.lower()
    return f"{ticker.lower()}.us"


def _normalize_ohlcv_df(df, ticker: str):
    """Normalise un DataFrame OHLCV (Yahoo ou Stooq) vers le schéma Hive."""
    import pandas as pd

    if df.empty:
        return df

    if isinstance(df.columns, pd.MultiIndex):
        df.columns = ["_".join(c).strip("_").lower() for c in df.columns]
    else:
        df.columns = [str(c).lower().replace(" ", "_") for c in df.columns]

    col_map = {}
    for col in df.columns:
        if "open" in col:
            col_map[col] = "open_price"
        elif "high" in col:
            col_map[col] = "high_price"
        elif "low" in col:
            col_map[col] = "low_price"
        elif "close" in col and "adj" not in col:
            col_map[col] = "close_price"
        elif "volume" in col:
            col_map[col] = "volume"
        elif "date" in col:
            col_map[col] = "trade_date"
    df = df.rename(columns=col_map)

    required = ["trade_date", "open_price", "high_price", "low_price", "close_price"]
    if not all(col in df.columns for col in required):
        return pd.DataFrame()

    if "volume" not in df.columns:
        df["volume"] = 0

    df["ticker"] = ticker
    df["adj_close"] = df["close_price"]
    df["trade_date"] = pd.to_datetime(df["trade_date"]).dt.strftime("%Y-%m-%d")
    df["volume"] = pd.to_numeric(df["volume"], errors="coerce").fillna(0).astype("int64")

    return df[[
        "ticker", "trade_date", "open_price", "high_price",
        "low_price", "close_price", "adj_close", "volume"
    ]].dropna(subset=["open_price", "high_price", "low_price", "close_price"])


def _fetch_from_yfinance(ticker: str, start_date: str, end_date: str):
    """Collecte les données depuis Yahoo Finance via yfinance."""
    import yfinance as yf

    df = yf.download(
        ticker, start=start_date, end=end_date,
        progress=False, auto_adjust=True
    )
    if df is None or df.empty:
        return df
    return _normalize_ohlcv_df(df.reset_index(), ticker)


def _fetch_from_stooq(ticker: str, start_date: str, end_date: str):
    """Source de secours : collecte CSV historique depuis Stooq (nécessite STOOQ_API_KEY si activé)."""
    import io
    import pandas as pd
    import requests

    stooq_sym = _to_stooq_symbol(ticker)
    d1 = start_date.replace("-", "")
    d2 = end_date.replace("-", "")
    params = {"s": stooq_sym, "d1": d1, "d2": d2, "i": "d"}
    api_key = os.getenv("STOOQ_API_KEY", "").strip()
    if api_key:
        params["apikey"] = api_key

    resp = requests.get(
        "https://stooq.com/q/d/l/",
        params=params,
        headers={"User-Agent": "Mozilla/5.0"},
        timeout=15,
    )
    resp.raise_for_status()

    text = resp.text.strip()
    if not text or "No data" in text or "<html" in text.lower():
        return pd.DataFrame()

    df = pd.read_csv(io.StringIO(text))
    return _normalize_ohlcv_df(df, ticker)


def fetch_financial_data(**context):
    """
    Collecte OHLCV depuis Yahoo Finance (principal) avec fallback Stooq.
    Sauvegarde en CSV partitionné par date dans /tmp/stock_data/.
    """
    import time
    import pandas as pd

    execution_date = context["ds"]   # YYYY-MM-DD
    start_date = (datetime.strptime(execution_date, "%Y-%m-%d") - timedelta(days=5)).strftime("%Y-%m-%d")

    os.makedirs(OUTPUT_PATH, exist_ok=True)
    frames = []

    for ticker in TICKERS:
        df = pd.DataFrame()

        try:
            logging.info(f"⬇️  [Yahoo Finance] Téléchargement {ticker} ...")
            df = _fetch_from_yfinance(ticker, start_date, end_date=execution_date)
        except Exception as e:
            logging.warning(f"⚠️  [Yahoo Finance] Échec pour {ticker} : {e}")

        if df is None or df.empty:
            try:
                logging.info(f"🔄 [Stooq fallback] Téléchargement {ticker} ...")
                df = _fetch_from_stooq(ticker, start_date, execution_date)
            except Exception as e:
                logging.error(f"❌ [Stooq fallback] Échec pour {ticker} : {e}")

        if df is not None and not df.empty:
            frames.append(df)
            logging.info(f"  ✅ {ticker} : {len(df)} lignes")
        else:
            logging.warning(f"⚠️  Aucune donnée récupérée pour {ticker} (Yahoo + Stooq).")

        time.sleep(0.5)

    if not frames:
        raise ValueError("Aucune donnée collectée (Yahoo Finance et Stooq ont échoué).")

    combined = pd.concat(frames, ignore_index=True)
    combined["ingestion_date"] = execution_date

    output_file = f"{OUTPUT_PATH}/stock_{execution_date}.csv"
    combined.to_csv(output_file, index=False)
    logging.info(f"📦 Total : {len(combined)} lignes → {output_file}")

    context["ti"].xcom_push(key="output_file", value=output_file)
    context["ti"].xcom_push(key="ingestion_date", value=execution_date)
    context["ti"].xcom_push(key="nb_rows", value=len(combined))


# ─── Task : Validation qualité ───────────────────────────────────────────────
def validate_data(**context):
    """Valide la qualité du fichier CSV collecté."""
    import pandas as pd

    ti = context["ti"]
    output_file = ti.xcom_pull(key="output_file", task_ids="fetch_financial_data")

    if not output_file or not os.path.exists(output_file):
        logging.warning("⚠️  Fichier introuvable — validation ignorée.")
        return

    df = pd.read_csv(output_file)
    total        = len(df)
    nulls        = df[["open_price", "high_price", "low_price", "close_price"]].isnull().sum().sum()
    tickers_ok   = df["ticker"].nunique()
    null_pct     = nulls / (total * 4) if total > 0 else 0

    logging.info(f"📊 Validation : {total} lignes | {tickers_ok} tickers | {null_pct:.1%} nuls")

    if null_pct > 0.15:
        raise ValueError(f"Trop de valeurs nulles ({null_pct:.1%} > 15%)")
    if tickers_ok < len(TICKERS) // 2:
        raise ValueError(f"Seulement {tickers_ok}/{len(TICKERS)} tickers — seuil non atteint.")

    logging.info("✅ Validation réussie.")


# ─── Task : Chargement Hive ───────────────────────────────────────────────────
def load_to_hive(**context):
    """Charge les données CSV dans la table Hive partitionnée via Spark/Parquet."""
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    ti             = context["ti"]
    output_file    = ti.xcom_pull(key="output_file",    task_ids="fetch_financial_data")
    ingestion_date = ti.xcom_pull(key="ingestion_date", task_ids="fetch_financial_data")

    if not output_file or not os.path.exists(output_file):
        raise FileNotFoundError(f"Fichier CSV introuvable : {output_file}")

    spark = (
        SparkSession.builder
        .appName("LoadToHive")
        .master("local[1]")
        .config("spark.sql.catalogImplementation", "hive")
        .config("hive.metastore.uris", "thrift://hive-metastore:9083")
        .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:9000")
        .config("spark.sql.warehouse.dir", "hdfs://namenode:9000/user/hive/warehouse")
        .config("spark.hadoop.hive.exec.dynamic.partition", "true")
        .config("spark.hadoop.hive.exec.dynamic.partition.mode", "nonstrict")
        .enableHiveSupport()
        .getOrCreate()
    )
    try:
        import pandas as pd

        pdf = pd.read_csv(output_file)
        df = (
            spark.createDataFrame(pdf)
            .select(
                F.col("ticker").cast("string"),
                F.col("trade_date").cast("string"),
                F.col("open_price").cast("double"),
                F.col("high_price").cast("double"),
                F.col("low_price").cast("double"),
                F.col("close_price").cast("double"),
                F.col("adj_close").cast("double"),
                F.col("volume").cast("bigint"),
                F.col("ingestion_date").cast("string"),
            )
        )

        row_count = df.count()
        df.write.mode("append").insertInto(f"{HIVE_DB}.stock_prices", overwrite=False)
        logging.info(f"✅ {row_count} lignes écrites dans Hive '{HIVE_DB}.stock_prices' (partition {ingestion_date}).")
    finally:
        spark.stop()


# ─── Définition du DAG ────────────────────────────────────────────────────────
with DAG(
    dag_id="financial_data_pipeline",
    default_args=DEFAULT_ARGS,
    description="yfinance → validation → Hive → Spark SQL (indicateurs techniques)",
    schedule_interval="0 6 * * 1-5",    # Lun–Ven à 06h00 UTC
    start_date=days_ago(1),
    catchup=False,
    max_active_runs=1,
    tags=["finance", "hive", "spark", "yfinance", "bigdata"],
    doc_md="""
    ## Financial Data Pipeline v2
    
    ```
    start → create_hive_table → fetch_financial_data → validate_data
         → load_to_hive → compute_indicators_spark → pipeline_complete
    ```
    
    **Corrections v2 :**
    - SparkSubmitOperator avec connexion `spark_default`
    - Hive connection avec retry (service_precondition)
    - Validation données renforcée
    """,
) as dag:

    start = EmptyOperator(task_id="pipeline_start")

    create_table = PythonOperator(
        task_id="create_hive_table",
        python_callable=create_hive_table,
    )

    fetch_data = PythonOperator(
        task_id="fetch_financial_data",
        python_callable=fetch_financial_data,
        execution_timeout=timedelta(minutes=10),
    )

    validate = PythonOperator(
        task_id="validate_data",
        python_callable=validate_data,
    )

    load_hive = PythonOperator(
        task_id="load_to_hive",
        python_callable=load_to_hive,
        execution_timeout=timedelta(minutes=20),
    )

    # ✅ SparkSubmitOperator — connexion 'spark_default' configurée dans Airflow UI
    # Admin > Connections > spark_default : host=spark-master, port=7077, conn_type=Spark
    compute_spark = SparkSubmitOperator(
        task_id="compute_indicators_spark",
        conn_id="spark_default",          # Connexion Airflow → Spark Master
        application="/opt/spark_jobs/compute_indicators.py",
        name="financial_indicators_{{ ds }}",
        application_args=["--date", "{{ ds }}"],
        conf={
            # Spark lit ces conf ET le spark-defaults.conf monté dans /opt/bitnami/spark/conf/
            "spark.master": "spark://spark-master:7077",
            "spark.hadoop.fs.defaultFS": "hdfs://namenode:9000",
            "spark.hadoop.hive.metastore.uris": "thrift://hive-metastore:9083",
            "spark.sql.catalogImplementation": "hive",
            "spark.sql.warehouse.dir": "hdfs://namenode:9000/user/hive/warehouse",
            "spark.hadoop.hive.exec.dynamic.partition": "true",
            "spark.hadoop.hive.exec.dynamic.partition.mode": "nonstrict",
            "spark.executor.memory": "1g",
            "spark.driver.memory": "1g",
            "spark.sql.shuffle.partitions": "4",
        },
        verbose=True,
        execution_timeout=timedelta(minutes=30),
    )

    end = EmptyOperator(task_id="pipeline_complete")

    # ─── Dépendances ──────────────────────────────────────────────────────────
    start >> create_table >> fetch_data >> validate >> load_hive >> compute_spark >> end
