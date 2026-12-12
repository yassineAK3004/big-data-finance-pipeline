"""
Spark SQL — Calcul des indicateurs techniques financiers
Lecture depuis Hive, calcul de MA, RSI, MACD, ADX, Bollinger Bands
Stockage des résultats dans une table Hive dédiée.
"""

import argparse
import logging
from datetime import datetime, timedelta

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import Window
from pyspark.sql.types import DoubleType

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger(__name__)


# ─── Initialisation Spark ─────────────────────────────────────────────────────

def create_spark_session():
    return (
        SparkSession.builder
        .appName("FinancialIndicators")
        .config("spark.sql.catalogImplementation", "hive")
        .config("hive.metastore.uris", "thrift://hive-metastore:9083")
        .config("spark.sql.shuffle.partitions", "8")
        .enableHiveSupport()
        .getOrCreate()
    )


# ─── Indicateurs Techniques ───────────────────────────────────────────────────

def compute_moving_averages(df):
    """
    MA5, MA10, MA20, MA50, MA200 — Moyennes mobiles simples
    """
    log.info("Calcul des moyennes mobiles (MA)...")
    w_base = Window.partitionBy("ticker").orderBy("trade_date")

    for period in [5, 10, 20, 50, 200]:
        w = w_base.rowsBetween(-(period - 1), 0)
        df = df.withColumn(f"ma_{period}", F.avg("close_price").over(w))

    return df


def compute_rsi(df, period=14):
    """
    RSI — Relative Strength Index (14 périodes)
    RSI = 100 - 100/(1 + RS)  où RS = avg_gain/avg_loss
    """
    log.info(f"Calcul du RSI ({period} périodes)...")
    w = Window.partitionBy("ticker").orderBy("trade_date")

    df = df.withColumn("prev_close", F.lag("close_price", 1).over(w))
    df = df.withColumn("delta", F.col("close_price") - F.col("prev_close"))
    df = df.withColumn("gain", F.when(F.col("delta") > 0, F.col("delta")).otherwise(0.0))
    df = df.withColumn("loss", F.when(F.col("delta") < 0, -F.col("delta")).otherwise(0.0))

    w_rsi = w.rowsBetween(-(period - 1), 0)
    df = df.withColumn("avg_gain", F.avg("gain").over(w_rsi))
    df = df.withColumn("avg_loss", F.avg("loss").over(w_rsi))

    df = df.withColumn(
        "rsi",
        F.when(F.col("avg_loss") == 0, 100.0)
         .otherwise(100.0 - (100.0 / (1.0 + F.col("avg_gain") / F.col("avg_loss"))))
    )
    return df.drop("prev_close", "delta", "gain", "loss", "avg_gain", "avg_loss")


def compute_macd(df, fast=12, slow=26, signal=9):
    """
    MACD — Moving Average Convergence Divergence
    MACD Line = EMA(12) - EMA(26)
    Signal    = EMA(9) of MACD Line
    Histogram = MACD Line - Signal
    """
    log.info(f"Calcul du MACD ({fast},{slow},{signal})...")
    w = Window.partitionBy("ticker").orderBy("trade_date")

    # EMA approximation avec fenêtre glissante pondérée
    alpha_fast = 2.0 / (fast + 1)
    alpha_slow = 2.0 / (slow + 1)
    alpha_sig  = 2.0 / (signal + 1)

    w_fast = w.rowsBetween(-(fast - 1), 0)
    w_slow = w.rowsBetween(-(slow - 1), 0)

    df = df.withColumn("ema_fast", F.avg("close_price").over(w_fast))
    df = df.withColumn("ema_slow", F.avg("close_price").over(w_slow))
    df = df.withColumn("macd_line", F.col("ema_fast") - F.col("ema_slow"))

    w_sig = w.rowsBetween(-(signal - 1), 0)
    df = df.withColumn("macd_signal", F.avg("macd_line").over(w_sig))
    df = df.withColumn("macd_histogram", F.col("macd_line") - F.col("macd_signal"))

    return df.drop("ema_fast", "ema_slow")


def compute_bollinger_bands(df, period=20, std_dev=2):
    """
    Bandes de Bollinger
    Bande supérieure = MA(20) + 2*σ
    Bande inférieure = MA(20) - 2*σ
    %B = (Close - Lower) / (Upper - Lower)
    """
    log.info(f"Calcul des Bollinger Bands ({period} périodes, {std_dev}σ)...")
    w = Window.partitionBy("ticker").orderBy("trade_date").rowsBetween(-(period - 1), 0)

    df = df.withColumn("bb_mid", F.avg("close_price").over(w))
    df = df.withColumn("bb_std", F.stddev("close_price").over(w))
    df = df.withColumn("bb_upper", F.col("bb_mid") + (std_dev * F.col("bb_std")))
    df = df.withColumn("bb_lower", F.col("bb_mid") - (std_dev * F.col("bb_std")))
    df = df.withColumn(
        "bb_pct_b",
        F.when(
            (F.col("bb_upper") - F.col("bb_lower")) != 0,
            (F.col("close_price") - F.col("bb_lower")) / (F.col("bb_upper") - F.col("bb_lower"))
        ).otherwise(None)
    )
    return df.drop("bb_std")


def compute_adx(df, period=14):
    """
    ADX — Average Directional Index (mesure la force de la tendance)
    +DI et -DI : indicateurs directionnels
    ADX > 25 → tendance forte
    """
    log.info(f"Calcul de l'ADX ({period} périodes)...")
    w = Window.partitionBy("ticker").orderBy("trade_date")

    # True Range
    df = df.withColumn("prev_close", F.lag("close_price", 1).over(w))
    df = df.withColumn("prev_high", F.lag("high_price", 1).over(w))
    df = df.withColumn("prev_low", F.lag("low_price", 1).over(w))

    df = df.withColumn("tr", F.greatest(
        F.col("high_price") - F.col("low_price"),
        F.abs(F.col("high_price") - F.col("prev_close")),
        F.abs(F.col("low_price") - F.col("prev_close"))
    ))

    # Directional Movement
    df = df.withColumn("dm_plus",
        F.when((F.col("high_price") - F.col("prev_high")) > (F.col("prev_low") - F.col("low_price")),
               F.greatest(F.col("high_price") - F.col("prev_high"), F.lit(0.0)))
         .otherwise(0.0))

    df = df.withColumn("dm_minus",
        F.when((F.col("prev_low") - F.col("low_price")) > (F.col("high_price") - F.col("prev_high")),
               F.greatest(F.col("prev_low") - F.col("low_price"), F.lit(0.0)))
         .otherwise(0.0))

    w_adx = w.rowsBetween(-(period - 1), 0)
    df = df.withColumn("atr", F.avg("tr").over(w_adx))
    df = df.withColumn("di_plus",
        F.when(F.col("atr") != 0, 100 * F.avg("dm_plus").over(w_adx) / F.col("atr")).otherwise(0.0))
    df = df.withColumn("di_minus",
        F.when(F.col("atr") != 0, 100 * F.avg("dm_minus").over(w_adx) / F.col("atr")).otherwise(0.0))

    df = df.withColumn("dx",
        F.when((F.col("di_plus") + F.col("di_minus")) != 0,
               100 * F.abs(F.col("di_plus") - F.col("di_minus")) / (F.col("di_plus") + F.col("di_minus")))
         .otherwise(0.0))

    df = df.withColumn("adx", F.avg("dx").over(w_adx))

    return df.drop("prev_close", "prev_high", "prev_low", "tr", "dm_plus", "dm_minus", "dx")


def compute_stochastic(df, k_period=14, d_period=3):
    """
    Stochastique %K et %D
    %K = (Close - Lowest Low) / (Highest High - Lowest Low) * 100
    %D = SMA(3) de %K
    """
    log.info(f"Calcul du Stochastique ({k_period},{d_period})...")
    w = Window.partitionBy("ticker").orderBy("trade_date").rowsBetween(-(k_period - 1), 0)

    df = df.withColumn("lowest_low", F.min("low_price").over(w))
    df = df.withColumn("highest_high", F.max("high_price").over(w))
    df = df.withColumn(
        "stoch_k",
        F.when(
            (F.col("highest_high") - F.col("lowest_low")) != 0,
            100 * (F.col("close_price") - F.col("lowest_low")) /
                  (F.col("highest_high") - F.col("lowest_low"))
        ).otherwise(50.0)
    )

    w_d = Window.partitionBy("ticker").orderBy("trade_date").rowsBetween(-(d_period - 1), 0)
    df = df.withColumn("stoch_d", F.avg("stoch_k").over(w_d))

    return df.drop("lowest_low", "highest_high")


# ─── Pipeline Principal ───────────────────────────────────────────────────────

def main(date_str: str):
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    log.info(f"Lecture des données Hive pour la date : {date_str}")

    # Lire depuis Hive — toutes les données jusqu'à la date fournie
    df = spark.sql(f"""
        SELECT ticker, trade_date, open_price, high_price, low_price,
               close_price, adj_close, volume
        FROM financial_db.stock_prices
        WHERE ingestion_date <= '{date_str}'
        ORDER BY ticker, trade_date
    """)

    log.info(f"Données chargées : {df.count()} lignes")

    # Calcul de tous les indicateurs
    df = compute_moving_averages(df)
    df = compute_rsi(df)
    df = compute_macd(df)
    df = compute_bollinger_bands(df)
    df = compute_adx(df)
    df = compute_stochastic(df)

    # Ajout d'indicateurs complémentaires
    df = df.withColumn("daily_return",
        (F.col("close_price") - F.lag("close_price", 1).over(
            Window.partitionBy("ticker").orderBy("trade_date")
        )) / F.lag("close_price", 1).over(
            Window.partitionBy("ticker").orderBy("trade_date")
        ) * 100
    )

    df = df.withColumn("volume_sma20",
        F.avg("volume").over(
            Window.partitionBy("ticker").orderBy("trade_date").rowsBetween(-19, 0)
        )
    )

    df = df.withColumn("relative_volume", F.col("volume") / F.col("volume_sma20"))

    # Signals de trading simples
    df = df.withColumn("signal_ma_cross",
        F.when(F.col("ma_5") > F.col("ma_20"), "BULLISH")
         .when(F.col("ma_5") < F.col("ma_20"), "BEARISH")
         .otherwise("NEUTRAL")
    )

    df = df.withColumn("signal_rsi",
        F.when(F.col("rsi") < 30, "OVERSOLD")
         .when(F.col("rsi") > 70, "OVERBOUGHT")
         .otherwise("NEUTRAL")
    )

    df = df.withColumn("signal_macd",
        F.when(F.col("macd_histogram") > 0, "BULLISH")
         .when(F.col("macd_histogram") < 0, "BEARISH")
         .otherwise("NEUTRAL")
    )

    # Filtrer uniquement les données récentes pour le stockage
    df_today = df.filter(F.col("trade_date") >= date_str)

    log.info(f"Écriture des indicateurs dans Hive ({df.count()} lignes)...")

    # Sauvegarder dans Hive
    df.write \
      .mode("overwrite") \
      .partitionBy("ticker") \
      .format("parquet") \
      .saveAsTable("financial_db.stock_indicators")

    log.info("Job Spark terminé avec succès.")

    # Statistiques de sortie
    log.info("\n=== Résumé des indicateurs ===")
    df.groupBy("ticker").agg(
        F.count("*").alias("nb_jours"),
        F.avg("rsi").alias("rsi_moyen"),
        F.avg("adx").alias("adx_moyen"),
        F.last("close_price").alias("dernier_cours"),
        F.last("signal_ma_cross").alias("signal_ma"),
    ).show(truncate=False)

    spark.stop()


# ─── Entry Point ──────────────────────────────────────────────────────────────

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Calcul des indicateurs financiers avec Spark SQL")
    parser.add_argument("--date", type=str, default=datetime.today().strftime("%Y-%m-%d"),
                        help="Date de traitement (YYYY-MM-DD)")
    args = parser.parse_args()
    main(args.date)

