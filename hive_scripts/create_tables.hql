-- ============================================================
-- Scripts HiveQL — Création et gestion des tables financières
-- ============================================================

-- 1. Création de la base de données
CREATE DATABASE IF NOT EXISTS financial_db
COMMENT 'Base de données pour les données financières boursières'
LOCATION '/user/hive/warehouse/financial_db.db';

USE financial_db;

-- 2. Table principale des prix boursiers (partitionnée par date d'ingestion)
CREATE TABLE IF NOT EXISTS stock_prices (
    ticker      STRING      COMMENT 'Symbole boursier (ex: AAPL, TSLA)',
    trade_date  STRING      COMMENT 'Date de cotation (YYYY-MM-DD)',
    open_price  DOUBLE      COMMENT 'Prix d ouverture',
    high_price  DOUBLE      COMMENT 'Plus haut de la journée',
    low_price   DOUBLE      COMMENT 'Plus bas de la journée',
    close_price DOUBLE      COMMENT 'Prix de clôture',
    adj_close   DOUBLE      COMMENT 'Prix de clôture ajusté',
    volume      BIGINT      COMMENT 'Volume échangé'
)
PARTITIONED BY (ingestion_date STRING COMMENT 'Date d ingestion YYYY-MM-DD')
STORED AS PARQUET
TBLPROPERTIES (
    'parquet.compress'='SNAPPY',
    'transient_lastDdlTime'='0'
);

-- 3. Table des indicateurs techniques (calculée par Spark)
CREATE TABLE IF NOT EXISTS stock_indicators (
    ticker          STRING,
    trade_date      STRING,
    open_price      DOUBLE,
    high_price      DOUBLE,
    low_price       DOUBLE,
    close_price     DOUBLE,
    adj_close       DOUBLE,
    volume          BIGINT,
    -- Moyennes Mobiles
    ma_5            DOUBLE COMMENT 'Moyenne mobile 5 jours',
    ma_10           DOUBLE COMMENT 'Moyenne mobile 10 jours',
    ma_20           DOUBLE COMMENT 'Moyenne mobile 20 jours',
    ma_50           DOUBLE COMMENT 'Moyenne mobile 50 jours',
    ma_200          DOUBLE COMMENT 'Moyenne mobile 200 jours',
    -- RSI
    rsi             DOUBLE COMMENT 'Relative Strength Index (14j)',
    -- MACD
    macd_line       DOUBLE COMMENT 'Ligne MACD (EMA12 - EMA26)',
    macd_signal     DOUBLE COMMENT 'Signal MACD (EMA9 du MACD)',
    macd_histogram  DOUBLE COMMENT 'Histogramme MACD',
    -- Bollinger Bands
    bb_mid          DOUBLE COMMENT 'Bande de Bollinger centrale (MA20)',
    bb_upper        DOUBLE COMMENT 'Bande de Bollinger supérieure',
    bb_lower        DOUBLE COMMENT 'Bande de Bollinger inférieure',
    bb_pct_b        DOUBLE COMMENT 'Pourcentage B de Bollinger',
    -- ADX
    atr             DOUBLE COMMENT 'Average True Range',
    di_plus         DOUBLE COMMENT 'Indicateur directionnel positif',
    di_minus        DOUBLE COMMENT 'Indicateur directionnel négatif',
    adx             DOUBLE COMMENT 'Average Directional Index',
    -- Stochastique
    stoch_k         DOUBLE COMMENT 'Stochastique %K',
    stoch_d         DOUBLE COMMENT 'Stochastique %D',
    -- Métriques additionnelles
    daily_return    DOUBLE COMMENT 'Rendement journalier (%)',
    volume_sma20    DOUBLE COMMENT 'Volume moyen 20 jours',
    relative_volume DOUBLE COMMENT 'Volume relatif',
    -- Signaux
    signal_ma_cross STRING COMMENT 'Signal croisement MA (BULLISH/BEARISH/NEUTRAL)',
    signal_rsi      STRING COMMENT 'Signal RSI (OVERSOLD/OVERBOUGHT/NEUTRAL)',
    signal_macd     STRING COMMENT 'Signal MACD (BULLISH/BEARISH/NEUTRAL)'
)
PARTITIONED BY (ticker STRING)
STORED AS PARQUET
TBLPROPERTIES ('parquet.compress'='SNAPPY');

-- ============================================================
-- Requêtes d'analyse utiles
-- ============================================================

-- Derniers cours par ticker
-- SELECT ticker, trade_date, close_price, rsi, adx, signal_ma_cross
-- FROM stock_indicators
-- WHERE trade_date = (SELECT MAX(trade_date) FROM stock_indicators)
-- ORDER BY ticker;

-- Tickers en survente (RSI < 30)
-- SELECT ticker, trade_date, close_price, rsi
-- FROM stock_indicators
-- WHERE rsi < 30
-- ORDER BY rsi ASC;

-- Performance sur 30 jours
-- SELECT ticker,
--        FIRST(close_price) as open_30d,
--        LAST(close_price)  as close_30d,
--        (LAST(close_price) - FIRST(close_price)) / FIRST(close_price) * 100 as perf_30d
-- FROM stock_indicators
-- WHERE trade_date >= DATE_SUB(CURRENT_DATE, 30)
-- GROUP BY ticker
-- ORDER BY perf_30d DESC;

