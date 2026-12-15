# Big Data Finance Platform

This project compares **Apache Airflow and Apache Oozie** through a financial analytics pipeline. Airflow schedules data collection for eight stocks and two cryptocurrencies. Spark SQL computes technical indicators, and Streamlit displays the results in an interactive dashboard.

[Architecture](#architecture) · [Quick start](#quick-start) · [Pipeline steps](#pipeline-steps) · [Technical indicators](#technical-indicators) · [Project structure](#project-structure) · [Airflow vs. Oozie](#airflow-vs-oozie)

## Architecture

The dashboard supports two data sources. **Hive (Cluster)** reads indicators computed by Spark. **Yahoo Finance** fetches prices directly so you can explore the dashboard without starting the cluster.

```mermaid
flowchart TB
    Y["Yahoo Finance"] --> F
    S["Stooq"] -. Fallback .-> F
    subgraph A["Apache Airflow · Monday to Friday at 06:00 UTC"]
        F["Fetch market data"] --> V["Validate prices and asset coverage"]
        V --> L["Load prices into Hive"]
        L -. Submit job .-> P["Compute indicators with Spark SQL"]
    end
    subgraph H["Apache Hive · Parquet files on HDFS"]
        R[("stock_prices")]
        I[("stock_indicators")]
    end
    L -->|Write| R
    R -->|Read| P
    P -->|Write| I
    I -->|HiveServer2| D["Streamlit dashboard"]
    Y -->|Direct mode| D
    D --> E["CSV export"]

    classDef source fill:#e0f2fe,stroke:#0284c7,color:#0c4a6e
    classDef storage fill:#ede9fe,stroke:#7c3aed,color:#4c1d95
    classDef output fill:#d1fae5,stroke:#059669,color:#064e3b
    class Y,S source
    class R,I storage
    class D,E output
```

## Quick start

Run the commands below from the repository root. Choose the full Docker setup to run the pipeline or the standalone dashboard to explore Yahoo Finance data.

### Full pipeline with Docker

You need Docker Desktop with Docker Compose and an internet connection. We recommend allocating at least 8 GB of RAM to Docker.

```bash
docker compose up -d --build
docker compose ps -a
```

The `airflow-init` service initializes the database and creates the administrator account. An `Exited (0)` status for this service means initialization completed successfully.

1. Open [Airflow](http://localhost:8080) and sign in with the local username `admin` and password `admin`.
2. Unpause `financial_data_pipeline` and click **Trigger DAG**.
3. In **Grid** view, check that all seven tasks succeeded, including `pipeline_complete`.
4. Open [Streamlit](http://localhost:8501) and select **Hive (Cluster)** in the sidebar to view the pipeline results.

| Service | What to check |
|---|---|
| [Airflow](http://localhost:8080) | DAG runs, task status and logs |
| [Spark Master](http://localhost:8081) | Spark applications and worker resources |
| [HDFS NameNode](http://localhost:9870) | Files and directories stored in HDFS |
| [Streamlit](http://localhost:8501) | Price charts, technical indicators and CSV exports |

To inspect recent scheduler and dashboard logs, run the following command.

```bash
docker compose logs --tail=100 airflow-scheduler streamlit
```

To stop the cluster and keep its named volumes, run this command.

```bash
docker compose down
```

### Standalone dashboard

Use a Python 3.11 environment to install the dependencies and start Streamlit.

```bash
python -m pip install -r streamlit_app/requirements.txt
python -m streamlit run streamlit_app/app.py
```

Open [the dashboard](http://localhost:8501) and select **Yahoo Finance**. This mode runs without Airflow, Hive or a Spark cluster.

## Pipeline steps

The [Airflow DAG](dags/financial_pipeline_dag.py) runs **Monday through Friday at 06:00 UTC**. Five processing tasks run between `pipeline_start` and `pipeline_complete`.

| Task | Purpose |
|---|---|
| `create_hive_table` | Create the Hive database `financial_db` and the `stock_prices` table if missing. |
| `fetch_financial_data` | Fetch open, high, low, close and volume data with `yfinance`. Use Stooq as a fallback. |
| `validate_data` | Stop the run if the null rate exceeds 15% or fewer than five assets are present. |
| `load_to_hive` | Store prices as partitioned Parquet files on HDFS and make them available through Hive. |
| `compute_indicators_spark` | Run the [Spark job](spark_jobs/compute_indicators.py) and write the results to `financial_db.stock_indicators`. |

The DAG defines the tracked assets in `TICKERS`.

- **Stocks** — AAPL, MSFT, GOOGL, AMZN, TSLA, META, NVDA and JPM.
- **Cryptocurrencies** — BTC-USD and ETH-USD.

## Technical indicators

| Indicator | Parameters | What it measures |
|---|---|---|
| Simple moving averages | 5, 10, 20, 50 and 200 periods | Average closing price over different time horizons |
| RSI | 14 periods, thresholds of 30 and 70 | Relative strength of recent gains and losses |
| MACD | 12, 26 and 9 periods | Difference between two moving averages and its relationship to the signal line |
| ADX and directional indicators | 14 periods | Trend strength and direction |
| Bollinger Bands | 20 periods, 2 standard deviations | Price dispersion around a moving average |
| Stochastic oscillator | 14-period %K and 3-period %D | Closing price relative to the recent trading range |

Spark also generates signals from moving average crossovers, RSI and MACD.

> **History matters.** Each fetch starts five days before the DAG’s logical date. A fresh deployment may have too few observations for a full 200-period moving average.

## Project structure

```text
projet/
├── docker-compose.yml              # Services, network and volumes
├── airflow/
│   └── Dockerfile                  # Airflow image with Java and PySpark
├── config/
│   ├── core-site.xml               # HDFS connection settings
│   ├── hadoop.env                  # Hadoop environment variables
│   ├── hive-site.xml               # Hive metastore connection
│   └── spark-defaults.conf         # Spark SQL defaults
├── dags/
│   └── financial_pipeline_dag.py   # Airflow schedule and tasks
├── hive_scripts/
│   └── create_tables.hql           # Hive table definitions and queries
├── spark_jobs/
│   └── compute_indicators.py       # Technical indicator calculations
├── streamlit_app/
│   ├── app.py                      # Interactive dashboard
│   ├── Dockerfile                  # Streamlit image
│   └── requirements.txt            # Python dependencies
├── oozie_workflow/
│   ├── workflow.xml                # Actions and transitions
│   ├── coordinator.xml             # Oozie schedule
│   └── job.properties              # Workflow parameters
├── .gitignore
└── README.md
```

## Airflow vs. Oozie

Docker Compose runs **Apache Airflow** as the orchestrator. The [Oozie workflow](oozie_workflow/) illustrates how to express the pipeline in XML for comparison. The Docker stack does not include an Oozie service.

| Feature | Apache Airflow | Apache Oozie |
|---|---|---|
| Workflow definition | Python DAG | XML actions in `workflow.xml` |
| Scheduling | Cron expression in the DAG | Coordinator in `coordinator.xml` |
| Dependencies | Python `>>` operator | XML `ok` and `error` transitions |
| Configuration | DAG parameters and connection settings | Properties in `job.properties` |

Airflow lets the pipeline call Python functions for data collection and Pandas validation, then submit the Spark job. Task logs make it easier to identify which stage failed and inspect the error.
