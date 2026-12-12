"""
Streamlit Application — BigData Finance Dashboard
Visualizations: Price & MA, RSI & Stochastic, MACD, ADX, Comparison, Advanced Analysis
Data Sources: Hive (Cluster via PyHive) / Yahoo Finance (Direct)
"""

import os
import warnings
from datetime import datetime, timedelta

import numpy as np
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import streamlit as st

warnings.filterwarnings("ignore")

# ─── Page Configuration ───────────────────────────────────────────────────────
st.set_page_config(
    page_title="BigData Finance Dashboard",
    page_icon="📈",
    layout="wide",
    initial_sidebar_state="expanded",
)

# ─── Ticker Catalog ───────────────────────────────────────────────────────────
TICKER_LABELS = {
    "AAPL": "AAPL — Apple Inc.",
    "MSFT": "MSFT — Microsoft Corp.",
    "GOOGL": "GOOGL — Alphabet Inc.",
    "AMZN": "AMZN — Amazon.com Inc.",
    "TSLA": "TSLA — Tesla Inc.",
    "META": "META — Meta Platforms",
    "NVDA": "NVDA — NVIDIA Corp.",
    "JPM": "JPM — JPMorgan Chase",
    "BTC-USD": "BTC-USD — Bitcoin",
    "ETH-USD": "ETH-USD — Ethereum",
    "SPY": "SPY — S&P 500 ETF",
    "QQQ": "QQQ — Nasdaq 100 ETF",
    "GLD": "GLD — Gold ETF",
    "TLT": "TLT — 20+ Yr Treasury ETF",
    "XOM": "XOM — Exxon Mobil",
}
AVAILABLE_TICKERS = list(TICKER_LABELS.keys())

# ─── Custom SaaS Light Theme CSS ──────────────────────────────────────────────
st.markdown("""
<style>
    /* Page background */
    .stApp {
        background-color: #F8FAFC;
        color: #0F172A;
    }
    .block-container {
        padding-top: 1.75rem;
        padding-bottom: 2rem;
        max-width: 1400px;
    }

    /* Sidebar styling */
    section[data-testid="stSidebar"] {
        background-color: #FFFFFF;
        border-right: 1px solid #E2E8F0;
    }
    section[data-testid="stSidebar"] .block-container {
        padding-top: 1.5rem;
    }
    .brand-row {
        display: flex;
        align-items: center;
        gap: 10px;
        margin-bottom: 1.25rem;
    }
    .brand-icon {
        width: 32px;
        height: 32px;
        border-radius: 8px;
        background: #4F46E5;
        color: #FFFFFF;
        display: flex;
        align-items: center;
        justify-content: center;
        font-size: 16px;
        font-weight: 700;
    }
    .brand-title {
        font-size: 1.1rem;
        font-weight: 700;
        color: #0F172A;
        letter-spacing: -0.01em;
    }
    .nav-label {
        font-size: 0.72rem;
        font-weight: 700;
        text-transform: uppercase;
        letter-spacing: 0.06em;
        color: #64748B;
        margin-top: 0.9rem;
        margin-bottom: 0.35rem;
    }

    /* Header row */
    .top-header-row {
        display: flex;
        align-items: center;
        justify-content: space-between;
        margin-bottom: 1.1rem;
    }
    .main-title {
        font-size: 1.75rem;
        font-weight: 700;
        color: #0F172A;
        margin: 0;
        letter-spacing: -0.02em;
    }
    .status-pill {
        background: #ECFDF5;
        color: #059669;
        border: 1px solid #A7F3D0;
        padding: 5px 14px;
        border-radius: 999px;
        font-size: 0.8rem;
        font-weight: 600;
    }

    /* KPI cards */
    .kpi-card {
        background: #FFFFFF;
        border: 1px solid #E2E8F0;
        border-radius: 12px;
        padding: 1rem 1.15rem;
        box-shadow: 0 1px 2px rgba(15, 23, 42, 0.04);
        height: 118px;
        display: flex;
        flex-direction: column;
        justify-content: space-between;
    }
    .kpi-label {
        font-size: 0.8rem;
        font-weight: 500;
        color: #64748B;
    }
    .kpi-value {
        font-size: 1.65rem;
        font-weight: 700;
        color: #0F172A;
        line-height: 1.15;
    }
    .kpi-sub {
        font-size: 0.78rem;
        font-weight: 600;
    }
    .sub-pos { color: #059669; }
    .sub-neg { color: #DC2626; }
    .sub-warn { color: #D97706; }
    .sub-muted { color: #64748B; font-weight: 500; }

    /* RSI mini bar */
    .rsi-bar-wrap {
        width: 100%;
        height: 5px;
        border-radius: 999px;
        background: linear-gradient(90deg, #10B981 0%, #E2E8F0 30%, #E2E8F0 70%, #EF4444 100%);
        position: relative;
        margin-top: 4px;
        margin-bottom: 2px;
    }
    .rsi-marker {
        position: absolute;
        top: -3px;
        width: 3px;
        height: 11px;
        background: #0F172A;
        border-radius: 2px;
    }

    /* Signals bar */
    .signals-bar {
        background: #FFFFFF;
        border: 1px solid #E2E8F0;
        border-radius: 12px;
        padding: 0.75rem 1.15rem;
        margin: 1rem 0 1.1rem 0;
        display: flex;
        align-items: center;
        justify-content: space-between;
        flex-wrap: wrap;
        gap: 10px;
        box-shadow: 0 1px 2px rgba(15, 23, 42, 0.04);
    }
    .signals-left {
        display: flex;
        align-items: center;
        flex-wrap: wrap;
        gap: 10px;
    }
    .signals-title {
        font-size: 0.85rem;
        font-weight: 600;
        color: #475569;
        margin-right: 4px;
    }
    .sig-pill {
        padding: 4px 12px;
        border-radius: 999px;
        font-size: 0.8rem;
        font-weight: 600;
    }
    .sig-bull { background: #ECFDF5; color: #059669; }
    .sig-bear { background: #FEF2F2; color: #DC2626; }
    .sig-neut { background: #FEF3C7; color: #B45309; }
    .score-pill {
        background: #0F172A;
        color: #FFFFFF;
        padding: 5px 14px;
        border-radius: 999px;
        font-size: 0.8rem;
        font-weight: 600;
    }

    /* Tabs styling */
    .stTabs [data-baseweb="tab-list"] {
        gap: 8px;
        border-bottom: 1px solid #E2E8F0;
        background: #FFFFFF;
        padding: 0.35rem 0.75rem 0 0.75rem;
        border-radius: 12px 12px 0 0;
    }
    .stTabs [data-baseweb="tab"] {
        font-size: 0.88rem;
        font-weight: 600;
        color: #64748B;
        padding: 0.6rem 0.9rem;
    }
    .stTabs [aria-selected="true"] {
        color: #4F46E5 !important;
    }

    /* Refresh button in sidebar */
    section[data-testid="stSidebar"] div.stButton > button[kind="primary"] {
        background-color: #4F46E5;
        border-color: #4F46E5;
        color: #FFFFFF;
        border-radius: 10px;
        font-weight: 600;
        padding: 0.5rem 1rem;
    }
    section[data-testid="stSidebar"] div.stButton > button[kind="primary"]:hover {
        background-color: #4338CA;
        border-color: #4338CA;
    }
</style>
""", unsafe_allow_html=True)


# ─── Data Loading ─────────────────────────────────────────────────────────────

@st.cache_data(ttl=3600)
def load_data_from_hive(ticker: str, start: str, end: str) -> pd.DataFrame:
    """Load precomputed indicator data from Hive via PyHive (HiveServer2)."""
    try:
        from pyhive import hive

        conn = hive.Connection(
            host=os.getenv("HIVE_HOST", "hive-server"),
            port=int(os.getenv("HIVE_PORT", "10000")),
            username="hive",
        )
        query = f"""
            SELECT * FROM financial_db.stock_indicators
            WHERE ticker = '{ticker}'
              AND trade_date BETWEEN '{start}' AND '{end}'
            ORDER BY trade_date
        """
        df = pd.read_sql(query, conn)
        conn.close()

        if not df.empty:
            df.columns = [c.split(".")[-1] for c in df.columns]
            df["trade_date"] = pd.to_datetime(df["trade_date"])
        return df
    except Exception as e:
        st.sidebar.caption(f"Hive notice: {e}")
        return pd.DataFrame()


@st.cache_data(ttl=1800)
def load_data_yfinance(ticker: str, start: str, end: str) -> pd.DataFrame:
    """
    Fallback: fetch OHLCV directly from Yahoo Finance and compute technical indicators.
    """
    import yfinance as yf

    df = yf.download(ticker, start=start, end=end, progress=False, auto_adjust=True)
    if df is None or df.empty:
        return pd.DataFrame()

    df = df.reset_index()
    if isinstance(df.columns, pd.MultiIndex):
        df.columns = ["_".join(str(x) for x in c).strip("_").lower() for c in df.columns]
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
            col_map[col] = "date"
    df = df.rename(columns=col_map)

    df["adj_close"] = df["close_price"]
    df["trade_date"] = pd.to_datetime(df["date"])
    df["ticker"] = ticker

    close = df["close_price"]

    # Moving Averages
    for p in [5, 10, 20, 50, 200]:
        df[f"ma_{p}"] = close.rolling(p).mean()

    # RSI (14)
    delta = close.diff()
    gain = delta.clip(lower=0).rolling(14).mean()
    loss = (-delta.clip(upper=0)).rolling(14).mean()
    df["rsi"] = 100 - (100 / (1 + gain / loss.replace(0, np.nan)))

    # MACD (12, 26, 9)
    ema12 = close.ewm(span=12, adjust=False).mean()
    ema26 = close.ewm(span=26, adjust=False).mean()
    df["macd_line"] = ema12 - ema26
    df["macd_signal"] = df["macd_line"].ewm(span=9, adjust=False).mean()
    df["macd_histogram"] = df["macd_line"] - df["macd_signal"]

    # Bollinger Bands (20, 2 std)
    df["bb_mid"] = close.rolling(20).mean()
    bb_std = close.rolling(20).std()
    df["bb_upper"] = df["bb_mid"] + 2 * bb_std
    df["bb_lower"] = df["bb_mid"] - 2 * bb_std
    df["bb_pct_b"] = (close - df["bb_lower"]) / (df["bb_upper"] - df["bb_lower"])

    # ATR & ADX (14)
    high, low, prev_close = df["high_price"], df["low_price"], close.shift(1)
    tr = pd.concat([
        high - low,
        (high - prev_close).abs(),
        (low - prev_close).abs()
    ], axis=1).max(axis=1)
    df["atr"] = tr.rolling(14).mean()

    dm_plus = ((high - high.shift(1)).clip(lower=0)).where((high - high.shift(1)) > (low.shift(1) - low), 0)
    dm_minus = ((low.shift(1) - low).clip(lower=0)).where((low.shift(1) - low) > (high - high.shift(1)), 0)
    di_plus = 100 * dm_plus.rolling(14).mean() / df["atr"].replace(0, np.nan)
    di_minus = 100 * dm_minus.rolling(14).mean() / df["atr"].replace(0, np.nan)
    dx = 100 * (di_plus - di_minus).abs() / (di_plus + di_minus).replace(0, np.nan)
    df["di_plus"] = di_plus
    df["di_minus"] = di_minus
    df["adx"] = dx.rolling(14).mean()

    # Stochastic (14, 3)
    low14 = low.rolling(14).min()
    high14 = high.rolling(14).max()
    df["stoch_k"] = 100 * (close - low14) / (high14 - low14).replace(0, np.nan)
    df["stoch_d"] = df["stoch_k"].rolling(3).mean()

    # Daily Return & Relative Volume
    df["daily_return"] = close.pct_change() * 100
    df["volume_sma20"] = df["volume"].rolling(20).mean()
    df["relative_volume"] = df["volume"] / df["volume_sma20"]

    # Trading Signals
    df["signal_ma_cross"] = np.where(
        df["ma_5"] > df["ma_20"], "BULLISH",
        np.where(df["ma_5"] < df["ma_20"], "BEARISH", "NEUTRAL")
    )
    df["signal_rsi"] = np.where(
        df["rsi"] < 30, "OVERSOLD",
        np.where(df["rsi"] > 70, "OVERBOUGHT", "NEUTRAL")
    )
    df["signal_macd"] = np.where(
        df["macd_histogram"] > 0, "BULLISH",
        np.where(df["macd_histogram"] < 0, "BEARISH", "NEUTRAL")
    )

    return df.dropna(subset=["close_price"])


def load_data(ticker: str, start: str, end: str, source: str) -> pd.DataFrame:
    """Route data loading between Hive Cluster and Yahoo Finance."""
    if source == "Hive (Cluster)":
        df = load_data_from_hive(ticker, start, end)
        if df.empty:
            st.warning("Hive data unavailable for this selection. Switching to Yahoo Finance.")
            df = load_data_yfinance(ticker, start, end)
    else:
        df = load_data_yfinance(ticker, start, end)
    return df


# ─── Visualizations (Light SaaS Theme) ────────────────────────────────────────

def _apply_clean_layout(fig: go.Figure, height: int = 480) -> go.Figure:
    """Apply consistent crisp light styling to all Plotly charts."""
    fig.update_layout(
        height=height,
        template="plotly_white",
        paper_bgcolor="#FFFFFF",
        plot_bgcolor="#FFFFFF",
        font=dict(family="Inter, sans-serif", color="#334155", size=12),
        legend=dict(
            orientation="h",
            yanchor="bottom",
            y=1.02,
            xanchor="right",
            x=1,
            bgcolor="rgba(255,255,255,0)",
        ),
        margin=dict(l=12, r=12, t=42, b=12),
        hovermode="x unified",
    )
    fig.update_xaxes(showgrid=False, linecolor="#E2E8F0")
    fig.update_yaxes(gridcolor="#F1F5F9", zerolinecolor="#E2E8F0")
    return fig


def plot_price_ma(
    df: pd.DataFrame,
    ticker: str,
    chart_style: str = "Line",
    show_ma: bool = True,
    show_bb: bool = True,
) -> go.Figure:
    """VIZ 1 — Price & Moving Averages + Volume."""
    fig = make_subplots(
        rows=2, cols=1, shared_xaxes=True,
        vertical_spacing=0.04,
        row_heights=[0.76, 0.24],
    )

    if chart_style == "Candlestick":
        fig.add_trace(go.Candlestick(
            x=df["trade_date"],
            open=df["open_price"], high=df["high_price"],
            low=df["low_price"], close=df["close_price"],
            name="Price (OHLC)",
            increasing_line_color="#10B981",
            decreasing_line_color="#EF4444",
        ), row=1, col=1)
    else:
        fig.add_trace(go.Scatter(
            x=df["trade_date"], y=df["close_price"],
            name="Price",
            mode="lines",
            line=dict(color="#4F46E5", width=2.2),
        ), row=1, col=1)

    if show_ma:
        ma_styles = {
            "ma_20": ("MA 20", "#8B5CF6"),
            "ma_50": ("MA 50", "#D97706"),
            "ma_200": ("MA 200", "#0D9488"),
        }
        for col, (label, color) in ma_styles.items():
            if col in df.columns and df[col].notna().any():
                fig.add_trace(go.Scatter(
                    x=df["trade_date"], y=df[col],
                    name=label,
                    line=dict(color=color, width=1.6),
                ), row=1, col=1)

    if show_bb and "bb_upper" in df.columns and df["bb_upper"].notna().any():
        fig.add_trace(go.Scatter(
            x=df["trade_date"], y=df["bb_upper"],
            name="Bollinger Bands",
            line=dict(color="rgba(148, 163, 184, 0.45)", width=1, dash="dot"),
            showlegend=True,
        ), row=1, col=1)
        fig.add_trace(go.Scatter(
            x=df["trade_date"], y=df["bb_lower"],
            name="BB Lower",
            line=dict(color="rgba(148, 163, 184, 0.45)", width=1, dash="dot"),
            fill="tonexty",
            fillcolor="rgba(148, 163, 184, 0.12)",
            showlegend=False,
        ), row=1, col=1)

    fig.add_trace(go.Bar(
        x=df["trade_date"], y=df["volume"],
        name="Volume",
        marker_color="rgba(99, 102, 241, 0.35)",
        showlegend=False,
    ), row=2, col=1)

    fig.update_layout(
        title=dict(text=f"Price & Moving Averages — {ticker}", x=0, font=dict(size=15, color="#0F172A")),
        xaxis_rangeslider_visible=False,
    )
    return _apply_clean_layout(fig, height=500)


def plot_rsi_stochastic(df: pd.DataFrame, ticker: str) -> go.Figure:
    """VIZ 2 — RSI (14) and Stochastic %K / %D."""
    fig = make_subplots(
        rows=2, cols=1, shared_xaxes=True,
        vertical_spacing=0.08,
        subplot_titles=["RSI (14 Periods)", "Stochastic %K / %D"],
    )

    fig.add_trace(go.Scatter(
        x=df["trade_date"], y=df["rsi"],
        name="RSI (14)", line=dict(color="#4F46E5", width=2),
    ), row=1, col=1)

    fig.add_hline(y=70, line_dash="dash", line_color="#EF4444", annotation_text="Overbought (70)", row=1, col=1)
    fig.add_hline(y=30, line_dash="dash", line_color="#10B981", annotation_text="Oversold (30)", row=1, col=1)
    fig.add_hrect(y0=70, y1=100, fillcolor="rgba(239, 68, 68, 0.06)", line_width=0, row=1, col=1)
    fig.add_hrect(y0=0, y1=30, fillcolor="rgba(16, 185, 129, 0.06)", line_width=0, row=1, col=1)

    fig.add_trace(go.Scatter(
        x=df["trade_date"], y=df["stoch_k"],
        name="%K", line=dict(color="#D97706", width=2),
    ), row=2, col=1)
    fig.add_trace(go.Scatter(
        x=df["trade_date"], y=df["stoch_d"],
        name="%D", line=dict(color="#0D9488", width=1.6, dash="dash"),
    ), row=2, col=1)
    fig.add_hline(y=80, line_dash="dash", line_color="#94A3B8", row=2, col=1)
    fig.add_hline(y=20, line_dash="dash", line_color="#94A3B8", row=2, col=1)

    fig.update_yaxes(range=[0, 100], row=1, col=1)
    fig.update_yaxes(range=[0, 100], row=2, col=1)
    fig.update_layout(title=dict(text=f"Momentum Oscillators — {ticker}", x=0, font=dict(size=15, color="#0F172A")))
    return _apply_clean_layout(fig, height=480)


def plot_macd(df: pd.DataFrame, ticker: str) -> go.Figure:
    """VIZ 3 — MACD Line, Signal Line, and Histogram."""
    fig = make_subplots(
        rows=2, cols=1, shared_xaxes=True,
        vertical_spacing=0.08,
        row_heights=[0.6, 0.4],
        subplot_titles=["MACD Line vs Signal", "MACD Histogram"],
    )

    fig.add_trace(go.Scatter(
        x=df["trade_date"], y=df["macd_line"],
        name="MACD", line=dict(color="#4F46E5", width=2),
    ), row=1, col=1)
    fig.add_trace(go.Scatter(
        x=df["trade_date"], y=df["macd_signal"],
        name="Signal", line=dict(color="#D97706", width=1.6, dash="dash"),
    ), row=1, col=1)
    fig.add_hline(y=0, line_dash="dot", line_color="#94A3B8", row=1, col=1)

    colors = ["#10B981" if v >= 0 else "#EF4444" for v in df["macd_histogram"].fillna(0)]
    fig.add_trace(go.Bar(
        x=df["trade_date"], y=df["macd_histogram"],
        name="Histogram", marker_color=colors, opacity=0.8,
    ), row=2, col=1)
    fig.add_hline(y=0, line_dash="dot", line_color="#94A3B8", row=2, col=1)

    fig.update_layout(title=dict(text=f"MACD Indicator — {ticker}", x=0, font=dict(size=15, color="#0F172A")))
    return _apply_clean_layout(fig, height=480)


def plot_adx(df: pd.DataFrame, ticker: str) -> go.Figure:
    """VIZ 4 — ADX Trend Strength and +DI / -DI."""
    fig = make_subplots(
        rows=2, cols=1, shared_xaxes=True,
        vertical_spacing=0.08,
        subplot_titles=["ADX — Trend Strength", "+DI / -DI — Trend Direction"],
    )

    fig.add_trace(go.Scatter(
        x=df["trade_date"], y=df["adx"],
        name="ADX", line=dict(color="#4F46E5", width=2.2),
        fill="tozeroy", fillcolor="rgba(79, 70, 229, 0.08)",
    ), row=1, col=1)
    fig.add_hline(y=25, line_dash="dash", line_color="#94A3B8", annotation_text="Trend Threshold (25)", row=1, col=1)
    fig.add_hline(y=50, line_dash="dash", line_color="#D97706", annotation_text="Strong Trend (50)", row=1, col=1)

    fig.add_trace(go.Scatter(
        x=df["trade_date"], y=df["di_plus"],
        name="+DI", line=dict(color="#10B981", width=1.8),
    ), row=2, col=1)
    fig.add_trace(go.Scatter(
        x=df["trade_date"], y=df["di_minus"],
        name="-DI", line=dict(color="#EF4444", width=1.8),
    ), row=2, col=1)

    fig.update_layout(title=dict(text=f"ADX & Directional Movement — {ticker}", x=0, font=dict(size=15, color="#0F172A")))
    return _apply_clean_layout(fig, height=480)


def plot_returns_distribution(df: pd.DataFrame, ticker: str) -> go.Figure:
    """VIZ 5 — Daily Returns Distribution and Cumulative Return."""
    returns = df["daily_return"].dropna()

    fig = make_subplots(
        rows=1, cols=2,
        subplot_titles=["Daily Return Distribution (%)", "Cumulative Return (%)"],
    )

    fig.add_trace(go.Histogram(
        x=returns, nbinsx=45, name="Daily Returns",
        marker=dict(color="#6366F1", line=dict(color="#FFFFFF", width=0.5)),
        opacity=0.85,
    ), row=1, col=1)

    if len(returns) > 2 and returns.std() > 0:
        mu, sigma = returns.mean(), returns.std()
        x_norm = np.linspace(returns.min(), returns.max(), 100)
        y_norm = (1 / (sigma * np.sqrt(2 * np.pi))) * np.exp(-0.5 * ((x_norm - mu) / sigma) ** 2)
        y_norm = y_norm * len(returns) * (returns.max() - returns.min()) / 45
        fig.add_trace(go.Scatter(
            x=x_norm, y=y_norm,
            name="Normal Curve", line=dict(color="#D97706", width=2),
        ), row=1, col=1)

    cum_returns = ((1 + returns / 100).cumprod() - 1) * 100
    fig.add_trace(go.Scatter(
        x=df.loc[cum_returns.index, "trade_date"],
        y=cum_returns,
        name="Cumulative Return (%)",
        line=dict(color="#0D9488", width=2),
        fill="tozeroy",
        fillcolor="rgba(13, 148, 136, 0.10)",
    ), row=1, col=2)
    fig.add_hline(y=0, line_dash="dot", line_color="#94A3B8", row=1, col=2)

    fig.update_layout(title=dict(text=f"Return Profile — {ticker}", x=0, font=dict(size=15, color="#0F172A")))
    return _apply_clean_layout(fig, height=400)


def plot_correlation_heatmap(dfs: dict) -> go.Figure:
    """VIZ 6 — Multi-Asset Return Correlation Matrix."""
    returns_dict = {}
    for ticker, df in dfs.items():
        if not df.empty and "daily_return" in df.columns:
            returns_dict[ticker] = df.set_index("trade_date")["daily_return"]

    if len(returns_dict) < 2:
        return None

    corr_df = pd.DataFrame(returns_dict).corr()
    fig = px.imshow(
        corr_df,
        text_auto=".2f",
        color_continuous_scale="RdBu_r",
        zmin=-1, zmax=1,
        aspect="auto",
    )
    fig.update_layout(title=dict(text="Multi-Asset Return Correlation", x=0, font=dict(size=15, color="#0F172A")))
    return _apply_clean_layout(fig, height=400)


# ─── Main Application ─────────────────────────────────────────────────────────

def main():
    if "timeframe" not in st.session_state:
        st.session_state["timeframe"] = "1Y"

    # ── Sidebar Navigation ───────────────────────────────────────────────────
    with st.sidebar:
        st.markdown("""
        <div class="brand-row">
            <div class="brand-icon">📈</div>
            <div class="brand-title">BigData Finance</div>
        </div>
        """, unsafe_allow_html=True)

        st.markdown('<div class="nav-label">Data Source</div>', unsafe_allow_html=True)
        data_source = st.radio(
            "Data Source",
            ["Yahoo Finance", "Hive (Cluster)"],
            index=0,
            horizontal=True,
            label_visibility="collapsed",
        )
        st.caption(f"Last updated: {datetime.now().strftime('%H:%M')}")

        st.markdown('<div class="nav-label">Tickers</div>', unsafe_allow_html=True)
        selected_tickers = st.multiselect(
            "Tickers",
            options=AVAILABLE_TICKERS,
            default=["AAPL", "MSFT", "TSLA"],
            max_selections=6,
            format_func=lambda t: TICKER_LABELS.get(t, t),
            label_visibility="collapsed",
        )
        if not selected_tickers:
            selected_tickers = ["AAPL"]

        primary_ticker = st.selectbox(
            "Primary Ticker",
            options=selected_tickers,
            index=0,
            format_func=lambda t: TICKER_LABELS.get(t, t),
        )

        st.markdown('<div class="nav-label">Timeframe</div>', unsafe_allow_html=True)
        tf_options = ["1M", "3M", "6M", "1Y", "5Y", "Custom"]
        tf_cols = st.columns(3)
        for idx, opt in enumerate(tf_options):
            with tf_cols[idx % 3]:
                btn_type = "primary" if st.session_state["timeframe"] == opt else "secondary"
                if st.button(opt, key=f"tf_{opt}", use_container_width=True, type=btn_type):
                    st.session_state["timeframe"] = opt
                    st.rerun()

        period_map = {
            "1M": 30,
            "3M": 90,
            "6M": 180,
            "1Y": 365,
            "5Y": 1825,
        }
        active_tf = st.session_state["timeframe"]
        if active_tf == "Custom":
            start_date = st.date_input("Start Date", datetime.today() - timedelta(days=365))
            end_date = st.date_input("End Date", datetime.today())
        else:
            days = period_map[active_tf]
            end_date = datetime.today().date()
            start_date = (datetime.today() - timedelta(days=days)).date()

        st.markdown('<div class="nav-label">Indicators</div>', unsafe_allow_html=True)
        show_ma = st.checkbox("Moving Averages (MA)", value=True)
        show_bb = st.checkbox("Bollinger Bands", value=True)
        show_returns = st.checkbox("Return Distribution", value=True)
        show_corr = st.checkbox("Multi-Asset Correlation", value=True)

        st.divider()
        if st.button("Refresh Data", type="primary", use_container_width=True):
            st.cache_data.clear()
            st.rerun()

    # ── Top Header ───────────────────────────────────────────────────────────
    st.markdown("""
    <div class="top-header-row">
        <h1 class="main-title">BigData Finance Dashboard</h1>
        <span class="status-pill">● Pipeline Active</span>
    </div>
    """, unsafe_allow_html=True)

    # ── Load Data ────────────────────────────────────────────────────────────
    start_str = str(start_date)
    end_str = str(end_date)

    with st.spinner(f"Loading market data for {', '.join(selected_tickers)}..."):
        all_dfs = {}
        for t in selected_tickers:
            df = load_data(t, start_str, end_str, data_source)
            if not df.empty:
                all_dfs[t] = df

    if primary_ticker not in all_dfs:
        st.error(f"Unable to load data for {primary_ticker}. Please check the ticker and timeframe.")
        return

    df_main = all_dfs[primary_ticker]
    last_row = df_main.iloc[-1]
    first_row = df_main.iloc[0]

    # ── KPI Metrics ──────────────────────────────────────────────────────────
    price_now = float(last_row["close_price"])
    daily_ret = float(last_row.get("daily_return", 0.0) or 0.0)
    perf = (price_now - float(first_row["close_price"])) / float(first_row["close_price"]) * 100
    rsi_val = last_row.get("rsi", np.nan)
    adx_val = last_row.get("adx", np.nan)
    vol_rel = last_row.get("relative_volume", np.nan)

    daily_cls = "sub-pos" if daily_ret >= 0 else "sub-neg"
    perf_cls = "sub-pos" if perf >= 0 else "sub-neg"

    if pd.notna(rsi_val):
        rsi_pos = min(max(float(rsi_val), 0.0), 100.0)
        if rsi_val < 30:
            rsi_txt, rsi_cls = "Oversold (< 30)", "sub-pos"
        elif rsi_val > 70:
            rsi_txt, rsi_cls = "Overbought (> 70)", "sub-neg"
        elif rsi_val < 42:
            rsi_txt, rsi_cls = "Neutral, near oversold", "sub-warn"
        else:
            rsi_txt, rsi_cls = "Neutral zone", "sub-muted"
        rsi_display = f"{rsi_val:.1f}"
    else:
        rsi_pos, rsi_txt, rsi_cls, rsi_display = 50.0, "Insufficient data", "sub-muted", "N/A"

    if pd.notna(adx_val):
        adx_display = f"{adx_val:.1f}"
        if adx_val > 50:
            adx_txt, adx_cls = "Very strong trend", "sub-pos"
        elif adx_val > 25:
            adx_txt, adx_cls = "Moderate trend", "sub-warn"
        else:
            adx_txt, adx_cls = "Weak trend", "sub-muted"
    else:
        adx_display, adx_txt, adx_cls = "N/A", "Insufficient data", "sub-muted"

    if pd.notna(vol_rel):
        vol_display = f"{vol_rel:.2f}x"
        vol_txt = "Above 20d average" if vol_rel >= 1.0 else "Below 20d average"
    else:
        vol_display, vol_txt = "N/A", "20d baseline unavailable"

    k1, k2, k3, k4, k5 = st.columns(5)
    with k1:
        st.markdown(f"""
        <div class="kpi-card">
            <div class="kpi-label">Current Price · {primary_ticker}</div>
            <div class="kpi-value">${price_now:,.2f}</div>
            <div class="kpi-sub {daily_cls}">{daily_ret:+.2f}% today</div>
        </div>
        """, unsafe_allow_html=True)
    with k2:
        st.markdown(f"""
        <div class="kpi-card">
            <div class="kpi-label">Performance · {active_tf}</div>
            <div class="kpi-value">{perf:+.1f}%</div>
            <div class="kpi-sub {perf_cls}">Selected timeframe</div>
        </div>
        """, unsafe_allow_html=True)
    with k3:
        st.markdown(f"""
        <div class="kpi-card">
            <div class="kpi-label">RSI (14)</div>
            <div class="kpi-value">{rsi_display}</div>
            <div>
                <div class="rsi-bar-wrap"><div class="rsi-marker" style="left:{rsi_pos:.1f}%;"></div></div>
                <div class="kpi-sub {rsi_cls}">{rsi_txt}</div>
            </div>
        </div>
        """, unsafe_allow_html=True)
    with k4:
        st.markdown(f"""
        <div class="kpi-card">
            <div class="kpi-label">ADX (14)</div>
            <div class="kpi-value">{adx_display}</div>
            <div class="kpi-sub {adx_cls}">{adx_txt}</div>
        </div>
        """, unsafe_allow_html=True)
    with k5:
        st.markdown(f"""
        <div class="kpi-card">
            <div class="kpi-label">Relative Volume</div>
            <div class="kpi-value">{vol_display}</div>
            <div class="kpi-sub sub-muted">{vol_txt}</div>
        </div>
        """, unsafe_allow_html=True)

    # ── Signals Bar ──────────────────────────────────────────────────────────
    sig_ma = str(last_row.get("signal_ma_cross", "NEUTRAL"))
    sig_rsi = str(last_row.get("signal_rsi", "NEUTRAL"))
    sig_macd = str(last_row.get("signal_macd", "NEUTRAL"))

    def _sig_class(val: str) -> str:
        if val in ("BULLISH", "OVERSOLD"):
            return "sig-bull"
        if val in ("BEARISH", "OVERBOUGHT"):
            return "sig-bear"
        return "sig-neut"

    bull_count = sum([sig_ma == "BULLISH", sig_rsi == "OVERSOLD", sig_macd == "BULLISH"])
    bear_count = sum([sig_ma == "BEARISH", sig_rsi == "OVERBOUGHT", sig_macd == "BEARISH"])
    if bear_count > bull_count:
        overall_text = f"Overall Score: Bearish Bias ({bear_count}/3)"
    elif bull_count > bear_count:
        overall_text = f"Overall Score: Bullish Bias ({bull_count}/3)"
    else:
        overall_text = "Overall Score: Neutral Bias"

    st.markdown(f"""
    <div class="signals-bar">
        <div class="signals-left">
            <span class="signals-title">Current Signals</span>
            <span class="sig-pill {_sig_class(sig_ma)}">MA Cross: {sig_ma.title()}</span>
            <span class="sig-pill {_sig_class(sig_rsi)}">RSI: {sig_rsi.title()}</span>
            <span class="sig-pill {_sig_class(sig_macd)}">MACD: {sig_macd.title()}</span>
        </div>
        <span class="score-pill">{overall_text}</span>
    </div>
    """, unsafe_allow_html=True)

    # ── Main Visualization Tabs ──────────────────────────────────────────────
    tab1, tab2, tab3, tab4, tab5, tab6 = st.tabs([
        "Price & MA",
        "RSI & Stochastic",
        "MACD",
        "ADX & Trend",
        "Comparison",
        "Advanced Analysis",
    ])

    with tab1:
        c_title, c_mode = st.columns([4, 1])
        with c_mode:
            chart_style = st.radio(
                "Chart Style",
                ["Line", "Candlestick"],
                horizontal=True,
                label_visibility="collapsed",
            )
        fig = plot_price_ma(df_main, primary_ticker, chart_style=chart_style, show_ma=show_ma, show_bb=show_bb)
        st.plotly_chart(fig, use_container_width=True)

        ma_rows = []
        for label, col_name in [
            ("MA 5", "ma_5"), ("MA 10", "ma_10"), ("MA 20", "ma_20"),
            ("MA 50", "ma_50"), ("MA 200", "ma_200"),
            ("Bollinger Upper", "bb_upper"), ("Bollinger Lower", "bb_lower"),
        ]:
            val = last_row.get(col_name, np.nan)
            val_str = f"${val:,.2f}" if pd.notna(val) else "N/A"
            if pd.notna(val) and "MA" in label:
                diff = price_now - float(val)
                arrow = "▲" if diff >= 0 else "▼"
                vs_str = f"{arrow} ${abs(diff):,.2f}"
            else:
                vs_str = "—"
            ma_rows.append({"Indicator": label, "Value": val_str, "vs. Price": vs_str})

        st.dataframe(pd.DataFrame(ma_rows), use_container_width=True, hide_index=True)

    with tab2:
        fig = plot_rsi_stochastic(df_main, primary_ticker)
        st.plotly_chart(fig, use_container_width=True)

        col_a, col_b = st.columns(2)
        with col_a:
            st.info(f"""
            **Current RSI: {rsi_display}**
            - **< 30**: Oversold zone → Potential buy signal
            - **> 70**: Overbought zone → Potential sell signal
            - **30–70**: Neutral momentum zone
            """)
        with col_b:
            stoch_k = last_row.get("stoch_k", np.nan)
            stoch_str = f"{stoch_k:.1f}" if pd.notna(stoch_k) else "N/A"
            st.info(f"""
            **Current Stochastic %K: {stoch_str}**
            - **< 20**: Oversold
            - **> 80**: Overbought
            - **%K / %D Crossover**: Reversal signal
            """)

    with tab3:
        fig = plot_macd(df_main, primary_ticker)
        st.plotly_chart(fig, use_container_width=True)

        macd_val = last_row.get("macd_line", np.nan)
        macd_sig = last_row.get("macd_signal", np.nan)
        macd_hist = last_row.get("macd_histogram", np.nan)
        if pd.notna(macd_hist):
            bias_msg = (
                "Bullish momentum (positive histogram)" if macd_hist > 0
                else "Bearish momentum (negative histogram)" if macd_hist < 0
                else "Neutral momentum"
            )
            st.info(f"**MACD:** Line={macd_val:.4f} | Signal={macd_sig:.4f} | Histogram={macd_hist:.4f} — {bias_msg}")

    with tab4:
        fig = plot_adx(df_main, primary_ticker)
        st.plotly_chart(fig, use_container_width=True)

        di_plus = last_row.get("di_plus", np.nan)
        di_minus = last_row.get("di_minus", np.nan)
        if pd.notna(adx_val) and pd.notna(di_plus) and pd.notna(di_minus):
            direction = "Bullish (+DI > -DI)" if di_plus > di_minus else "Bearish (-DI > +DI)"
            st.success(f"**ADX = {adx_val:.1f}** ({adx_txt}) · **Direction:** +DI={di_plus:.1f} vs -DI={di_minus:.1f} → {direction}")

    with tab5:
        if len(all_dfs) > 1:
            fig_comp = go.Figure()
            for t, df_t in all_dfs.items():
                if not df_t.empty:
                    norm = df_t["close_price"] / df_t["close_price"].iloc[0] * 100
                    fig_comp.add_trace(go.Scatter(
                        x=df_t["trade_date"], y=norm,
                        name=t, mode="lines", line=dict(width=2),
                    ))
            fig_comp.add_hline(y=100, line_dash="dot", line_color="#94A3B8")
            fig_comp.update_layout(
                title=dict(text="Normalized Performance Comparison (Base 100)", x=0, font=dict(size=15, color="#0F172A")),
                yaxis_title="Indexed Performance (Base 100)",
            )
            st.plotly_chart(_apply_clean_layout(fig_comp, height=440), use_container_width=True)
        else:
            st.info("Select at least 2 tickers in the sidebar to compare their normalized performance.")

    with tab6:
        col_ret, col_corr = st.columns(2)
        with col_ret:
            if show_returns:
                fig = plot_returns_distribution(df_main, primary_ticker)
                st.plotly_chart(fig, use_container_width=True)

        with col_corr:
            if show_corr and len(all_dfs) >= 2:
                fig = plot_correlation_heatmap(all_dfs)
                if fig:
                    st.plotly_chart(fig, use_container_width=True)
            elif len(all_dfs) < 2:
                st.info("Select at least 2 tickers in the sidebar to view the correlation matrix.")

    # ── Raw Data & CSV Export ─────────────────────────────────────────────────
    with st.expander("Raw Data & CSV Export"):
        cols_to_show = [
            "trade_date", "open_price", "high_price", "low_price",
            "close_price", "volume", "rsi", "macd_line", "adx",
            "ma_20", "bb_upper", "bb_lower", "daily_return",
        ]
        available = [c for c in cols_to_show if c in df_main.columns]
        st.dataframe(
            df_main[available].sort_values("trade_date", ascending=False).head(100),
            use_container_width=True,
            hide_index=True,
        )
        st.download_button(
            "Download CSV",
            df_main[available].to_csv(index=False).encode("utf-8"),
            file_name=f"{primary_ticker}_indicators.csv",
            mime="text/csv",
        )


if __name__ == "__main__":
    main()
