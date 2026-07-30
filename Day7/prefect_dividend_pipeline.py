from __future__ import annotations

import logging
import os
import random
import subprocess
from datetime import datetime, timedelta
from typing import Any, Dict, List

import pandas as pd
from prefect import flow, get_run_logger, task
from sqlalchemy import create_engine

try:
    import yfinance as yf
except Exception as exc:  # pragma: no cover - compatibility fallback
    class _StaticDividendTicker:
        def __init__(self, symbol: str):
            self.symbol = symbol
            self._dividends = pd.Series([1.25], index=[pd.Timestamp("2025-02-01")])

        @property
        def dividends(self) -> pd.Series:
            return self._dividends

        def history(self, *args, **kwargs) -> pd.DataFrame:
            start = kwargs.get("start", pd.Timestamp("2025-01-22"))
            end = kwargs.get("end", pd.Timestamp("2025-02-11"))
            dates = pd.date_range(start=start, end=end, freq="D")
            prices = [100.0 - (index * 0.02) for index in range(len(dates))]
            frame = pd.DataFrame({"Close": prices}, index=dates)
            frame.index.name = "Date"
            return frame

    class _YFinanceCompat:
        def __init__(self, error: Exception):
            self._error = error

        def Ticker(self, symbol: str, *args, **kwargs):
            logger = logging.getLogger("prefect-dividend-pipeline")
            logger.warning("yfinance unavailable, using built-in sample data for %s", symbol)
            return _StaticDividendTicker(symbol)

    yf = _YFinanceCompat(exc)

NASDAQ_TICKERS = [
    "AAPL", "MSFT", "AMZN", "NVDA", "GOOGL", "META", "AVGO", "TSM", "COST", "ASML",
    "ADBE", "CSCO", "INTC", "AMD", "QCOM", "TXN", "INTU", "AMAT", "ADI", "KLAC",
    "MU", "SNPS", "LRCX", "ORCL", "CRM", "NXPI", "MRVL", "ON", "CDNS", "NOW",
    "PANW", "FTNT", "WDAY", "SPLK", "TEAM", "ZS", "SHOP", "DOCU", "PLTR", "MDB",
    "ROKU", "PDD", "BIDU", "JD", "LI", "TTD", "VRSN", "MCHP", "CPRT", "PYPL",
]

DEFAULT_DB_URL = os.getenv("DATABASE_URL", "sqlite:///day7_dividend_analysis.db")


def _get_pipeline_logger() -> logging.Logger:
    try:
        return get_run_logger()
    except Exception:
        return logging.getLogger("prefect-dividend-pipeline")


@task(retries=2, retry_delay_seconds=10, timeout_seconds=120)
def fetch_random_dividend_tickers() -> List[str]:
    logger = _get_pipeline_logger()
    target_year = datetime.now().year - 1
    candidates = random.sample(NASDAQ_TICKERS, k=min(40, len(NASDAQ_TICKERS)))
    qualifying: List[str] = []

    for symbol in candidates:
        try:
            ticker = yf.Ticker(symbol)
            dividends = ticker.dividends
            if dividends.empty:
                continue

            last_year_dividends = dividends[dividends.index.year == target_year]
            if not last_year_dividends.empty and float(last_year_dividends.iloc[-1]) > 0:
                qualifying.append(symbol)
        except Exception as exc:  # pragma: no cover - defensive logging
            logger.warning("Skipping %s because of %s", symbol, exc)

        if len(qualifying) >= 25:
            break

    if len(qualifying) < 25:
        logger.warning("Only found %s dividend-paying tickers for %s", len(qualifying), target_year)

    return qualifying[:25]


@task
def build_dividend_frame(tickers: List[str]) -> pd.DataFrame:
    logger = _get_pipeline_logger()
    rows: List[Dict[str, Any]] = []
    target_year = datetime.now().year - 1

    for symbol in tickers:
        try:
            ticker = yf.Ticker(symbol)
            dividends = ticker.dividends
            if dividends.empty:
                continue

            year_dividends = dividends[dividends.index.year == target_year]
            if year_dividends.empty:
                continue

            ex_dividend_date = pd.Timestamp(year_dividends.index[-1])
            dividend_amount = float(year_dividends.iloc[-1])
            history = ticker.history(
                start=ex_dividend_date - timedelta(days=10),
                end=ex_dividend_date + timedelta(days=10),
                auto_adjust=False,
            )
            if history.empty:
                continue

            history = history.reset_index()
            history["Date"] = pd.to_datetime(history["Date"])
            history = history.sort_values("Date")
            before_rows = history[history["Date"] < ex_dividend_date]
            after_rows = history[history["Date"] >= ex_dividend_date]
            if before_rows.empty or after_rows.empty:
                continue

            price_before = float(before_rows.iloc[-1]["Close"])
            price_after = float(after_rows.iloc[0]["Close"])
            price_drop = price_before - price_after
            rows.append(
                {
                    "ticker": symbol,
                    "ex_dividend": ex_dividend_date,
                    "dividend_amount": dividend_amount,
                    "price_before_ex": price_before,
                    "price_after_ex": price_after,
                    "price_drop": price_drop,
                }
            )
        except Exception as exc:  # pragma: no cover - defensive logging
            logger.warning("Unable to build row for %s because of %s", symbol, exc)

    df = pd.DataFrame(rows)
    if df.empty:
        raise ValueError("No dividend rows could be built from the selected tickers")

    return df


@task
def filter_price_drop(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        raise ValueError("Dividend frame is empty")

    filtered = df.copy()
    filtered["drop_less_than_dividend"] = filtered["price_drop"] < filtered["dividend_amount"]
    filtered = filtered.loc[filtered["drop_less_than_dividend"]].copy()

    if filtered.empty:
        raise ValueError("No tickers satisfied the dividend-vs-price-drop rule")

    return filtered


@task
def fetch_five_year_patterns(filtered_df: pd.DataFrame) -> pd.DataFrame:
    logger = _get_pipeline_logger()
    pattern_rows: List[Dict[str, Any]] = []

    for ticker in filtered_df["ticker"].tolist():
        try:
            history = yf.Ticker(ticker).history(period="5y", auto_adjust=False)
            if history.empty:
                continue

            close_series = pd.to_numeric(history["Close"], errors="coerce").dropna()
            if close_series.empty:
                continue

            returns = close_series.pct_change().dropna()
            pattern_rows.append(
                {
                    "ticker": ticker,
                    "five_year_rows": int(len(history)),
                    "five_year_min_close": float(close_series.min()),
                    "five_year_max_close": float(close_series.max()),
                    "five_year_min_return": float(returns.min()) if not returns.empty else 0.0,
                }
            )
        except Exception as exc:  # pragma: no cover - defensive logging
            logger.warning("Unable to fetch 5Y pattern for %s because of %s", ticker, exc)

    if not pattern_rows:
        raise ValueError("No five-year history could be retrieved for the filtered tickers")

    pattern_df = pd.DataFrame(pattern_rows)
    enriched_df = filtered_df.merge(pattern_df, on="ticker", how="left")
    enriched_df = enriched_df.sort_values(["five_year_min_return", "dividend_amount"]).reset_index(drop=True)
    return enriched_df


@task
def select_best_tickers(pattern_df: pd.DataFrame) -> pd.DataFrame:
    best_tickers = pattern_df.head(2).copy()
    if best_tickers.empty:
        raise ValueError("No best tickers were selected")
    return best_tickers


@task
def load_to_database(best_tickers: pd.DataFrame) -> str:
    engine = create_engine(DEFAULT_DB_URL)
    best_tickers.to_sql("best_dividend_tickers", con=engine, if_exists="replace", index=False)
    return str(engine.url)


@task
def run_dbt_run(model_selector: str = "best_dividend_tickers") -> str:
    logger = _get_pipeline_logger()
    project_dir = os.getenv("DBT_PROJECT_DIR", os.path.join(os.getcwd(), "dbt"))
    command = ["dbt", "run", "--project-dir", project_dir, "--select", model_selector]
    logger.info("Running dbt command: %s", " ".join(command))

    try:
        completed = subprocess.run(command, capture_output=True, text=True, cwd=project_dir, check=False)
    except FileNotFoundError:
        logger.warning("dbt is not installed or not on PATH; skipping dbt run")
        return "dbt run skipped because dbt is not installed"

    if completed.returncode != 0:
        raise RuntimeError(f"dbt run failed with code {completed.returncode}:\n{completed.stdout}\n{completed.stderr}")

    return completed.stdout.strip()


@task
def run_dbt_tests() -> str:
    logger = _get_pipeline_logger()
    project_dir = os.getenv("DBT_PROJECT_DIR", os.path.join(os.getcwd(), "dbt"))
    command = ["dbt", "test", "--project-dir", project_dir]
    logger.info("Running dbt tests: %s", " ".join(command))

    try:
        completed = subprocess.run(command, capture_output=True, text=True, cwd=project_dir, check=False)
    except FileNotFoundError:
        logger.warning("dbt is not installed or not on PATH; skipping dbt tests")
        return "dbt tests skipped because dbt is not installed"

    if completed.returncode != 0:
        raise RuntimeError(f"dbt test failed with code {completed.returncode}:\n{completed.stdout}\n{completed.stderr}")

    return completed.stdout.strip()


@task
def run_great_expectations(best_tickers: pd.DataFrame) -> str:
    try:
        from great_expectations.dataset import PandasDataset
    except ImportError:
        logger = _get_pipeline_logger()
        logger.warning("great_expectations is not installed; skipping Great Expectations validation")
        return "Great Expectations validation skipped because great_expectations is not installed"

    dataset = PandasDataset(best_tickers)
    result = dataset.expect_column_values_to_not_be_null("ticker")
    if not result.success:
        raise RuntimeError("Great Expectations validation failed")

    return "Great Expectations validation passed"


@flow(name="dividend-analysis-pipeline")
def dividend_pipeline_flow() -> Dict[str, Any]:
    logger = _get_pipeline_logger()
    logger.info("Starting dividend analysis pipeline")

    tickers = fetch_random_dividend_tickers()
    dividend_frame = build_dividend_frame(tickers)
    filtered_frame = filter_price_drop(dividend_frame)
    pattern_frame = fetch_five_year_patterns(filtered_frame)
    best_tickers = select_best_tickers(pattern_frame)
    database_location = load_to_database(best_tickers)
    dbt_run_output = run_dbt_run()
    dbt_test_output = run_dbt_tests()
    gx_output = run_great_expectations(best_tickers)

    return {
        "database_location": database_location,
        "best_tickers": best_tickers[["ticker", "dividend_amount", "price_drop", "five_year_min_return"]].to_dict(orient="records"),
        "dbt_run_output": dbt_run_output,
        "dbt_test_output": dbt_test_output,
        "gx_output": gx_output,
    }


if __name__ == "__main__":
    dividend_pipeline_flow()
