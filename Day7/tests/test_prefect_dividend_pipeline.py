from __future__ import annotations

import os
import sys
import types
from datetime import datetime
from subprocess import CompletedProcess

import pandas as pd

import prefect_dividend_pipeline as pipeline


class FakeTicker:
    def __init__(self, symbol: str):
        self.symbol = symbol

    @property
    def dividends(self) -> pd.Series:
        target_year = datetime.now().year - 1
        return pd.Series([1.25], index=[pd.Timestamp(f"{target_year}-02-01")])

    def history(self, *args, **kwargs) -> pd.DataFrame:
        start = kwargs.get("start", pd.Timestamp("2024-01-01"))
        end = kwargs.get("end", pd.Timestamp("2024-01-05"))
        dates = pd.date_range(start=start, end=end, freq="D")
        prices = [100.0, 98.5, 97.0, 96.5, 95.5]
        if len(dates) > len(prices):
            prices = prices + [95.0] * (len(dates) - len(prices))
        frame = pd.DataFrame({"Close": prices[: len(dates)]}, index=dates)
        frame.index.name = "Date"
        return frame


def test_fetch_random_dividend_tickers_returns_symbols(monkeypatch):
    monkeypatch.setattr(pipeline.random, "sample", lambda seq, k: ["AAPL", "MSFT"])
    monkeypatch.setattr(pipeline.yf, "Ticker", lambda symbol: FakeTicker(symbol))

    result = pipeline.fetch_random_dividend_tickers.fn()

    assert result == ["AAPL", "MSFT"]


def test_filter_price_drop_keeps_only_matching_rows():
    frame = pd.DataFrame(
        [
            {"ticker": "AAPL", "dividend_amount": 1.5, "price_drop": 1.0},
            {"ticker": "MSFT", "dividend_amount": 1.0, "price_drop": 2.0},
        ]
    )

    result = pipeline.filter_price_drop.fn(frame)

    assert list(result["ticker"]) == ["AAPL"]


def test_filter_price_drop_raises_when_no_rows_match():
    frame = pd.DataFrame([{"ticker": "AAPL", "dividend_amount": 1.0, "price_drop": 2.0}])

    try:
        pipeline.filter_price_drop.fn(frame)
    except ValueError as exc:
        assert "No tickers satisfied" in str(exc)
    else:
        raise AssertionError("Expected ValueError")


def test_select_best_tickers_returns_top_two_rows():
    frame = pd.DataFrame(
        [
            {"ticker": "AAPL", "dividend_amount": 1.0, "price_drop": 0.8, "five_year_min_return": -0.01},
            {"ticker": "MSFT", "dividend_amount": 1.2, "price_drop": 0.7, "five_year_min_return": -0.02},
            {"ticker": "NVDA", "dividend_amount": 1.4, "price_drop": 0.6, "five_year_min_return": -0.03},
        ]
    )

    result = pipeline.select_best_tickers.fn(frame)

    assert list(result["ticker"]) == ["AAPL", "MSFT"]


def test_build_dividend_frame_returns_expected_columns(monkeypatch):
    monkeypatch.setattr(pipeline.yf, "Ticker", lambda symbol: FakeTicker(symbol))

    result = pipeline.build_dividend_frame.fn(["AAPL"])

    assert {"ticker", "ex_dividend", "dividend_amount", "price_drop"}.issubset(set(result.columns))
    assert result.iloc[0]["ticker"] == "AAPL"


def test_fetch_five_year_patterns_enriches_filtered_frame(monkeypatch):
    monkeypatch.setattr(pipeline.yf, "Ticker", lambda symbol: FakeTicker(symbol))
    frame = pd.DataFrame([{"ticker": "AAPL", "dividend_amount": 1.25, "price_drop": 0.5}])

    result = pipeline.fetch_five_year_patterns.fn(frame)

    assert "five_year_min_close" in result.columns
    assert result.iloc[0]["ticker"] == "AAPL"


def test_load_to_database_creates_sqlite_table(tmp_path):
    db_path = tmp_path / "test.db"
    pipeline.DEFAULT_DB_URL = f"sqlite:///{db_path}"
    frame = pd.DataFrame([{"ticker": "AAPL", "dividend_amount": 1.25}])

    result = pipeline.load_to_database.fn(frame)

    assert str(db_path) in result
    assert os.path.exists(db_path)


def test_run_dbt_run_and_tests(monkeypatch):
    completed = CompletedProcess(args=["dbt"], returncode=0, stdout="ok", stderr="")
    monkeypatch.setattr(pipeline.subprocess, "run", lambda *args, **kwargs: completed)
    monkeypatch.setenv("DBT_PROJECT_DIR", "/tmp/dbt")

    run_output = pipeline.run_dbt_run.fn("my_model")
    test_output = pipeline.run_dbt_tests.fn()

    assert run_output == "ok"
    assert test_output == "ok"


def test_run_great_expectations_passes(monkeypatch):
    fake_module = types.ModuleType("great_expectations")
    fake_dataset_module = types.ModuleType("great_expectations.dataset")

    class FakeDataset:
        def __init__(self, df):
            self.df = df

        def expect_column_values_to_not_be_null(self, column):
            return types.SimpleNamespace(success=True)

    fake_dataset_module.PandasDataset = FakeDataset
    fake_module.dataset = fake_dataset_module
    monkeypatch.setitem(sys.modules, "great_expectations", fake_module)
    monkeypatch.setitem(sys.modules, "great_expectations.dataset", fake_dataset_module)

    result = pipeline.run_great_expectations.fn(pd.DataFrame([{"ticker": "AAPL"}]))

    assert result == "Great Expectations validation passed"


def test_run_great_expectations_fails_when_expectation_fails(monkeypatch):
    fake_module = types.ModuleType("great_expectations")
    fake_dataset_module = types.ModuleType("great_expectations.dataset")

    class FakeDataset:
        def __init__(self, df):
            self.df = df

        def expect_column_values_to_not_be_null(self, column):
            return types.SimpleNamespace(success=False)

    fake_dataset_module.PandasDataset = FakeDataset
    fake_module.dataset = fake_dataset_module
    monkeypatch.setitem(sys.modules, "great_expectations", fake_module)
    monkeypatch.setitem(sys.modules, "great_expectations.dataset", fake_dataset_module)

    try:
        pipeline.run_great_expectations.fn(pd.DataFrame([{"ticker": "AAPL"}]))
    except RuntimeError as exc:
        assert "Great Expectations validation failed" in str(exc)
    else:
        raise AssertionError("Expected RuntimeError")


def test_dividend_pipeline_flow_returns_summary(monkeypatch):
    monkeypatch.setattr(pipeline, "fetch_random_dividend_tickers", lambda: ["AAPL"])
    monkeypatch.setattr(pipeline, "build_dividend_frame", lambda tickers: pd.DataFrame([{"ticker": "AAPL", "dividend_amount": 1.25, "price_drop": 0.5, "five_year_min_return": -0.01}]))
    monkeypatch.setattr(pipeline, "filter_price_drop", lambda df: df)
    monkeypatch.setattr(pipeline, "fetch_five_year_patterns", lambda df: df)
    monkeypatch.setattr(pipeline, "select_best_tickers", lambda df: df)
    monkeypatch.setattr(pipeline, "load_to_database", lambda df: "sqlite://")
    monkeypatch.setattr(pipeline, "run_dbt_run", lambda model_selector="best_dividend_tickers": "dbt-run-ok")
    monkeypatch.setattr(pipeline, "run_dbt_tests", lambda: "dbt-test-ok")
    monkeypatch.setattr(pipeline, "run_great_expectations", lambda df: "gx-ok")

    result = pipeline.dividend_pipeline_flow.fn()

    assert result["database_location"] == "sqlite://"
    assert result["gx_output"] == "gx-ok"
