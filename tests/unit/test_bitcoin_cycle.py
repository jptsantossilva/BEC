import numpy as np
import pandas as pd
import pytest

from bec.market_indicators.cycle import (
    historical_percentile,
    price_to_sma_200w,
    threshold_risk,
)


def test_price_to_sma_uses_closed_sundays_and_has_no_lookahead():
    dates = pd.date_range("2020-01-05", periods=200 * 7 + 7, tz="UTC")
    prices = pd.Series(40.0, index=dates)
    prices.loc[dates.dayofweek == 6] = 10.0
    sunday = dates[199 * 7]
    prices.loc[sunday] = 210.0
    prices.loc[sunday + pd.Timedelta(weeks=1)] = 410.0

    result = price_to_sma_200w(prices, as_of=dates[-1])
    assert result.loc[: sunday - pd.Timedelta(days=1)].isna().all()
    assert result.loc[sunday] == pytest.approx(210 / 11)
    assert result.loc[sunday + pd.Timedelta(days=1)] == pytest.approx(40 / 11)
    assert result.loc[sunday + pd.Timedelta(weeks=1)] == pytest.approx(410 / 13)

    before_close = price_to_sma_200w(prices, as_of=sunday + pd.Timedelta(hours=23))
    assert sunday not in before_close.index
    pd.testing.assert_series_equal(before_close, result.reindex(before_close.index))


def test_price_to_sma_keeps_gaps_until_200_consecutive_closes_exist():
    dates = pd.date_range("2020-01-05", periods=403 * 7, tz="UTC")
    prices = pd.Series(10.0, index=dates)
    missing = dates[201 * 7]
    prices = prices.drop(missing)

    result = price_to_sma_200w(prices, as_of=dates[-1])

    assert result.loc[missing - pd.Timedelta(days=1)] == 1
    assert pd.isna(result.loc[missing + pd.Timedelta(days=1)])
    assert pd.isna(result.loc[missing + pd.Timedelta(weeks=200, days=-1)])
    assert result.loc[missing + pd.Timedelta(weeks=200)] == 1
    monday = missing + pd.Timedelta(days=1)
    truncated = price_to_sma_200w(
        prices.loc[:monday], as_of=monday + pd.Timedelta(days=1)
    )
    pd.testing.assert_series_equal(truncated, result.loc[:monday])


def test_price_to_sma_with_empty_cache():
    assert price_to_sma_200w(pd.Series(dtype=float), as_of=pd.Timestamp("2026-01-01")).empty


def test_percentile_excludes_current_future_and_out_of_window_values():
    dates = pd.date_range("2019-12-31", "2021-01-03", tz="UTC")
    values = pd.Series(10.0, index=dates)
    values.iloc[0] = 1000
    values.iloc[-2:] = [0, 100]
    scores = historical_percentile(values, lookback_years=1, minimum_coverage=1)

    assert scores.iloc[:366].isna().all()
    assert scores.loc["2020-12-31"] == pytest.approx(50 * 365 / 366)
    assert scores.iloc[-3:].tolist() == [50, 0, 100]
    pd.testing.assert_series_equal(
        scores.iloc[:-1],
        historical_percentile(values.iloc[:-1], lookback_years=1, minimum_coverage=1),
    )


def test_percentile_requires_valid_daily_coverage():
    dates = pd.date_range("2024-01-01", "2025-01-04", tz="UTC")
    values = pd.Series(10.0, index=dates)
    values.iloc[-4] = np.inf
    values.iloc[-3] = np.nan

    strict = historical_percentile(values, lookback_years=1, minimum_coverage=1)
    relaxed = historical_percentile(values, lookback_years=1)

    assert strict.isna().all()
    assert relaxed.iloc[-4:-2].isna().all()
    assert relaxed.iloc[-2:].tolist() == [50, 50]


def test_threshold_risk_maps_anchors_and_clips():
    values = pd.Series(
        [-10, 1, 1.5, 2, 3, 4, 10, np.inf],
        index=pd.date_range("2026-01-01", periods=8),
    )

    scores = threshold_risk(values, bottom=1, neutral=2, top=4)

    assert scores.iloc[:-1].tolist() == [0, 20, 35, 50, 65, 80, 100]
    assert pd.isna(scores.iloc[-1])
    with pytest.raises(ValueError, match="ordered"):
        threshold_risk(values, bottom=1, neutral=1, top=4)
