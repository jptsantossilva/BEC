"""Causal calculations for daily Bitcoin cycle observations."""

import math
from datetime import datetime

import numpy as np
import pandas as pd


def _daily_values(values: pd.Series) -> pd.Series:
    """Return one value per UTC date, keeping the last supplied revision."""
    index = pd.to_datetime(values.index, utc=True, errors="coerce").normalize()
    daily = pd.Series(pd.to_numeric(values, errors="coerce").array, index=index)
    daily = daily.loc[~daily.index.isna() & ~daily.index.duplicated(keep="last")]
    return daily.astype(float).sort_index().replace([np.inf, -np.inf], np.nan)


def price_to_sma_200w(daily_close: pd.Series, *, as_of: datetime) -> pd.Series:
    """Divide each closed UTC day's price by the latest 200 Sunday closes."""
    today = pd.to_datetime(as_of, utc=True).normalize()
    prices = _daily_values(daily_close)
    prices = prices.loc[prices.index < today].where(lambda price: price > 0)
    if prices.empty:
        return prices.rename("price_to_sma_200w")

    sundays = pd.date_range(prices.index[0], prices.index[-1], freq="W-SUN")
    sunday_closes = prices.reindex(sundays)
    weekly_sma = sunday_closes.rolling(200, min_periods=200).mean()
    # Reindexing fills between Sundays while preserving a missing weekly SMA.
    daily_sma = weekly_sma.reindex(prices.index, method="ffill")
    return (prices / daily_sma).rename("price_to_sma_200w")


def historical_percentile(
    values: pd.Series, *, lookback_years: int = 4, minimum_coverage: float = 0.8
) -> pd.Series:
    """Score each value against prior UTC dates, giving ties half weight."""
    if lookback_years < 1:
        raise ValueError("Lookback must be at least one year.")
    if not 0 < minimum_coverage <= 1:
        raise ValueError("Minimum coverage must be within (0, 1].")

    daily = _daily_values(values)
    observed = daily.dropna()
    dates = observed.index
    window_start = dates - pd.DateOffset(years=lookback_years)
    first_positions = dates.searchsorted(window_start)
    required_counts = np.ceil((dates - window_start).days * minimum_coverage)
    samples = observed.to_numpy()
    scores = np.full(len(observed), np.nan)

    for position, (first, required) in enumerate(zip(first_positions, required_counts)):
        if position - first < required:
            continue
        history = samples[first:position]
        current = samples[position]
        rank = np.count_nonzero(history < current)
        ties = np.count_nonzero(history == current)
        scores[position] = 100 * (rank + 0.5 * ties) / len(history)

    return pd.Series(scores, index=dates, name="risk_score").reindex(daily.index)


def threshold_risk(
    values: pd.Series, *, bottom: float, neutral: float, top: float
) -> pd.Series:
    """Interpolate linearly through scores 20, 50 and 80, then clip to 0–100."""
    if not all(map(math.isfinite, (bottom, neutral, top))) or not bottom < neutral < top:
        raise ValueError("Thresholds must be finite and ordered bottom < neutral < top.")

    daily = _daily_values(values)
    below_neutral = 50 + 30 * (daily - neutral) / (neutral - bottom)
    above_neutral = 50 + 30 * (daily - neutral) / (top - neutral)
    score = below_neutral.where(daily <= neutral, above_neutral)
    return score.clip(0, 100).rename("risk_score")
