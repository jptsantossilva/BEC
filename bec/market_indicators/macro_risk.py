"""Experimental, daily BEC macro index. No trading or data access."""

import numpy as np
import pandas as pd

from bec.market_indicators.cycle import historical_percentile


COMPONENTS = {
    "mvrv": "MVRV Ratio",
    "mvrv_z": "MVRV Z-Score",
    "puell_multiple": "Puell Multiple",
    "mctc": "MCTC",
    "rhodl_ratio": "RHODL Ratio",
    "lth_sopr": "LTH-SOPR · 7-day SMA",
    "percent_supply_in_profit": "Supply in Profit",
    "terminal_price_ratio": "Terminal Price Ratio",
}
DEFAULT_COMPONENTS = tuple(key for key in COMPONENTS if key not in {"rhodl_ratio", "lth_sopr"})

ZONES = (
    (0.0, "Extreme Undervaluation", "#047857"),
    (0.1, "Strong Undervaluation", "#10a474"),
    (0.2, "Undervaluation", "#6dd8aa"),
    (0.3, "Neutral", None),
    (0.7, "Overvaluation", "#ffae91"),
    (0.8, "Strong Overvaluation", "#ef5252"),
    (0.9, "Extreme Overvaluation", "#b81540"),
)


def risk_label(score: float) -> str:
    if not 0 <= score <= 1:
        return "Unavailable"
    return next(label for floor, label, _ in reversed(ZONES) if score >= floor)


def component_ranks(history: pd.DataFrame) -> pd.DataFrame:
    ranks = history[[f"{name}_percentile" for name in COMPONENTS]].copy()
    ranks.columns = list(COMPONENTS)
    return ranks.where(ranks.ge(0) & ranks.le(100) & np.isfinite(history[list(COMPONENTS)]))


def macro_score(history: pd.DataFrame, selected=DEFAULT_COMPONENTS) -> pd.Series:
    """Require every selected reading on each date. Divide only after summing."""
    if not selected:
        return pd.Series(np.nan, index=history.index)
    ranks = component_ranks(history)[list(selected)]
    return ranks.sum(axis=1, min_count=len(selected)) / (100 * len(selected))


def add_macro_metrics(history: pd.DataFrame) -> pd.DataFrame:
    """Add ratios and ranks to a daily UTC frame, before applying display filters."""
    for name, numerator, denominator in (
        ("mctc", "market_cap", "thermo_cap"),
        ("terminal_price_ratio", "price", "terminal_price"),
    ):
        ratio = history[numerator] / history[denominator].where(history[denominator] > 0)
        history[name] = ratio.where(np.isfinite(ratio) & ratio.gt(0))
    for name in COMPONENTS:
        if f"{name}_percentile" not in history:
            history[f"{name}_percentile"] = historical_percentile(history[name])
    history["macro_risk"] = macro_score(history)
    return history
