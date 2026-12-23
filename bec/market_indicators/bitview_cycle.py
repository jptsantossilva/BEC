"""Load Bitcoin cycle history from the Bitview public API."""

from collections.abc import Mapping
from contextlib import nullcontext
from datetime import date, datetime, timedelta, timezone

import numpy as np
import pandas as pd
import requests

from bec.market_indicators.cycle import (
    historical_percentile,
    price_to_sma_200w,
    threshold_risk,
)
from bec.market_indicators.macro_risk import add_macro_metrics
from bec.market_indicators.supply_profit_loss import (
    BITVIEW_API_BASE_URL,
    BITVIEW_TIMEOUT,
    BITVIEW_REQUIRED_SERIES,
    BITVIEW_OPTIONAL_SERIES,
    load_cached_supply_profit_loss,
    normalize_bitview_series,
    save_cached_supply_profit_loss,
    BitviewError,
    BitviewRateLimitError,
)
from bec.utils import database


# The bulk endpoint returns the vectors in request order.
_PRICE_SERIES = ("date", "price")
_ONCHAIN_SERIES = ("mvrv", "puell_multiple", "lth_sopr_24h", "sth_mvrv")
_MACRO_SERIES = ("date", "mvrv_z", "rhodl_ratio", "terminal_price", "market_cap", "thermo_cap")
_TYPES = {
    "date": "Date", "price": "Dollars", "mvrv_z": "Float", "rhodl_ratio": "Ratio",
    "terminal_price": "Dollars", "market_cap": "Dollars", "thermo_cap": "Dollars",
}
_DAILY_SERIES = _PRICE_SERIES + _ONCHAIN_SERIES
_INDICATORS = ("mvrv", "puell_multiple", "lth_sopr", "sth_mvrv", "price_to_sma_200w")
Thresholds = tuple[float, float, float]


def _daily_history(payload: list, series: tuple[str, ...] = _DAILY_SERIES) -> pd.DataFrame:
    columns = {}
    bounds = None
    for name, vector in zip(series, payload, strict=True):
        if not isinstance(vector, dict) or vector.get("index") != "day1":
            raise BitviewError(f"Bitview returned an invalid daily vector for {name}.")
        expected_type = _TYPES.get(name, "Multiple")
        start, end = vector.get("start"), vector.get("end")
        values = vector.get("data")
        if (
            vector.get("type") != expected_type
            or type(start) is not int
            or type(end) is not int
            or not isinstance(values, list)
            or start < 0
            or end - start != len(values)
            or (bounds is not None and bounds != (start, end))
        ):
            raise BitviewError(f"Bitview daily vector metadata does not match for {name}.")
        bounds = (start, end)
        columns[name] = values

    dates = pd.to_datetime(columns.pop("date"), format="%Y-%m-%d", utc=True, errors="coerce")
    if dates.isna().any() or (
        len(dates) and not dates.equals(pd.date_range(dates[0], periods=len(dates), freq="D"))
    ):
        raise BitviewError("Bitview returned invalid or discontinuous UTC dates.")

    history = pd.DataFrame(columns, index=dates.rename("date"))
    history = history.apply(pd.to_numeric, errors="coerce").replace([np.inf, -np.inf], np.nan)
    for name in history:
        if name != "mvrv_z":
            values = history[name]
            history[name] = values.where(values >= 0 if name in _ONCHAIN_SERIES else values > 0)
    return history


def _fetch_daily_batch(
    client: requests.Session, series: tuple[str, ...], start: str, end: str
) -> list:
    try:
        response = client.get(
            f"{BITVIEW_API_BASE_URL}/series/bulk",
            params={"series": ",".join(series), "index": "day1", "start": start, "end": end},
            timeout=BITVIEW_TIMEOUT,
        )
    except requests.RequestException as exc:
        raise BitviewError("Bitview cycle history request failed.") from exc

    if response.status_code == 429:
        raise BitviewRateLimitError("Bitview cycle history rate limit exceeded.")
    if response.status_code != 200:
        raise BitviewError(f"Bitview cycle history returned HTTP {response.status_code}.")
    try:
        payload = response.json()
    except ValueError as exc:
        raise BitviewError("Bitview cycle history returned invalid JSON.") from exc
    if not isinstance(payload, list) or len(payload) != len(series) or not all(isinstance(v, dict) for v in payload):
        raise BitviewError("Bitview returned an unexpected number of daily vectors.")
    return payload


def _fetch_observations(
    today: date, start: date | None, session: requests.Session | None
) -> pd.DataFrame:
    date_start = start.isoformat() if start is not None else "0"
    end = today.isoformat()
    with requests.Session() if session is None else nullcontext(session) as client:
        if start is not None and (today - start).days <= 365:
            payload = _fetch_daily_batch(client, _DAILY_SERIES, date_start, end)
        else:
            # Six full vectors exceed Bitview's per-request weight limit.
            payload = _fetch_daily_batch(client, _PRICE_SERIES, date_start, end)
            payload += _fetch_daily_batch(client, _ONCHAIN_SERIES, date_start, end)
    history = _daily_history(payload)
    history = history.loc[history.index < pd.Timestamp(today, tz="UTC")].copy()
    if start is not None and not history.empty and history.index[0].date() != start:
        raise BitviewError("Bitview did not return the first missing UTC observation.")
    history.attrs["source"] = "bitview"
    history.attrs["retrieved_at"] = datetime.now(timezone.utc)
    return history


def _calculate_history(
    history: pd.DataFrame,
    as_of: datetime,
    *,
    lookback_years: int = 4,
    minimum_coverage: float = 0.8,
    thresholds: Mapping[str, Thresholds] | None = None,
) -> pd.DataFrame:
    history["lth_sopr"] = history["lth_sopr_24h"].rolling("7D", min_periods=7).mean()
    history["price_to_sma_200w"] = price_to_sma_200w(history["price"], as_of=as_of)
    for name in _INDICATORS:
        history[f"{name}_percentile"] = historical_percentile(
            history[name], lookback_years=lookback_years, minimum_coverage=minimum_coverage
        )
        if thresholds is not None and name in thresholds:
            bottom, neutral, top = thresholds[name]
            history[f"{name}_threshold_risk"] = threshold_risk(
                history[name], bottom=bottom, neutral=neutral, top=top
            )

    return history


def fetch_bitview_cycle_history(
    *,
    as_of: datetime | None = None,
    lookback_years: int = 4,
    minimum_coverage: float = 0.8,
    thresholds: Mapping[str, Thresholds] | None = None,
    session: requests.Session | None = None,
) -> pd.DataFrame:
    """Fetch complete remote history and calculate its cycle indicator scores."""
    as_of = as_of or datetime.now(timezone.utc)
    if thresholds is not None and thresholds.keys() - set(_INDICATORS):
        raise ValueError("Thresholds contain an unknown cycle indicator.")
    today = pd.to_datetime(as_of, utc=True).date()
    history = _fetch_observations(today, None, session)
    return _calculate_history(
        history, as_of, lookback_years=lookback_years,
        minimum_coverage=minimum_coverage, thresholds=thresholds,
    )


def update_bitview_cycle_history(
    *, as_of: datetime, session: requests.Session | None = None
) -> int:
    """Backfill an empty table or fill missing UTC dates."""
    today = pd.to_datetime(as_of, utc=True).date()
    saved = database.get_bitcoin_cycle_history(today.isoformat())
    if saved.empty:
        return database.insert_bitcoin_cycle_observations(_fetch_observations(today, None, session))
    calendar = pd.date_range(saved.index[0], pd.Timestamp(today, tz="UTC"), inclusive="left")
    inserted = 0
    for batch in _batches(calendar.difference(saved.index)):
        end = batch[-1].date() + timedelta(days=1)
        history = _fetch_observations(end, batch[0].date(), session)
        if not history.index.equals(batch):
            raise BitviewError("Bitview returned an incomplete cycle date range.")
        inserted += database.insert_bitcoin_cycle_observations(history)
    return inserted


def _batches(pending: pd.DatetimeIndex):
    """Split a sorted calendar at gaps and before the bulk API weight limit."""
    while len(pending):
        batch = pending[:3000]
        gaps = np.flatnonzero((batch[1:] - batch[:-1]) != pd.Timedelta(days=1))
        if len(gaps):
            batch = batch[:gaps[0] + 1]
        yield batch
        pending = pending[len(batch):]


def fill_supply_gaps(as_of: datetime) -> None:
    """Manual data-only repair. Never run the Supply alert job from the UI."""
    cycle = database.get_bitcoin_cycle_history(as_of.date().isoformat())
    dates = cycle.index[cycle["price"].notna()]
    cached = load_cached_supply_profit_loss()
    pending = dates.difference(pd.to_datetime(cached["date"], utc=True))
    series = BITVIEW_REQUIRED_SERIES + BITVIEW_OPTIONAL_SERIES
    with requests.Session() as client:
        for batch in _batches(pending):
            start, end = batch[0].date(), batch[-1].date() + timedelta(days=1)
            raw = _fetch_daily_batch(client, series, start.isoformat(), end.isoformat())
            frame = normalize_bitview_series(dict(zip(series, raw, strict=True)), now_utc=as_of)
            if not pd.DatetimeIndex(frame["date"]).equals(batch):
                raise BitviewError("Incomplete Supply history returned by Bitview.")
            save_cached_supply_profit_loss(frame)


def _pending_macro_dates(saved: pd.DataFrame, today: pd.Timestamp) -> pd.DatetimeIndex:
    calendar = pd.date_range(pd.Timestamp("2009-01-01", tz="UTC"), today, inclusive="left")
    missing = calendar.difference(saved.index)
    # Retry only recent incomplete observations, never pre-inception nulls.
    recent = saved.loc[saved.index >= today - pd.Timedelta(days=7)]
    incomplete = recent[list(_MACRO_SERIES[1:])].isna().any(axis=1)
    return missing.union(recent.index[incomplete]).sort_values()


def update_bitview_macro_history(
    *, as_of: datetime, session: requests.Session | None = None
) -> int:
    """Fill missing dates in bounded, restartable batches, including internal gaps."""
    today = pd.to_datetime(as_of, utc=True).normalize()
    saved = database.get_bitcoin_macro_history(today.date().isoformat())
    pending = _pending_macro_dates(saved, today)
    inserted = 0
    partial = False
    with requests.Session() if session is None else nullcontext(session) as client:
        for batch in _batches(pending):
            start, end = batch[0].date(), batch[-1].date() + timedelta(days=1)
            raw = _fetch_daily_batch(client, _MACRO_SERIES, start.isoformat(), end.isoformat())
            frame = _daily_history(raw, _MACRO_SERIES)
            if not frame.index.equals(batch):
                raise BitviewError("Bitview returned an incomplete macro date range.")
            frame.attrs["retrieved_at"] = datetime.now(timezone.utc)
            inserted += database.save_bitcoin_macro_observations(frame)
            latest = frame.loc[frame.index >= today - pd.Timedelta(days=7)]
            partial |= latest.isna().any().any()
    if partial:
        raise BitviewError("Some recent macro readings are missing. Valid observations were saved.")
    return inserted


def load_local_bitcoin_cycle_history(*, as_of: datetime) -> pd.DataFrame:
    """Join local observations by closed UTC day, keeping gaps visible."""
    end = pd.to_datetime(as_of, utc=True).date().isoformat()
    cycle = database.get_bitcoin_cycle_history(end)
    macro = database.get_bitcoin_macro_history(end)
    if cycle.empty and macro.empty:
        return cycle
    retrieved = [df.pop("retrieved_at").max() for df in (cycle, macro)]
    history = cycle.join(macro, how="outer").astype(float).asfreq("D")
    supply = load_cached_supply_profit_loss().set_index("date")
    history["percent_supply_in_profit"] = supply["percent_supply_in_profit"].astype(float)
    history.attrs.update(
        source="bitview", retrieved_at=max(t for t in retrieved if pd.notna(t)),
        cycle_empty=cycle.empty, macro_empty=macro.empty,
        macro_incomplete=bool(len(_pending_macro_dates(macro, pd.Timestamp(end, tz="UTC")))),
        cycle_delayed=cycle.empty or cycle.index[-1] < pd.Timestamp(end, tz="UTC") - pd.Timedelta(days=1),
        supply_missing=bool((history["price"].notna() & history["percent_supply_in_profit"].isna()).any()),
    )
    return add_macro_metrics(_calculate_history(history, as_of))


def run_daily_update() -> int:
    """A failure in one dataset must not prevent the other refresh."""
    now = datetime.now(timezone.utc)
    failed = False
    for name, update in (("cycle", update_bitview_cycle_history), ("macro", update_bitview_macro_history)):
        try:
            count = update(as_of=now)
            print(f"Bitcoin {name} history: {count} new UTC day(s) saved.")
        except BitviewError as exc:
            print(f"Bitcoin {name} history refresh failed: {exc}")
            failed = True
    return int(failed)
