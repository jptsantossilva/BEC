import sqlite3
from unittest.mock import Mock

import numpy as np
import pandas as pd
import pytest

from bec.db.bitcoin_cycle_schema import create_bitcoin_macro_history
from bec.market_indicators import bitview_cycle as bv
from bec.market_indicators.macro_risk import (
    COMPONENTS, DEFAULT_COMPONENTS, ZONES, add_macro_metrics, macro_score, risk_label,
)


def test_weights_dates_missing_and_boundaries():
    assert set(DEFAULT_COMPONENTS) == set(COMPONENTS) - {"lth_sopr", "rhodl_ratio"}
    frame = pd.DataFrame({name: [1.] * 11 for name in COMPONENTS})
    for key in COMPONENTS:
        frame[key + "_percentile"] = np.arange(11) * 10
    scores = macro_score(frame)
    for lower, label, _ in ZONES:
        assert risk_label(scores[int(lower * 10)]) == label
    assert risk_label(scores[10]) == "Extreme Overvaluation"
    frame.loc[0, "mvrv_z_percentile"] = 80
    frame.loc[1, "mvrv"] = np.inf
    frame.loc[2, "lth_sopr_percentile"] = np.nan
    assert macro_score(frame)[0] == pytest.approx(0.8 / 6)
    assert macro_score(frame, tuple(COMPONENTS))[0] == pytest.approx(0.1)
    assert macro_score(frame, ("mvrv_z",))[0] == pytest.approx(0.8)
    assert macro_score(frame, ())[0:1].isna().all()
    assert macro_score(frame, tuple(COMPONENTS))[[1, 2]].isna().all()
    assert pd.isna(macro_score(frame)[1])
    assert macro_score(frame)[2] == pytest.approx(0.2)


def test_ratios_and_causal_normalization():
    dates = pd.date_range("2018-01-01", periods=1700, tz="UTC")
    frame = pd.DataFrame({key: 1. for key in COMPONENTS}, index=dates)
    frame["market_cap"], frame["thermo_cap"] = 400, 20
    frame["price"], frame["terminal_price"] = 50, 100
    frame["mvrv_z"] = -2
    frame.loc[dates[-1], "terminal_price"] = 0
    frame.loc[dates[-2], "thermo_cap"] = 0
    short = add_macro_metrics(frame.iloc[:-2].copy())
    full = add_macro_metrics(frame)
    assert full["macro_risk"].iloc[:1100].isna().all()
    assert full["macro_risk"].iloc[-2:].isna().all()
    assert full["mctc"].iloc[0] == 20
    assert full["terminal_price_ratio"].iloc[0] == 0.5
    assert full["macro_risk"].iloc[-3] == 0.5
    pd.testing.assert_series_equal(short["macro_risk"], full["macro_risk"].iloc[:-2])


def test_macro_fetch_resumes_and_repairs_only_missing_dates(monkeypatch):
    conn = sqlite3.connect(":memory:")
    create_bitcoin_macro_history(conn)
    monkeypatch.setattr(bv.database._thread_local, "conn", conn, raising=False)
    today = pd.Timestamp("2009-01-05", tz="UTC")
    session = Mock()
    session.get.return_value.status_code = 200

    def vectors(start, count):
        dates = pd.date_range(start, periods=count)
        values = [dates.strftime("%Y-%m-%d").tolist(), [-2.] * count] + [[2.] * count] * 4
        return [dict(index="day1", type=bv._TYPES[name], start=0, end=count, data=data)
                for name, data in zip(bv._MACRO_SERIES, values, strict=True)]

    initial = vectors("2009-01-01", 4)
    initial[1]["data"][0] = None
    session.get.return_value.json.side_effect = [
        initial, vectors("2009-01-01", 1), vectors("2009-01-03", 1),
    ]
    with pytest.raises(bv.BitviewError, match="missing"):
        bv.update_bitview_macro_history(as_of=today, session=session)
    conn.execute("DELETE FROM Onchain_Btc_Macro_History WHERE date='2009-01-03'")
    assert bv.update_bitview_macro_history(as_of=today, session=session) == 2
    assert bv.update_bitview_macro_history(as_of=today, session=session) == 0
    assert session.get.call_count == 3
    assert session.get.call_args.kwargs["params"]["start"] == "2009-01-03"
    assert bv.database.get_bitcoin_macro_history("2009-01-05")["mvrv_z"].tolist() == [-2.] * 4
    conn.close()


def test_invalid_macro_metadata_is_rejected():
    with pytest.raises(bv.BitviewError, match="mvrv_z"):
        bv._daily_history([
            dict(index="day1", type="Date", start=0, end=1, data=["2009-01-01"]),
            dict(index="day1", type="Multiple", start=0, end=1, data=[-1]),
        ], ("date", "mvrv_z"))


def test_manual_supply_repair_only_requests_missing_dates(monkeypatch):
    dates = pd.date_range("2020-01-01", periods=5, tz="UTC")
    cached = pd.DataFrame({"date": dates[[2, 4]]})
    monkeypatch.setattr(bv, "load_cached_supply_profit_loss", lambda: cached)
    monkeypatch.setattr(bv.database, "get_bitcoin_cycle_history",
                        lambda end: pd.DataFrame({"price": 100.}, index=dates))
    save = Mock()
    monkeypatch.setattr(bv, "save_cached_supply_profit_loss", save)

    def fetch(client, series, start, end):
        days = pd.date_range(start, end, inclusive="left")
        return [dict(start=0, end=len(days), data=days.strftime("%Y-%m-%d").tolist()
                     if name == "date" else [50.] * len(days)) for name in series]

    monkeypatch.setattr(bv, "_fetch_daily_batch", fetch)
    bv.fill_supply_gaps(pd.Timestamp("2020-01-06", tz="UTC"))
    assert [list(c.args[0]["date"]) for c in save.call_args_list] == [list(dates[:2]), [dates[3]]]
