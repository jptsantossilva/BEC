import json
import sqlite3
from unittest.mock import Mock

import pandas as pd
import pytest
import streamlit as st
from streamlit.testing.v1 import AppTest

from bec.market_indicators import bitview_cycle, cycle_pages, summary
from bec.market_indicators.macro_risk import COMPONENTS, DEFAULT_COMPONENTS
from bec.utils import database


@pytest.fixture
def preferences(tmp_path, monkeypatch):
    connection = sqlite3.connect(tmp_path / "preferences.db", check_same_thread=False)
    connection.execute(database.sql_create_settings_table)
    monkeypatch.setattr(database, "_get_conn", lambda: connection)
    yield connection
    connection.close()


def _dashboard(monkeypatch, load):
    st.cache_data.clear()
    monkeypatch.setattr(cycle_pages, "load_local_bitcoin_cycle_history", load)
    monkeypatch.setattr(
        bitview_cycle, "_fetch_observations",
        Mock(side_effect=AssertionError("The dashboard must not fetch Bitview data")),
    )
    supply = [
        summary._unavailable_supply_profit_loss_summary(
            f"BTC Supply Profit/Loss - {group}",
            reference,
            "pages/bitcoin_supply_profit_loss.py",
        )
        for group, reference in [("Top", ">= 98.00%"), ("Bottom", "Loss >= Profit")]
    ]
    monkeypatch.setattr(summary, "get_market_indicator_summaries", lambda: supply)
    return AppTest.from_file("pages/market_indicators_dashboard.py").run()


def test_dashboard_renders_cycle_and_supply_and_reuses_local_history_on_rerun(monkeypatch, preferences):
    end = pd.Timestamp.now(tz="UTC").normalize() - pd.Timedelta(days=1)
    dates = pd.date_range(end=end, periods=2)
    history = pd.DataFrame(
        {
            "mvrv": [1.7, 1.8],
            "mvrv_z": [-1, 0],
            "rhodl_ratio": [1250, 1300],
            "mctc": [22, 23],
            "terminal_price_ratio": [0.2, 0.3],
            "percent_supply_in_profit": [45, 50],
            "puell_multiple": [1.2, 1.3],
            "lth_sopr": [2.4, None],
            "lth_sopr_24h": [2.5, 2.7],
            "price_to_sma_200w": [1.4, 1.5],
            "sth_mvrv": [None, None],
        },
        index=dates,
    )
    for column in history.columns.drop("lth_sopr_24h"):
        history[f"{column}_percentile"] = [37.0, 60.0]
    history.attrs["retrieved_at"] = end + pd.Timedelta(days=1)
    history["price"] = [42000, 43000]
    history.loc[dates[1], "mctc"] = None
    for key in ("mvrv", "mvrv_z", "mctc"):
        history.loc[dates[0], key + "_percentile"] = 29.99
    for key in ("puell_multiple", "rhodl_ratio", "terminal_price_ratio"):
        history.loc[dates[0], key + "_percentile"] = 70
    load = Mock(return_value=history)
    app = _dashboard(monkeypatch, load)

    assert not app.exception
    assert [item.value for item in app.metric] == ["$42,000", "0.445"]
    assert str(dates[0].date()) in app.caption[-1].value
    text = "\n".join(item.value for item in app.markdown)
    assert "1 of 6 neutral" in text
    assert "3 low" in text and "2 high" in text
    table = app.dataframe[0].value.set_index("Indicator")
    assert table.loc["./bitcoin_mvrv", "Value"] == "1.700×"
    assert table.loc["./bitcoin_mvrv", "Risk"] == pytest.approx(0.2999)
    assert list(table.loc["./bitcoin_mvrv", "Level"]) == ["Low"]
    assert list(table.loc["./bitcoin_puell_multiple", "Level"]) == ["High"]
    assert app.caption[0].value == "Missing readings · MCTC"
    other = app.dataframe[1].value.set_index("Indicator")
    assert list(other.loc["./bitcoin_sth_mvrv", "Level"]) == ["Unavailable"]
    assert other.loc["./bitcoin_price_to_sma_200w", "Value"] == "1.400×"
    signals = app.dataframe[2].value
    assert signals.Signal.tolist() == ["./bitcoin_supply_profit_loss"] * 2
    assert signals.Progress.isna().all()
    assert all(f"./{i.url_path}" in table.index or f"./{i.url_path}" in other.index
               for i in cycle_pages.CYCLE_INDICATORS)
    assert "./bitcoin_supply_profit_loss" in table.index
    assert [e.label for e in app.expander] == ["Other indicators", "Supply signals · 0 active"]

    assert not app.selectbox
    assert not app.get("plotly_chart")
    app.run()
    assert not app.exception
    load.assert_called_once()


def test_dashboard_keeps_links_and_dates_without_a_complete_score(monkeypatch, preferences):

    end = pd.Timestamp.now(tz="UTC").normalize() - pd.Timedelta(days=1)
    history = pd.DataFrame(index=pd.date_range(end=end, periods=30))
    for item in cycle_pages.CYCLE_INDICATORS:
        history[item.column] = 1.0
        history[item.column + "_percentile"] = 50.
    history["percent_supply_in_profit"] = float("nan")
    history["percent_supply_in_profit_percentile"] = None
    history["mvrv_z_percentile"] = None
    history["macro_risk"] = None
    app = _dashboard(monkeypatch, Mock(return_value=history))
    assert not app.exception
    table = app.dataframe[0].value.set_index("Indicator")
    assert len(table) == len(COMPONENTS)
    assert table.loc["./bitcoin_mvrv", "Date (UTC)"] == str(end.date())
    assert len(table.loc["./bitcoin_mvrv", "Trend"]) == 30
    assert list(table.loc["./bitcoin_supply_profit_loss", "Level"]) == ["Unavailable"]
    assert list(table.loc["./bitcoin_mvrv_z", "Level"]) == ["Insufficient history"]


def test_dashboard_preserves_supply_before_the_first_scheduled_update(monkeypatch, preferences):
    load = Mock(return_value=pd.DataFrame())
    app = _dashboard(monkeypatch, load)

    assert not app.exception
    assert "Local history" in app.info[0].value
    assert app.button[0].label == "Load history from Bitview"
    assert app.expander[0].label == "Supply signals · 0 active"
    assert not app.metric

    app.run()
    assert not app.exception
    load.assert_called_once()


def test_empty_detail_retries_on_request_and_reloads_sqlite(monkeypatch):
    st.cache_data.clear()
    dates = pd.date_range("2020-01-01", periods=2, tz="UTC")
    history = pd.DataFrame({"puell_multiple": [1.2, 1.3], "puell_multiple_percentile": [None, None], "price": [7000, 7100]}, index=dates)
    history.attrs["retrieved_at"] = dates[-1]
    load = Mock(side_effect=[pd.DataFrame(), pd.DataFrame(), history])
    update = Mock(side_effect=[bitview_cycle.BitviewError("Request failed."), 2])
    monkeypatch.setattr(cycle_pages, "load_local_bitcoin_cycle_history", load)
    monkeypatch.setattr(cycle_pages, "update_bitview_cycle_history", update)
    monkeypatch.setattr(cycle_pages, "update_bitview_macro_history", Mock(return_value=0))
    app = AppTest.from_string(
        "from bec.market_indicators.cycle_pages import CYCLE_INDICATORS, render_cycle_indicator\n"
        "render_cycle_indicator(next(i for i in CYCLE_INDICATORS if i.column == 'puell_multiple'))"
    ).run()
    update.assert_not_called()
    app.button[0].click().run()
    assert "Request failed" in app.error[0].value
    app.button[0].click().run()
    assert not app.exception
    assert app.get("plotly_chart")
    assert not app.button
    for control in app.button_group:
        control.set_value([control.value])
    app.run()
    assert not app.exception
    assert update.call_count == 2
    assert load.call_count == 3
    st.cache_data.clear()


@pytest.mark.parametrize("indicator", cycle_pages.CYCLE_INDICATORS)
def test_cycle_detail_page_renders_price_and_indicator_history(monkeypatch, indicator):
    dates = pd.date_range("2020-01-01", periods=100, tz="UTC")
    history = pd.DataFrame(
        {entry.column: 1.2 for entry in cycle_pages.CYCLE_INDICATORS},
        index=dates,
    )
    history["lth_sopr_24h"] = 1.3
    history["price"] = 3000
    history["terminal_price"] = 2500
    history["mvrv_z"] = -0.5
    history[f"{indicator.column}_percentile"] = 42.0
    history["price_to_sma_200w"] = 1.3
    history["price_to_sma_200w_percentile"] = 79
    history.attrs["retrieved_at"] = dates[-1]
    monkeypatch.setattr(cycle_pages, "load_cycle_history", lambda _: history)

    app = AppTest.from_string(
        "from bec.market_indicators.cycle_pages import CYCLE_INDICATORS, render_cycle_indicator\n"
        f"render_cycle_indicator(CYCLE_INDICATORS[{cycle_pages.CYCLE_INDICATORS.index(indicator)}])"
    ).run()

    assert not app.exception
    assert app.header[0].value == f"Bitcoin {indicator.title}"
    assert indicator.explanation in [item.value for item in app.markdown]
    if indicator.column in COMPONENTS:
        assert app.button_group[0].value == "BEC risk (0–1)"
        risk = json.loads(app.get("plotly_chart")[0].proto.spec)
        assert risk["layout"]["yaxis2"]["range"] == [0, 1]
        assert len(risk["layout"]["shapes"]) == 6
        assert len(risk["layout"]["annotations"]) == 7
        assert any("0.4200 · Neutral" in item.value for item in app.markdown)
        for group in app.button_group[1:]:
            group.set_value([group.value])
        assert risk["data"][-1]["name"] == f"{COMPONENTS[indicator.column]} Risk"
        chart = cycle_pages.risk_chart(history, False, "linear", column=indicator.column)
        assert list(chart.data[0].y) == [0.42] * len(dates)
        assert list(chart.data[0].customdata) == history[indicator.column].tolist()
        raw_option = "Raw Z-Score" if indicator.column == "mvrv_z" else "Raw ratio"
        app.button_group[0].set_value([raw_option]).run()
        assert not app.exception
    assert [group.value for group in app.button_group][-3:] == ["all", "Logarithmic", "Show"]
    spec = json.loads(app.get("plotly_chart")[0].proto.spec)
    assert len(spec["data"][0]["x"]) == len(dates)
    terminal = indicator.column == "terminal_price_ratio"
    z_score = indicator.column == "mvrv_z"
    assert len(spec["data"]) == (3 if terminal or indicator.column == "lth_sopr" else 2)
    assert spec["data"][-1]["name"] == "BTC/USD"
    assert spec["layout"]["yaxis"]["type"] == "log"
    assert spec["layout"]["yaxis2"]["type"] == ("linear" if z_score else "log")
    assert spec["layout"]["yaxis2"]["overlaying"] == "y"
    assert {trace["xaxis"] for trace in spec["data"]} == {"x"}
    assert all(trace["yaxis"] == "y2" for trace in spec["data"][:(-2 if terminal else -1)])
    assert spec["data"][-1]["yaxis"] == "y"
    if terminal:
        assert spec["data"][1]["yaxis"] == "y"
    if indicator.column in ("mctc", "rhodl_ratio"):
        assert not spec["layout"].get("shapes")
    else:
        assert spec["layout"]["shapes"][0]["y0"] == (0 if z_score else 1)
        assert spec["layout"]["shapes"][0]["yref"] == "y2"
    if indicator.column == "puell_multiple":
        assert "How to read it" in [item.value for item in app.subheader]
        assert indicator.usage in [item.value for item in app.markdown]
        zones = [shape for shape in spec["layout"]["shapes"] if shape["type"] == "rect"]
        assert len(zones) == 6
        assert all(zone["yref"] == "y2" and zone["layer"] == "below" for zone in zones)
        assert [zone["y1"] for zone in zones[:3]] == [0.4, 0.5, 0.6]
        assert [zone["y0"] for zone in zones[3:]] == [2, 3, 4]
        assert [
            shape["y0"] for shape in spec["layout"]["shapes"]
            if shape["type"] == "line" and shape["line"]["dash"] == "solid"
        ] == [0.5, 4]
        labels = spec["layout"]["annotations"]
        assert [label["text"] for label in labels] == [
            "Extreme ≤ 0.4×", "Strong ≤ 0.5×", "Watch ≤ 0.6×",
            "Watch ≥ 2×", "Strong ≥ 3×", "Extreme ≥ 4×",
        ]
        assert any("Potential undervaluation" in caption.value for caption in app.caption)
    if indicator.column == "mvrv":
        app.button_group[0].set_value(["Raw ratio"])
        app.button_group[1].set_value(["30d"])
        app.button_group[2].set_value(["Linear"])
        app.button_group[3].set_value(["Show"]).run()
        spec = json.loads(app.get("plotly_chart")[0].proto.spec)
        assert len(spec["data"][0]["x"]) == 31
        assert spec["layout"]["yaxis"]["type"] == "linear"
        assert spec["layout"]["yaxis2"]["type"] == "log"

        app.button_group[0].set_value(["Raw ratio"])
        app.button_group[1].set_value(["30d"])
        app.button_group[2].set_value(["Linear"])
        app.button_group[3].set_value(["Hide"]).run()
        spec = json.loads(app.get("plotly_chart")[0].proto.spec)
        assert [trace["name"] for trace in spec["data"]] == ["MVRV Ratio"]
        assert not spec["layout"]["yaxis"]["visible"]


def test_mvrv_extremes_mark_only_matching_days_from_log_axis_floor():
    dates = pd.date_range("2020-01-01", periods=10, tz="UTC")
    history = pd.DataFrame(
        {"mvrv": [0.7, 0.8, 0.9, 1, 2.4, 2.5, 3.2, 3.3, 0, None]},
        index=dates,
    )
    chart = cycle_pages._history_chart(
        history, {"mvrv": "MVRV Ratio"}, "MVRV Ratio",
        show_price=False, price_scale="log",
    )
    bands = chart.data[:-1]
    assert len(bands) == 4
    floor = 10 ** chart.layout.yaxis2.range[0]
    for trace, positions in zip(bands, ([0], [1, 2], [5, 6], [7]), strict=True):
        assert trace.yaxis == "y2"
        assert list(trace.x) == [part for i in positions for part in (dates[i], dates[i], None)]
        assert list(trace.y) == [
            part for i in positions for part in (floor, history["mvrv"].iloc[i], None)
        ]


def test_sma_zones_prioritize_green_and_preserve_full_history_ranks():
    dates = pd.date_range("2020-01-01", periods=14, tz="UTC")
    history = pd.DataFrame({
        "price_to_sma_200w": [0, None, 0.79, 0.8, 0.81, 1, 1.1, 1.2] + [1.21] * 6,
        "price_to_sma_200w_percentile": [99, 99, None, 95, 98, 99, 96, 95, None, 79, 80, 90, 95, 96],
    }, index=dates)
    for start in (0, 7):
        chart = cycle_pages._history_chart(
            history.iloc[start:], {"price_to_sma_200w": "Ratio"}, "Ratio",
            show_price=False, price_scale="log",
        )
        expected = {
            "Watch ≤ 1.20×": [6, 7], "Strong ≤ 1.00×": [4, 5], "Extreme ≤ 0.80×": [2, 3],
            "Watch ≥ P80": [10], "Strong ≥ P90": [11], "Extreme ≥ P95": [12, 13],
        }
        assert {t.name: list(t.x[::3]) for t in chart.data[:-1]} == {
            name: [dates[i] for i in positions if i >= start]
            for name, positions in expected.items() if max(positions) >= start
        }


def test_lth_stems_end_on_the_correct_curve():
    dates = pd.date_range("2020-01-01", periods=6, tz="UTC")
    history = pd.DataFrame({
        "lth_sopr": [0.7, 0.49, 0.5, 1.6, None, 0],
        "lth_sopr_24h": [0.45, 0.6, 9.99, 10, 11, None],
    }, index=dates)
    chart = cycle_pages._history_chart(
        history, {"lth_sopr": "Average", "lth_sopr_24h": "Daily"}, "LTH-SOPR",
        show_price=False, price_scale="log",
    )
    low, high, average, daily = chart.data
    assert list(low.x[::3]) == [dates[1]]
    assert list(low.y[1::3]) == [0.49]
    assert list(high.x[::3]) == [dates[3], dates[4]]
    assert list(high.y[1::3]) == [10, 11]
    assert all(t.yaxis == "y2" for t in chart.data)


def test_sth_bands_stay_visible_for_a_neutral_range():
    chart = cycle_pages._history_chart(
        pd.DataFrame({"sth_mvrv": [0.99, 1.01]}), {"sth_mvrv": "STH-MVRV"}, "STH-MVRV",
        show_price=False, price_scale="log",
    )
    low, high = [shape for shape in chart.layout.shapes if shape.type == "rect"]
    assert low.yref == high.yref == "y2"
    assert 0 < low.y0 < low.y1 == 0.8
    assert high.y1 > high.y0 == 1.2
    assert len(chart.layout.annotations) == 2


def test_macro_page_uses_last_complete_date_and_explains_missing_inputs(monkeypatch, preferences):
    from bec.market_indicators import macro_page, macro_risk

    today = pd.Timestamp.now(tz="UTC").normalize()
    dates = pd.date_range(end=today - pd.Timedelta(days=1), periods=4)
    history = pd.DataFrame({key: 1.0 for key in macro_risk.COMPONENTS}, index=dates)
    for key in macro_risk.COMPONENTS:
        history[key + "_percentile"] = 50.
    history["price"] = 50000.
    history.loc[dates[-1], "mvrv_z"] = None
    history.loc[dates[-1], "mctc_percentile"] = None
    history["macro_risk"] = macro_risk.macro_score(history)
    monkeypatch.setattr(macro_page, "load_cycle_history", lambda _: history)
    app = AppTest.from_string(
        "from bec.market_indicators.macro_page import render_macro_page\nrender_macro_page()"
    ).run()
    assert not app.exception
    assert app.expander[0].label == "How to read risk levels"
    guide = app.expander[0].markdown[0].value
    assert "**Neutral** :blue-badge[Current]" in guide
    assert all(label in guide for _, label, _ in macro_risk.ZONES)
    assert "4/6" in app.warning[0].value
    assert app.metric[0].value == "0.500"
    assert str(dates[-2].date()) in app.caption[0].value
    assert any("Missing readings · MVRV Z-Score" in c.value for c in app.caption)
    assert any("Insufficient four-year coverage · MCTC" in c.value for c in app.caption)
    table = app.dataframe[0].value
    assert all(list(level) == ["Neutral"] for level in table.Level)
    assert table.Risk.tolist() == [0.5] * 8
    assert (table.Risk == table.Percentile / 100).all()
    assert table.Include.tolist() == [True, True, True, True, False, False, True, True]
    assert set(table.loc[table.Include, "Weight"]) == {"16.67%"}
    assert (table.loc[~table.Include, "Contribution"] == 0).all()
    assert table.loc[table.Include, "Contribution"].tolist() == pytest.approx([0.5 / 6] * 6)
    assert all(len(trend) == 0 for trend in table.Trend)
    assert set(table.Indicator) == {
        f"./{item.url_path}" for item in cycle_pages.CYCLE_INDICATORS
        if item.column in macro_risk.COMPONENTS
    } | {"./bitcoin_supply_profit_loss"}
    assert len(table) == 8
    assert app.dataframe[0].value.Contribution.sum() == pytest.approx(0.5)
    spec = json.loads(app.get("plotly_chart")[0].proto.spec)
    assert spec["layout"]["yaxis2"]["range"] == [0, 1]
    assert len(spec["layout"]["shapes"]) == 6
    assert len(spec["layout"]["annotations"]) == 7


def test_supply_risk_uses_full_profit_history_and_preserves_raw_levels(monkeypatch):
    from bec.market_indicators import supply_profit_loss as spl

    dates = pd.date_range("2017-01-01", periods=1500, tz="UTC")
    profit = pd.Series(range(len(dates))) / 100 + 50
    frame = pd.DataFrame({
        "date": dates, "btc_price": 50000, "percent_supply_in_profit": profit,
        "percent_supply_in_loss": 100 - profit,
    })
    monkeypatch.setattr(spl, "load_cached_supply_profit_loss", lambda: frame)
    monkeypatch.setattr(spl.database, "get_job_schedule_enabled", lambda _: True)
    monkeypatch.setattr(spl.database, "get_setting", lambda _: None)
    app = AppTest.from_file("pages/bitcoin_supply_profit_loss.py").run()
    assert not app.exception
    assert app.button_group[0].value == "BEC risk (0–1)"
    for option in ("BEC risk (0–1)", "Raw profit / loss"):
        for control, value in zip(app.button_group, [option, "30d", "Linear", "Hide"], strict=True):
            control.set_value([value])
        app.run()
        assert not app.exception
        spec = json.loads(app.get("plotly_chart")[0].proto.spec)
        assert len(spec["data"][0]["x"]) == 31
        if option == "BEC risk (0–1)":
            assert spec["data"][0]["name"] == "Supply in Profit Risk"
            assert any("1.0000 · Extreme Overvaluation" in m.value for m in app.markdown)
            assert spec["layout"]["yaxis2"]["range"] == [0, 1]
        else:
            assert [trace["name"] for trace in spec["data"][:2]] == ["% Supply In Loss", "% Supply In Profit"]
            assert [line["y0"] for line in spec["layout"]["shapes"]] == [5, 50, 95, 98]


def test_macro_selection_recalculates_history_and_keeps_empty_editor(monkeypatch, preferences):
    from bec.market_indicators import macro_page

    dates = pd.date_range(end=pd.Timestamp.now(tz="UTC").normalize() - pd.Timedelta(days=1), periods=4)
    history = pd.DataFrame({key: 1.0 for key in COMPONENTS}, index=dates)
    for key in COMPONENTS:
        history[key + "_percentile"] = 20.
    history["rhodl_ratio_percentile"] = 90.
    history["price"] = 50000.
    monkeypatch.setattr(macro_page, "load_cycle_history", lambda _: history)
    app = AppTest.from_string(
        "from bec.market_indicators.macro_page import render_macro_page\nrender_macro_page()"
    )
    database.set_setting("macro_onchain_components:", "[]")
    app.run()
    assert not app.exception
    assert not app.metric and not app.get("plotly_chart")
    assert not app.dataframe[0].value.Include.any()
    database.set_setting("macro_onchain_components:", '["rhodl_ratio"]')
    app.run()
    assert not app.exception
    assert app.metric[0].value == "0.900"
    assert app.dataframe[0].value.Contribution.sum() == pytest.approx(0.9)
    assert "macro_risk" not in history



def test_saved_selection_survives_reopen_and_is_user_specific(preferences, monkeypatch, tmp_path):
    from bec.market_indicators import macro_page

    state = {"username": "first", "editor": {"edited_rows": {4: {"Include": True}, 0: {"Include": False}}}}
    monkeypatch.setattr(st, "session_state", state)
    assert macro_page._load_selection() == DEFAULT_COMPONENTS
    macro_page._update_selection("editor")
    preferences.close()
    with sqlite3.connect(tmp_path / "preferences.db") as reopened:
        monkeypatch.setattr(database, "_get_conn", lambda: reopened)
        monkeypatch.setattr(st, "session_state", {"username": "first"})
        assert set(macro_page._load_selection()) == (set(DEFAULT_COMPONENTS) - {"mvrv"}) | {"rhodl_ratio"}
        st.session_state["username"] = "second"
        assert macro_page._load_selection() == DEFAULT_COMPONENTS
        database.set_setting(macro_page._selection_key(), "bad json")
        assert macro_page._load_selection() == DEFAULT_COMPONENTS
        database.set_setting(macro_page._selection_key(), '["obsolete", "mctc"]')
        assert macro_page._load_selection() == ("mctc",)
