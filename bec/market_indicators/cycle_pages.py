"""Shared Streamlit view for the Bitcoin cycle indicator pages."""

from dataclasses import dataclass
from datetime import datetime, timezone
from math import log10

import pandas as pd
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import streamlit as st

from bec.market_indicators.bitview_cycle import (
    fill_supply_gaps,
    load_local_bitcoin_cycle_history,
    update_bitview_macro_history,
    update_bitview_cycle_history,
)
from bec.market_indicators.macro_risk import COMPONENTS, ZONES, risk_label
from bec.market_indicators.supply_profit_loss import BitviewError
from bec.page_config import configure_page


@dataclass(frozen=True)
class CycleIndicator:
    title: str
    column: str
    explanation: str
    reference: str
    usage: str = ""

    @property
    def url_path(self) -> str:
        return f"bitcoin_{self.column}"


PUELL_LOW_LEVELS = (0.6, 0.5, 0.4)
PUELL_HIGH_LEVELS = (2.0, 3.0, 4.0)


RISK_USAGE = (
    "BEC risk ranks each daily reading against the previous four years, with at least "
    "80% of days available. A risk of 0.10 places the reading at the 10th percentile. "
    "Green and red bands show relative valuation within that window. Neutral runs from "
    "0.30 up to, but excluding, 0.70. These levels do not predict the probability of loss."
)


CYCLE_INDICATORS = (
    CycleIndicator(
        "MVRV Ratio", "mvrv",
        "Market Value to Realized Value divides Bitcoin’s market capitalization by its "
        "realized capitalization. Realized capitalization values each unspent output at "
        "the price when it last moved. Above 1×, market value exceeds this aggregate "
        "on-chain cost basis. Below 1×, it falls below it.",
        "https://research.glassnode.com/mastering-the-mvrv-ratio/",
        usage=(
            "The colored lines identify days when MVRV was in a historical extreme "
            "range. Blue and green mark low readings, while orange and red mark high "
            "readings. The legend shows the thresholds for each range."
        ),
    ),
    CycleIndicator(
        "Puell Multiple", "puell_multiple",
        "Created by David Puell, the Puell Multiple divides the daily USD value of "
        "newly issued bitcoin by its 365-day moving average. Bitview measures issuance "
        "using the claimed block subsidy and excludes transaction fees. At 1×, the "
        "daily value matches its trailing annual average. At 2×, it is twice that average.",
        "https://docs.glassnode.com/further-information/metric-guides/coin-issuance/puell-multiple",
        usage=(
            "The ratio shows how mining income from issuance changes across Bitcoin’s market "
            "cycles. High readings indicate unusually valuable block subsidies. Readings below "
            "0.5× mean issuance is worth less than half its annual average and have historically "
            "appeared during severe bear-market stress. Compare each reading with the price "
            "on the same date and with previous cycles.\n\n"
            "A halving can push the ratio down even with a steady Bitcoin price, because the "
            "block subsidy drops while the annual average still includes pre-halving issuance. "
            "Mining profitability also depends on operating costs, and miner selling requires "
            "separate evidence.\n\n"
            "The solid lines at 0.5× and 4× mark commonly cited historical reference levels. "
            "The other thresholds subdivide the BEC chart. The 2× and 3× levels make elevated "
            "readings visible in cycles that peak below 4×. Treat the bands as historical "
            "valuation context.\n\n"
            "[Glassnode research on miner income stress]"
            "(https://research.glassnode.com/the-week-onchain-week-23-2022/)"
        ),
    ),
    CycleIndicator(
        "LTH-SOPR", "lth_sopr",
        "Long-Term Holder Spent Output Profit Ratio compares the USD value of outputs "
        "when spent with their value when created. Bitview includes outputs at least "
        "150 days old. Above 1×, this cohort’s spent outputs realized an aggregate "
        "profit. Below 1×, they realized a loss. The chart includes the daily ratio "
        "and its seven-day simple moving average.",
        "https://research.glassnode.com/sth-lth-sopr-mvrv/",
        "Green marks a [seven-day average below 0.50×](https://research.glassnode.com/the-week-onchain-week-42-2022/), "
        "when long-term holders realized heavy losses. Red marks daily readings of 10× or more, "
        "when holders realized unusually large gains. Each mark ends at the curve it measures. "
        "These extremes reflect spending behavior and provide indirect evidence of valuation. "
        "Glassnode uses a 155-day cutoff, so dates can differ from Bitview.",
    ),
    CycleIndicator(
        "Price / SMA 200W", "price_to_sma_200w",
        "The daily BTC/USD close is divided by the simple moving average of the "
        "last 200 completed weekly closes, using Sundays in UTC. Above 1×, the "
        "price stands above its roughly four-year trend. Below 1×, it stands below "
        "that trend. A missing weekly close leaves the ratio unavailable until the "
        "window has 200 valid closes. The linked Glassnode chart uses daily sampling "
        "over 1,400 days.",
        "https://studio.glassnode.com/charts/technical-pricing-models",
        "Green shows proximity to the [200-week average](https://research.glassnode.com/the-week-onchain-week-30-2022/). "
        "Watch starts at 1.20× or below, Strong at 1.00× and Extreme at 0.80×. "
        "Above 1.20×, red shows how high the ratio ranks against the previous four years. "
        "Watch starts at the 80th percentile, Strong at the 90th and Extreme at the 95th. "
        "Red requires at least 80% historical coverage. Changing the chart range keeps the same ranks. "
        "These experimental BEC levels can highlight local highs and have not been backtested.",
    ),
    CycleIndicator(
        "STH-MVRV", "sth_mvrv",
        "Short-Term Holder Market Value to Realized Value divides the market value of "
        "recently moved coins by their realized value. Bitview includes unspent outputs "
        "younger than 150 days. Above 1×, this cohort has aggregate unrealized profits. "
        "Below 1×, its holdings are below their aggregate on-chain cost basis.",
        "https://research.glassnode.com/the-week-onchain-week-07-2023/",
        "The green band at or below 0.80× represents unrealized losses of at least 20%. "
        "The red band at or above 1.20× represents unrealized gains of at least 20%. "
        "BEC applies these levels to daily readings, so brief moves can enter either band. "
        "Glassnode uses a 155-day cutoff, so dates can differ from Bitview.",
    ),
    CycleIndicator(
        "MVRV Z-Score", "mvrv_z",
        "Market capitalization minus realized capitalization, divided by the historical "
        "standard deviation of market capitalization. Negative values mean the market "
        "is below its aggregate realized cost. A high positive score reflects a large premium.",
        "https://bitview.space/api/series/mvrv_z/day1",
        RISK_USAGE + " The raw Z-Score can be negative or exceed 1.",
    ),
    CycleIndicator(
        "RHODL Ratio", "rhodl_ratio",
        "RHODL compares realized value in coins aged one day to one week with coins aged "
        "one to two years, adjusted for market age. High readings indicate a larger share "
        "of value in recently moved coins. Low readings favor older holdings.",
        "https://bitview.space/api/series/rhodl_ratio/day1",
        RISK_USAGE,
    ),
    CycleIndicator(
        "Terminal Price Ratio", "terminal_price_ratio",
        "Terminal Price is 21 times the transferred price. The raw ratio is BTC/USD "
        "divided by Terminal Price. At 1× the two prices coincide. The benchmark is a "
        "historical valuation model, not a price forecast.",
        "https://bitview.space/api/series/terminal_price/day1",
        RISK_USAGE,
    ),
    CycleIndicator(
        "MCTC", "mctc",
        "Market Cap to Thermocap divides the market value of all bitcoin by the cumulative "
        "USD value of newly issued coins at issuance. A higher multiple indicates greater "
        "market value relative to historical issuance.",
        "https://bitview.space/api/series/thermo_cap/day1",
        RISK_USAGE,
    ),
)


def utc_today() -> datetime:
    return datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)


@st.cache_data(ttl=900, show_spinner="Loading Bitcoin cycle indicators…")
def load_cycle_history(as_of: datetime) -> pd.DataFrame:
    return load_local_bitcoin_cycle_history(as_of=as_of)


def render_history_setup(today: datetime, *, include_supply: bool = False) -> None:
    st.info("Local history is incomplete. Load missing dates now or wait for the daily updates.")
    if not st.button("Load history from Bitview", type="primary"):
        return
    updates = [update_bitview_cycle_history, update_bitview_macro_history]
    if include_supply:
        updates.append(fill_supply_gaps)
    failures = []
    with st.spinner("Saving missing Bitcoin observations to SQLite…"):
        for update in updates:
            try:
                update(as_of=today)
            except BitviewError as exc:
                failures.append(str(exc))
        load_cycle_history.clear()
    if failures:
        st.error(" ".join(failures) + " Please try again later.")
    elif load_cycle_history(today).empty:
        st.warning("No closed days were available. Please try again later.")
    else:
        st.rerun()


def chart_controls() -> tuple[str, str, str]:
    with st.container(horizontal=True, horizontal_alignment="center"):
        range_label = st.segmented_control(
            "Range", ["30d", "90d", "180d", "365d", "all"], default="all",
        ) or "all"
        price_scale = st.segmented_control(
            "BTC price scale", ["Linear", "Logarithmic"], default="Logarithmic",
        )
        price_visibility = st.segmented_control(
            "BTC price", ["Hide", "Show"], default="Show",
        )
    return range_label, price_scale, price_visibility


def render_cycle_indicator(indicator: CycleIndicator) -> None:
    title = f"Bitcoin {indicator.title}"
    configure_page(page_title=title)
    st.header(title)
    today = utc_today()
    history = load_cycle_history(today)
    st.subheader("Historical chart")
    traces = {indicator.column: indicator.title}
    if indicator.column == "lth_sopr":
        traces = {"lth_sopr_24h": "Daily LTH-SOPR", "lth_sopr": "LTH-SOPR · 7-day SMA"}

    new_metric = indicator.column in ("mvrv_z", "rhodl_ratio", "terminal_price_ratio", "mctc")
    if history.empty or history.attrs.get("macro_empty" if new_metric else "cycle_empty"):
        render_history_setup(today)
    elif new_metric and history.attrs.get("cycle_empty"):
        render_history_setup(today)
    elif history[list(traces)].dropna(how="all").empty:
        st.info("The local history does not yet contain enough data for this indicator.")
    else:
        use_risk = False
        if new_metric and (history.attrs.get("macro_incomplete") or history.attrs.get("cycle_delayed")):
            render_history_setup(today)
        if indicator.column in COMPONENTS:
            raw_option = "Raw Z-Score" if indicator.column == "mvrv_z" else "Raw ratio"
            use_risk = risk_selector(history, indicator.column, raw_option)
        range_label, price_scale, price_visibility = chart_controls()
        first = history[list(traces)].dropna(how="all").index[0]
        if range_label != "all":
            days = int(range_label.removesuffix("d"))
            first = max(first, history.index[-1] - pd.Timedelta(days=days))
        if not use_risk and indicator.column == "puell_multiple":
            st.caption(
                "Potential undervaluation in green · potential overvaluation in red. "
                "Read the bands against the Puell Multiple axis on the right."
            )
        if not use_risk and indicator.column in ("lth_sopr", "price_to_sma_200w", "sth_mvrv"):
            st.caption(
                "Green indicates potential undervaluation and red indicates potential overvaluation. "
                "Read the indicator on the right axis. These zones provide historical context."
            )
        visible = history.loc[first:]
        show_price = price_visibility != "Hide"
        scale = "linear" if price_scale == "Linear" else "log"
        if use_risk:
            render_component_risk(visible, indicator.column, show_price, scale)
        else:
            if indicator.column == "mvrv_z" and visible["mvrv_z"].max() > 20:
                st.caption("Early spikes compress the raw scale. Zoom in or select a shorter range for detail.")
            st.plotly_chart(
                _history_chart(visible, traces, indicator.title, show_price=show_price, price_scale=scale),
                width="stretch",
            )
        retrieved_at = history.attrs["retrieved_at"]
        st.caption(f"Source: Bitview · Retrieved {retrieved_at:%Y-%m-%d %H:%M UTC}.")

    st.subheader("How it works")
    st.write(indicator.explanation)
    source = "Bitview series" if new_metric else "Glassnode reference"
    st.markdown(f"[{source}]({indicator.reference})")
    if indicator.usage:
        st.subheader("How to read it")
        st.markdown(indicator.usage)


def _raw_suffix(column):
    return {"mvrv_z": "", "percent_supply_in_profit": "%"}.get(column, "×")


def risk_selector(history, column, raw_option):
    ranks = history[f"{column}_percentile"]
    latest = history[column].last_valid_index()
    if latest is not None:
        rank = ranks.at[latest]
        risk = f"{rank / 100:.4f} · {risk_label(rank / 100)}" if pd.notna(rank) else "Insufficient history"
        value = f"{history.at[latest, column]:,.3f}{_raw_suffix(column)}"
        st.markdown(f"**BEC risk · {risk}** · {COMPONENTS[column]} {value} · {latest:%Y-%m-%d} UTC")
    options = ["BEC risk (0–1)", raw_option]
    return st.segmented_control(
        "Metric", options, default=options[0] if ranks.notna().any() else raw_option, help=RISK_USAGE,
    ) == options[0]


def render_component_risk(visible, column, show_price, scale):
    start = visible[f"{column}_percentile"].first_valid_index()
    if start is None:
        st.info("Insufficient history for risk in this range. Select the raw view to see the observations.")
        return
    if start > visible.index[0]:
        st.caption(f"Risk starts on {start:%Y-%m-%d} UTC when four-year coverage reaches 80%.")
    st.plotly_chart(risk_chart(visible.loc[start:], show_price, scale, column=column), width="stretch")


def risk_chart(history, show_price, price_scale, *, column=None):
    if column is None:
        risk, name = history["macro_risk"], "Macro On-Chain Risk"
        raw, hover = None, "%{y:.3f}"
    else:
        risk = history[f"{column}_percentile"] / 100
        name = f"{COMPONENTS[column]} Risk"
        raw = history[column]
        hover = "%{y:.4f} · Raw %{customdata:,.3f}" + _raw_suffix(column)
    figure = make_subplots(specs=[[{"secondary_y": True}]])
    if show_price:
        figure.add_trace(go.Scattergl(
            x=history.index, y=history["price"], mode="lines", name="BTC/USD",
            line=dict(color="#377acf", width=1.6), hovertemplate="$%{y:,.2f}",
        ), secondary_y=False)
    figure.add_trace(go.Scattergl(
        x=history.index, y=risk, mode="lines", name=name,
        customdata=raw,
        line=dict(color="#803a93", width=2), connectgaps=False,
        hovertemplate=hover,
    ), secondary_y=True)
    for i, (low, label, color) in enumerate(ZONES):
        high = ZONES[i + 1][0] if i + 1 < len(ZONES) else 1
        if color:
            figure.add_hrect(y0=low, y1=high, fillcolor=color, opacity=0.21,
                             line_width=0, layer="below", secondary_y=True)
        figure.add_annotation(
            xref="paper", x=0, xanchor="right", xshift=-56 if show_price else -8, yref="y2", y=(low + high) / 2,
            text=label.replace(" ", "<br>"),
            showarrow=False, font=dict(size=11),
        )
    figure.update_yaxes(type=price_scale, visible=show_price, tickprefix="$", showgrid=False,
                        minorloglabels="none", secondary_y=False)
    figure.update_yaxes(range=[0, 1], dtick=0.1, title_text="Risk", secondary_y=True)
    figure.update_layout(height=570, hovermode="x unified", legend=dict(orientation="h"),
                         margin=dict(l=148 if show_price else 103, r=12, t=22, b=24))
    return figure


def _history_chart(
    history: pd.DataFrame,
    traces: dict[str, str],
    title: str,
    *,
    show_price: bool,
    price_scale: str,
) -> go.Figure:
    figure = make_subplots(specs=[[{"secondary_y": True}]])
    is_z = "mvrv_z" in traces
    terminal = "terminal_price_ratio" in traces
    suffix = "" if is_z else "×"
    is_puell = "puell_multiple" in traces
    if "mvrv" in traces:
        _add_mvrv_extremes(figure, history["mvrv"])
    elif "lth_sopr" in traces:
        daily, average = history["lth_sopr_24h"], history["lth_sopr"]
        _add_stems(figure, history[list(traces)], (
            ("7-day SMA < 0.50×", "#169765", average[average < 0.5]),
            ("Daily ≥ 10×", "#dc3545", daily[daily >= 10]),
        ))
    elif "price_to_sma_200w" in traces:
        ratio = history["price_to_sma_200w"]
        rank = history["price_to_sma_200w_percentile"].where(ratio > 1.2)
        _add_stems(figure, history[list(traces)], (
            ("Watch ≤ 1.20×", "#76d7ac", ratio[(ratio > 1) & (ratio <= 1.2)]),
            ("Strong ≤ 1.00×", "#21aa73", ratio[(ratio > 0.8) & (ratio <= 1)]),
            ("Extreme ≤ 0.80×", "#006344", ratio[ratio <= 0.8]),
            ("Watch ≥ P80", "#ff9c91", ratio[(rank >= 80) & (rank < 90)]),
            ("Strong ≥ P90", "#ef4654", ratio[(rank >= 90) & (rank < 95)]),
            ("Extreme ≥ P95", "#a30736", ratio[rank >= 95]),
        ))
    for column, label in traces.items():
        color = {"puell_multiple": "#5651b8", "lth_sopr_24h": "#8192a3"}.get(column, "#168784")
        values = history[column]
        figure.add_trace(
            go.Scattergl(
                x=history.index, y=values if is_z else values.where(values > 0),
                name="BTC / Terminal Price" if terminal else label, mode="lines",
                line=dict(color=color, width=2 if is_puell else 1.5), hovertemplate="%{y:.3f}" + suffix,
            ),
            secondary_y=True,
        )
    if not {"mctc", "rhodl_ratio"}.intersection(traces):
        figure.add_hline(y=0 if is_z else 1, line_color="#8994a0", line_dash="dot", secondary_y=True)
    if terminal:
        title = "BTC / Terminal Price"
        figure.add_trace(go.Scattergl(
            x=history.index, y=history["terminal_price"], name="Terminal Price (USD)",
            mode="lines", line=dict(color="#6350b5", width=1.6), hovertemplate="$%{y:,.2f}",
        ), secondary_y=False)
    if is_puell:
        _add_puell_zones(figure, history["puell_multiple"])
    elif "sth_mvrv" in traces:
        ratio = history["sth_mvrv"]
        bounds = [0.8, 1.2, *ratio[ratio > 0]]
        floor, ceiling = min(bounds) / 1.25, max(bounds) * 1.25
        for lower, upper, level, color, anchor in (
            (floor, 0.8, 0.8, "#13785a", "left"),
            (1.2, ceiling, 1.2, "#b63543", "right"),
        ):
            figure.add_hrect(
                y0=lower, y1=upper, fillcolor=color, opacity=0.2,
                line_width=0, layer="below", secondary_y=True,
            )
            sign = "≤" if anchor == "left" else "≥"
            figure.add_annotation(
                xref="paper", x=0 if anchor == "left" else 1, xanchor=anchor,
                yref="paper", y=1.02, yanchor="bottom", showarrow=False,
                text=f"STH-MVRV {sign} {level:.2f}×", bgcolor=color,
                borderpad=3, font=dict(color="white", size=11),
            )
            figure.add_hline(y=level, line_color=color, line_width=1.5, layer="below", secondary_y=True)
        figure.update_yaxes(range=[log10(floor), log10(ceiling)], secondary_y=True)
    if show_price:
        price = history["price"]
        figure.add_trace(
            go.Scattergl(
                x=history.index, y=price.where(price > 0),
                name="BTC/USD", mode="lines",
                line=dict(color="#697789" if is_puell else "#c17427", width=1.5),
                opacity=0.7 if is_puell else 1,
                hovertemplate="$%{y:,.2f}",
            ),
            secondary_y=False,
        )
    figure.update_yaxes(
        title_text="BTC/USD (log)" if price_scale == "log" else "BTC/USD",
        type=price_scale, minorloglabels="complete", visible=show_price or terminal,
        showgrid=not is_puell, secondary_y=False,
    )
    figure.update_yaxes(
        title_text=title if is_z else f"{title} (log)", type="linear" if is_z else "log", ticksuffix=suffix,
        showgrid=False, minorloglabels="complete", secondary_y=True,
    )
    figure.update_xaxes(title_text="Date (UTC)")
    figure.update_layout(
        height=600 if is_puell else 530,
        margin=dict(l=12, r=16, t=46 if "sth_mvrv" in traces else 25, b=24),
        hovermode="x unified", legend=dict(orientation="h"),
    )
    return figure


def _add_puell_zones(figure: go.Figure, ratio: pd.Series) -> None:
    low, high = PUELL_LOW_LEVELS, PUELL_HIGH_LEVELS
    bounds = [low[-1], high[-1], *ratio[ratio.gt(0)]]
    floor, ceiling = min(bounds) / 1.25, max(bounds) * 1.25
    for edges, color, levels, tiers, sign in (
        ((floor, *reversed(low)), "#13785a", low[::-1], ("Extreme", "Strong", "Watch"), "≤"),
        ((*high, ceiling), "#b63543", high, ("Watch", "Strong", "Extreme"), "≥"),
    ):
        intensities = {"Watch": 0.12, "Strong": 0.21, "Extreme": 0.31}
        for lower, upper, tier, level in zip(edges[:-1], edges[1:], tiers, levels, strict=True):
            figure.add_hrect(
                y0=lower, y1=upper, fillcolor=color, opacity=intensities[tier],
                line_width=0, layer="below", secondary_y=True,
            )
            figure.add_annotation(
                # Plotly annotation coordinates on a log axis use log10 units.
                xref="paper", x=0.01, xanchor="left",
                yref="y2", y=(log10(lower) + log10(upper)) / 2,
                text=f"{tier} {sign} {level:g}×", showarrow=False,
                bgcolor=color, borderpad=3, font=dict(color="white", size=11),
            )
        for level in levels:
            is_reference = level in (low[1], high[-1])
            figure.add_hline(
                y=level, line_color=color, line_dash="solid" if is_reference else "dot",
                line_width=2 if is_reference else 1,
                opacity=0.65, layer="below", secondary_y=True,
            )
    figure.update_yaxes(range=[log10(floor), log10(ceiling)], secondary_y=True)


def _add_mvrv_extremes(figure: go.Figure, ratio: pd.Series) -> None:
    positive = ratio[ratio.gt(0)]
    if positive.empty:
        return

    bands = (
        ("MVRV < 0.8×", "#3285d4", positive < 0.8),
        ("0.8× ≤ MVRV < 1.0×", "#2ba881", (positive >= 0.8) & (positive < 1.0)),
        ("2.4× < MVRV ≤ 3.2×", "#e79a28", (positive > 2.4) & (positive <= 3.2)),
        ("MVRV > 3.2×", "#e66362", positive > 3.2),
    )
    _add_stems(figure, ratio.to_frame(), [
        (label, color, positive[mask]) for label, color, mask in bands
    ])


def _add_stems(
    figure: go.Figure, curves: pd.DataFrame, bands: list | tuple,
) -> None:
    positive = curves.where(curves > 0).stack()
    if positive.empty:
        return
    # A positive floor places the stems at the chart base on the logarithmic axis.
    bottom = log10(min(positive.min(), 1.0)) - 0.06
    top = log10(max(positive.max(), 1.0)) + 0.06
    floor = 10 ** bottom
    for label, color, values in bands:
        readings = values[values > 0]
        if readings.empty:
            continue
        x, y = [], []
        for day, value in readings.items():
            x.extend((day, day, None))
            y.extend((floor, value, None))
        figure.add_trace(
            go.Scattergl(
                x=x, y=y, name=label, mode="lines", hoverinfo="skip",
                line=dict(color=color, width=1.5), opacity=0.65,
            ),
            secondary_y=True,
        )
    figure.update_yaxes(range=[bottom, top], secondary_y=True)
