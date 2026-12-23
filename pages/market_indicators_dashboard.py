"""Daily Market Analysis overview."""

import pandas as pd
import streamlit as st

from bec.market_indicators.cycle_pages import (
    CYCLE_INDICATORS, render_history_setup, utc_today,
)
from bec.market_indicators.macro_page import (
    selected_components, selected_history, render_component_table, render_risk_scale, render_score, risk_group, score_text,
)
from bec.market_indicators.macro_risk import component_ranks, risk_label
from bec.market_indicators.summary import get_market_indicator_summaries
from bec.page_config import configure_page


COLORS = {"Low": "green", "Neutral": "gray", "High": "red"}


def _cards(history, last, risks):
    score = history.at[last, "macro_risk"]
    group = risk_group(score)
    counts = risks.map(risk_group).value_counts()
    recent = history.loc[last - pd.Timedelta(days=29):last]
    st.caption(f"Bitview · Daily close {last:%Y-%m-%d} UTC · 30-day trends")
    with st.container(key="market_cards"):
        cards = st.columns(4, gap="small")
        for card, column, label, value in (
            (cards[0], "price", "BTC Price", f"${history.at[last, 'price']:,.0f}"),
            (cards[1], "macro_risk", "Macro On-Chain Risk", score_text(score)),
        ):
            series = recent[column]
            card.metric(label, value, border=True, height=160, chart_type="area",
                        chart_data=series.tolist() if len(series) > 1 and series.notna().all() else None)
        with cards[2].container(border=True, height=160):
            st.markdown(":small[Market Valuation]")
            st.markdown(f"**{risk_label(score)}**")
            render_risk_scale(score)
        with cards[3].container(border=True, height=160):
            st.markdown(":small[Risk Alignment]", help=(
                "Each selected indicator counts once. Low is below 0.30, high starts at 0.70. "
                "The count matches the weighted index’s group. Indicators can be correlated."
            ))
            st.markdown(f"**{counts.get(group, 0)} of {len(risks)} {group.lower()}**")
            st.markdown(" · ".join(
                f":{color}[{counts.get(name, 0)} {name.lower()}]" for name, color in COLORS.items()
            ))


def _supply_table(signals):
    rows = []
    for item in signals:
        status = ("Hit" if item.hit else "Not hit") if item.available else "Unavailable"
        rows.append({
            "Signal": f".{item.detail_url}",
            "Date (UTC)": item.latest_date,
            "Current": item.current,
            "Trend": list(item.trend),
            "Reference": item.reference,
            "Progress": item.progress_pct if item.available else None,
            "Status": [status],
        })
    # Both signals share a URL, so format their link labels by row.
    table = pd.DataFrame(rows).style
    for index, item in enumerate(signals):
        table.format(lambda _, label=item.signal_group: label, subset=([index], ["Signal"]))
    st.dataframe(
        table, hide_index=True, width="stretch", row_height=42,
        column_config={
            "Signal": st.column_config.LinkColumn(),
            "Current": st.column_config.TextColumn(width=210),
            "Trend": st.column_config.AreaChartColumn(
                "30d trend", color="auto-inverse", width=140,
                help="Top tracks supply in profit. Bottom tracks supply in loss. Requires 30 consecutive days.",
            ),
            "Progress": st.column_config.ProgressColumn(
                min_value=0, max_value=100, format="%.2f%%", color="#6472da", width=150,
                help="Progress toward the signal threshold.",
            ),
            "Status": st.column_config.MultiselectColumn(
                options=["Hit", "Not hit", "Unavailable"], color=["orange", "blue", "gray"],
            ),
        },
    )


def _render_cycle_indicators():
    today = utc_today()
    history = selected_history(today)
    if history.empty:
        render_history_setup(today, include_supply=True)
        return
    last = render_score(history, today, overview=True)
    if last is not None:
        risks = component_ranks(history.loc[[last]])[list(selected_components())].iloc[0] / 100
        _cards(history, last, risks)
    if any(history.attrs.get(key) for key in ("macro_incomplete", "cycle_delayed", "supply_missing")):
        render_history_setup(today, include_supply=True)
    with st.container(border=True):
        with st.container(horizontal=True, vertical_alignment="center", horizontal_alignment="distribute"):
            st.subheader("On-Chain Metrics", width="content")
            st.markdown("[Risk history and contributions ↗](./bitcoin_macro_onchain_risk)", width="content")
        render_component_table(history, last)
    with st.expander("Other indicators"):
        render_component_table(history, last, other=True)


configure_page(page_title="Market Indicators")
st.header("Market Indicators")
st.html("""
<style>
.st-key-market_cards [data-testid="stColumn"]:first-child {--trend:#4482df}
.st-key-market_cards [data-testid="stColumn"]:nth-child(2) {--trend:#8972ed}
.st-key-market_cards .mark-line path {stroke:var(--trend)}
.st-key-market_cards .mark-area path {fill:var(--trend);fill-opacity:0.14}
.st-key-market_cards [data-testid="stMarkdownContainer"] strong {font-size:1.15rem}
@media (max-width: 1200px) {
  .st-key-market_cards [data-testid="stColumn"] {min-width: min(100%, 235px); flex: 1 1 42%}
}
</style>
""")
_render_cycle_indicators()

signals = get_market_indicator_summaries()
hits = sum(item.available and item.hit for item in signals)
with st.expander(f"Supply signals · {hits} active"):
    if signals:
        _supply_table(signals)
    else:
        st.info("No supply signals are configured yet.")
