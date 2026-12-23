"""Bitcoin macro score views and user preferences."""

import json
import sqlite3

import pandas as pd
import streamlit as st

from bec.market_indicators.cycle_pages import (
    CYCLE_INDICATORS, chart_controls, load_cycle_history, render_history_setup, risk_chart, utc_today,
)
from bec.market_indicators.macro_risk import COMPONENTS, DEFAULT_COMPONENTS, ZONES, component_ranks, macro_score, risk_label
from bec.page_config import configure_page
from bec.utils import database


ROUTES = {item.column: item.url_path for item in CYCLE_INDICATORS}
ROUTES["percent_supply_in_profit"] = "bitcoin_supply_profit_loss"


def score_text(score: float) -> str:
    """Keep the displayed number on the correct side of each boundary."""
    rounded = f"{score:.3f}"
    if risk_label(float(rounded)) != risk_label(score):
        return f"< {rounded}"
    return rounded


def risk_group(score: float) -> str:
    if score < 0.30:
        return "Low"
    if score < 0.70:
        return "Neutral"
    return "High"


def render_levels(score: float) -> None:
    readings = (
        "The combined reading is near the low end of the historical scale.",
        "Low readings carry substantial weight across the index.",
        "The balance of readings leans low.",
        "Check for opposing readings that offset each other.",
        "The balance of readings leans high.",
        "Elevated readings carry substantial weight across the index.",
        "The combined reading is near the high end of the historical scale.",
    )
    st.html("""
    <style>
    .st-key-risk_guide table {width:100%}
    .st-key-risk_guide tr:has(strong) {background:color-mix(in srgb,#6685ff 12%,transparent)}
    @media (max-width: 650px) {
      .st-key-risk_guide thead {display:none}
      .st-key-risk_guide tr {display:block;padding:0.5rem 0;border-bottom:1px solid #8885}
      .st-key-risk_guide td {display:block;padding:0;border:none}
      .st-key-risk_guide td:nth-child(2) {font-weight:600}
    }
    </style>
    """)
    with st.expander("How to read risk levels", expanded=False):
        rows = ["| Macro risk | Level | How to read it |", "|---|---|---|"]
        for i, ((low, label, _), explanation) in enumerate(zip(ZONES, readings, strict=True)):
            upper = f"< {ZONES[i + 1][0]:.2f}" if i + 1 < len(ZONES) else "≤ 1.00"
            if label == risk_label(score):
                label = f"**{label}** :blue-badge[Current]"
            rows.append(f"| {low:.2f} ≤ R {upper} | {label} | {explanation} |")
        with st.container(key="risk_guide"):
            st.markdown("\n".join(rows))
        st.caption(
            "Bitview · BEC averages the selected daily percentiles against the preceding four years "
            "with at least 80% coverage. Gaps indicate missing components. The score measures "
            "relative valuation, not the probability of a loss."
        )


def render_risk_scale(score: float) -> None:
    stops = []
    for i, (low, _, color) in enumerate(ZONES):
        high = ZONES[i + 1][0] if i + 1 < len(ZONES) else 1
        stops.append(f"{color or '#94a3b8'} {low:.0%} {high:.0%}")
    bands = ", ".join(stops)
    st.html(f"""
        <div style="background:linear-gradient(to right,{bands});height:8px;
            border-radius:5px;margin:6px;position:relative" aria-hidden="true">
            <div style="position:absolute;left:{score*100}%;top:-4px;transform:translateX(-50%);
                background:currentColor;border:2px solid var(--st-background-color);
                width:6px;height:16px;border-radius:4px"></div>
        </div>""")


def _selection_key():
    username = st.session_state.get("username") or ""
    return f"macro_onchain_components:{username}"


def _load_selection():
    key = _selection_key()
    if not database.setting_exists(key):
        return DEFAULT_COMPONENTS
    try:
        saved = json.loads(database.get_setting(key))
    except (ValueError, TypeError):
        return DEFAULT_COMPONENTS
    if not isinstance(saved, list):
        return DEFAULT_COMPONENTS
    selected = tuple(name for name in COMPONENTS if name in saved)
    return DEFAULT_COMPONENTS if saved and not selected else selected


def selected_components():
    return st.session_state.get("macro_selection", DEFAULT_COMPONENTS)


def _update_selection(editor_key):
    selected = set(_load_selection())
    for index, changes in st.session_state[editor_key]["edited_rows"].items():
        key = tuple(COMPONENTS)[int(index)]
        if changes["Include"]:
            selected.add(key)
        else:
            selected.discard(key)
    try:
        database.set_setting(_selection_key(), json.dumps([key for key in COMPONENTS if key in selected]))
    except sqlite3.Error:
        st.error("Could not save your selection. Please try again.")
        del st.session_state[editor_key]


def selected_history(today):
    st.session_state.macro_selection = _load_selection()
    history = load_cycle_history(today)
    if history.empty:
        return history
    return history.assign(macro_risk=macro_score(history, selected_components()))


def render_score(history, today, *, overview=False):
    selected = selected_components()
    if not selected:
        st.info("Select at least one indicator in Macro On-Chain Risk → Contributions.")
        return None
    last = history["macro_risk"].last_valid_index()
    if last is not None and not overview:
        score = history.at[last, "macro_risk"]
        label = risk_label(score)
        accent = next(color for _, name, color in ZONES if name == label) or "#8292ae"
        st.html(f"""
        <style>
        .st-key-macro_summary {{
            border-left: 5px solid {accent};
            background: linear-gradient(105deg, color-mix(in srgb, {accent} 10%, transparent), transparent);
        }}
        </style>
        """)
        with st.container(key="macro_summary", border=True):
            left, right = st.columns(2, vertical_alignment="center")
            with left:
                st.metric("Macro On-Chain Risk", score_text(score))
                st.caption(f"{last:%Y-%m-%d} UTC · {len(selected)} equally weighted · Experimental BEC model")
            with right:
                st.markdown(f"**{label}**")
                render_risk_scale(score)
                with st.container(horizontal=True, horizontal_alignment="distribute"):
                    st.caption("0 · Low risk", width="content")
                    st.caption("1 · High risk", width="content")
    elif last is None:
        st.info("Macro On-Chain Risk needs all selected percentiles on the same UTC day.")
    yesterday = pd.Timestamp(today) - pd.Timedelta(days=1)
    if last != yesterday:
        current = history.reindex([yesterday])
        ranks = component_ranks(current)[list(selected)].iloc[0]
        missing, warming = [], []
        for key in ranks[ranks.isna()].index:
            group = missing if pd.isna(current.at[yesterday, key]) else warming
            group.append(COMPONENTS[key])
        st.warning(f"{yesterday:%Y-%m-%d} UTC · {ranks.count()}/{len(selected)} components ready")
        if missing:
            st.caption("Missing readings · " + ", ".join(missing))
        if warming:
            st.caption("Insufficient four-year coverage · " + ", ".join(warming))
    return last


def render_macro_page():
    configure_page(page_title="Macro On-Chain Risk")
    st.header("Bitcoin Macro On-Chain Risk")
    today = utc_today()
    history = selected_history(today)
    if history.empty:
        render_history_setup(today, include_supply=True)
        return
    last = render_score(history, today)
    if history.index[-1] < pd.Timestamp(today) - pd.Timedelta(days=1) or any(
        history.attrs.get(key) for key in ("macro_incomplete", "cycle_empty", "supply_missing", "cycle_delayed")
    ):
        render_history_setup(today, include_supply=True)
    if last is not None:
        period, scale, visibility = chart_controls()
        first = history["macro_risk"].first_valid_index()
        if period != "all":
            first = max(first, last - pd.Timedelta(days=int(period[:-1])))
        st.plotly_chart(risk_chart(history.loc[first:last], visibility == "Show",
                                   "linear" if scale == "Linear" else "log"), width="stretch")
        render_levels(history.at[last, "macro_risk"])
    render_contributions(history, last)


def render_contributions(history, last):
    with st.container(border=True):
        with st.container(horizontal=True, horizontal_alignment="distribute", vertical_alignment="center"):
            st.subheader("Contributions", width="content")
            if last is not None:
                st.badge(f"{last:%Y-%m-%d} UTC", color="gray")
        st.caption("Your selection is saved automatically and applies to the full chart. Each selected indicator has equal weight. Contribution = BEC risk × weight.")
        render_component_table(history, last, contributions=True)


def render_component_table(history, last, *, contributions=False, other=False):
    """Use a common close when possible, otherwise date each available reading."""
    if other:
        indicators = {item.column: item.title for item in CYCLE_INDICATORS if item.column not in COMPONENTS}
        ranks = pd.DataFrame({key: history[f"{key}_percentile"] for key in indicators})
    else:
        indicators = COMPONENTS
        ranks = component_ranks(history)
    selected = selected_components()
    labels = {}
    rows = []
    for key, label in indicators.items():
        day = last if last is not None else history[key].last_valid_index()
        link = f"./{ROUTES[key]}"
        labels[link] = label
        suffix = {"mvrv_z": "", "percent_supply_in_profit": "%"}.get(key, "×")
        if day is not None and pd.isna(history.at[day, key]):
            day = None
        rank = ranks.at[day, key] if day is not None else None
        trend = ranks[key].reindex(pd.date_range(end=day, periods=30)) if day is not None else None
        level = "Unavailable" if day is None else "Insufficient history"
        if pd.notna(rank):
            level = risk_group(rank / 100)
        row = {
            "Indicator": link,
            "Value": f"{history.at[day, key]:,.3f}{suffix}" if day is not None else "—",
            "Trend": trend.tolist() if trend is not None and trend.notna().all() else [],
        }
        if contributions:
            row["Percentile"] = rank
        risk = rank / 100 if pd.notna(rank) else None
        row.update(Risk=risk, Level=[level])
        if contributions:
            included = key in selected
            weight = 1 / len(selected) if included else 0
            row.update(Include=included, Weight=f"{weight:.2%}",
                       Contribution=risk * weight if last is not None and included else (None if included else 0.0))
        elif last is None:
            row["Date (UTC)"] = f"{day:%Y-%m-%d}" if day is not None else "—"
        rows.append(row)

    table = pd.DataFrame(rows).style.format({"Indicator": labels.get})
    columns = {
        "Indicator": st.column_config.LinkColumn(width=178),
        "Trend": st.column_config.AreaChartColumn(
            "30d trend", color="auto-inverse", width=140,
            help="Daily percentile over 30 days. Blank if any day is missing.",
        ),
        "Value": st.column_config.TextColumn("Raw value" if contributions else "Value"),
        "Percentile": st.column_config.NumberColumn(format="%.2f"),
        "Risk": st.column_config.ProgressColumn(
            "BEC risk (0–1)" if contributions else "Risk",
            min_value=0, max_value=1, format="%.4f", color="#6472da", width=150,
        ),
        "Level": st.column_config.MultiselectColumn(
            options=["Low", "Neutral", "High", "Unavailable", "Insufficient history"],
            color=["green", "gray", "red", "gray", "gray"],
            help="Low below the 30th percentile, high from the 70th percentile.",
        ),
        "Contribution": st.column_config.NumberColumn(format="%.5f"),
    }
    options = dict(hide_index=True, width="stretch", row_height=42, column_config=columns)
    if contributions:
        columns["Include"] = st.column_config.CheckboxColumn(width=78, required=True)
        editor_key = "macro_editor_" + "_".join(selected)
        st.data_editor(
            table, key=editor_key, on_change=_update_selection, args=(editor_key,),
            column_order=["Include", *[name for name in rows[0] if name != "Include"]],
            disabled=[name for name in rows[0] if name != "Include"], **options,
        )
    else:
        st.dataframe(table, **options)
