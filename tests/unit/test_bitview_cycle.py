from unittest.mock import Mock, call

import pandas as pd
import pytest
import requests

from bec.market_indicators.bitview_cycle import fetch_bitview_cycle_history
from bec.market_indicators.supply_profit_loss import BitviewError, BitviewRateLimitError


def _bitview_session():
    dates = pd.date_range("2020-01-05", periods=200 * 7 + 7)
    count = len(dates)
    vectors = [
        ("Date", dates.strftime("%Y-%m-%d").tolist()),
        ("Dollars", [10.0] * count),
        ("Multiple", [2.0] * count),
        ("Multiple", [3.0] * count),
        ("Multiple", [4.0] * count),
        ("Multiple", [5.0] * count),
    ]
    payload = [
        {"index": "day1", "start": 4021, "end": 4021 + count, "type": unit, "data": data}
        for unit, data in vectors
    ]
    session = Mock()
    session.get.return_value.status_code = 200
    session.get.return_value.json.side_effect = [payload[:2], payload[2:]]
    return dates.tz_localize("UTC"), payload, session


def test_cycle_history_uses_verified_series_and_calculates_closed_days():
    dates, payload, session = _bitview_session()
    payload[4]["data"][-3] = None
    payload[2]["data"][-2] = "invalid"
    payload[3]["data"][-1] = 999

    history = fetch_bitview_cycle_history(
        as_of=dates[-1],
        lookback_years=1,
        thresholds={"mvrv": (1.0, 2.0, 3.5)},
        session=session,
    )

    assert session.get.call_args_list == [
        call(
            "https://bitview.space/api/series/bulk",
            params={
                "series": series,
                "index": "day1",
                "start": "0",
                "end": dates[-1].date().isoformat(),
            },
            timeout=15,
        )
        for series in ("date,price", "mvrv,puell_multiple,lth_sopr_24h,sth_mvrv")
    ]
    assert history.index[-1] == dates[-2]
    assert history.attrs["source"] == "bitview"
    assert history.attrs["retrieved_at"].utcoffset().total_seconds() == 0
    assert history.iloc[-1]["price_to_sma_200w"] == 1
    assert history.iloc[-1]["puell_multiple"] == 3
    assert history.iloc[-1]["puell_multiple_percentile"] == 50
    assert history.iloc[-1]["sth_mvrv"] == 5
    assert history.iloc[-2]["mvrv_threshold_risk"] == 50
    assert pd.isna(history.iloc[-1]["mvrv_percentile"])
    assert history.iloc[-1]["lth_sopr_24h"] == 4
    assert pd.isna(history.iloc[-1]["lth_sopr"])
    assert history.iloc[-4]["lth_sopr"] == 4


@pytest.mark.parametrize("corruption", ["shifted", "duplicate_date", "bad_date", "bad_type"])
def test_cycle_history_rejects_misaligned_or_invalid_metadata(corruption):
    _, payload, session = _bitview_session()
    if corruption == "shifted":
        payload[2]["start"] += 1
        payload[2]["end"] += 1
    elif corruption == "duplicate_date":
        payload[0]["data"][1] = payload[0]["data"][0]
    elif corruption == "bad_date":
        payload[0]["data"][0] = "unknown"
    else:
        payload[1]["type"] = "Multiple"

    with pytest.raises(BitviewError, match="metadata|dates"):
        fetch_bitview_cycle_history(session=session)


def test_cycle_history_reports_rate_limits_and_network_failures():
    _, _, session = _bitview_session()
    session.get.return_value.status_code = 429
    with pytest.raises(BitviewRateLimitError):
        fetch_bitview_cycle_history(session=session)

    session.get.side_effect = requests.Timeout
    with pytest.raises(BitviewError, match="request failed"):
        fetch_bitview_cycle_history(session=session)


def test_incremental_history_survives_restart_and_requests_only_missing_days(monkeypatch, tmp_path):
    import sqlite3

    from bec.db.bitcoin_cycle_schema import create_bitcoin_cycle_history, create_bitcoin_macro_history
    from bec.market_indicators.bitview_cycle import (
        load_local_bitcoin_cycle_history,
        update_bitview_cycle_history,
    )
    from bec.utils import database

    dates, payload, session = _bitview_session()
    database_path = tmp_path / "bitcoin-cycle.db"
    first_today, second_today = dates[-3], dates[-1]
    expected_new_days = 2

    with sqlite3.connect(database_path) as connection:
        create_bitcoin_cycle_history(connection)
        create_bitcoin_macro_history(connection)
        monkeypatch.setattr(database._thread_local, "conn", connection, raising=False)

        assert update_bitview_cycle_history(as_of=first_today, session=session) == len(dates) - 3
        assert session.get.call_count == 2
        assert all(call.kwargs["params"]["start"] == "0" for call in session.get.call_args_list)

    connection.close()
    with sqlite3.connect(database_path) as connection:
        monkeypatch.setattr(database._thread_local, "conn", connection)
        offline = Mock()
        assert update_bitview_cycle_history(as_of=first_today, session=offline) == 0
        offline.get.assert_not_called()
        assert load_local_bitcoin_cycle_history(as_of=first_today).index[-1] == dates[-4]

        recent = Mock()
        recent.get.return_value.status_code = 200
        recent.get.return_value.json.return_value = [
            {**vector, "start": vector["end"] - 3, "end": vector["end"] - 1,
             "data": vector["data"][-3:-1]}
            for vector in payload
        ]
        assert update_bitview_cycle_history(as_of=second_today, session=recent) == expected_new_days
        recent.get.assert_called_once()
        assert recent.get.call_args.kwargs["params"] == {
            "series": "date,price,mvrv,puell_multiple,lth_sopr_24h,sth_mvrv",
            "index": "day1",
            "start": first_today.date().isoformat(),
            "end": second_today.date().isoformat(),
        }

        history = load_local_bitcoin_cycle_history(as_of=second_today)
        assert len(history) == len(dates) - 1
        assert history.index[-1] == dates[-2]
        assert history.iloc[-1]["price_to_sma_200w"] == 1
        assert history.iloc[-1]["lth_sopr"] == 4
        assert history.iloc[-1]["mvrv_percentile"] == 50
        assert database.insert_bitcoin_cycle_observations(history.iloc[-2:]) == 0
        assert database.get_latest_bitcoin_cycle_date() == dates[-2].date().isoformat()

        assert update_bitview_cycle_history(as_of=second_today, session=offline) == 0
        offline.get.assert_not_called()
    connection.close()


@pytest.mark.parametrize("error, expected_exit", [(None, 0), (BitviewError("HTTP 503"), 1)])
def test_run_daily_update_reports_the_refresh_result(monkeypatch, capsys, error, expected_exit):
    from datetime import timezone

    from bec.market_indicators import bitview_cycle

    update = Mock(return_value=2, side_effect=error)
    monkeypatch.setattr(bitview_cycle, "update_bitview_cycle_history", update)

    macro = Mock(return_value=0)
    monkeypatch.setattr(bitview_cycle, "update_bitview_macro_history", macro)
    assert bitview_cycle.run_daily_update() == expected_exit
    macro.assert_called_once()
    update.assert_called_once()
    assert update.call_args.kwargs["as_of"].tzinfo == timezone.utc
    expected_message = "2 new UTC day(s)" if error is None else "refresh failed"
    assert expected_message in capsys.readouterr().out
