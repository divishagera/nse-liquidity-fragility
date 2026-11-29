"""Stress regimes (PLAN Phase 7): drawdowns, episodes, VIX flag, event dates and splits."""

from datetime import date, timedelta

import pandas as pd
import pytest

from lf.config import load_yaml
from lf.regimes import label

DAYS = [date(2020, 1, 1) + timedelta(k) for k in range(40)]


def frame(closes):
    return pd.DataFrame({"date": DAYS[: len(closes)], "close": closes})


def test_drawdown_from_the_running_peak():
    dd = label.drawdown(pd.Series([100.0, 110, 99, 88, 121]))
    assert dd["peak"].tolist() == [100, 110, 110, 110, 121]
    assert dd["drawdown"].tolist() == pytest.approx([0, 0, -0.1, -0.2, 0])


# Day 1 is a one-day breach; days 17-22 and 26-30 are breaches 3 days apart (one episode).
CLOSES = [100.0, 89] + [95] * 15 + [89] * 6 + [95] * 3 + [85] * 5 + [101]


def test_episodes_merge_short_gaps_and_drop_blips():
    ep = label.episodes(frame(CLOSES)["date"], frame(CLOSES)["close"], label.Rules())
    assert ep["breach_days"].tolist() == [1, 11]
    assert ep["qualifies"].tolist() == [False, True]
    blip, main = ep.iloc[0], ep.iloc[1]
    assert blip["first_breach"] == DAYS[1]
    assert (main["first_breach"], main["last_breach"], main["trough_date"]) == (
        DAYS[17],
        DAYS[30],
        DAYS[26],
    )
    assert main["max_drawdown"] == pytest.approx(-0.15)


def test_a_wider_gap_splits_episodes():
    rules = label.Rules(episode_max_gap=2, episode_min_days=5)
    ep = label.episodes(frame(CLOSES)["date"], frame(CLOSES)["close"], rules)
    assert ep["breach_days"].tolist() == [1, 6, 5]
    assert ep["qualifies"].tolist() == [False, True, True]


def test_vix_flag_uses_only_earlier_days():
    vix = pd.Series([10.0, 12, 14, 16, 18, 17, 30])
    out = label.vix_flag(vix, label.Rules(vix_window=5, vix_quantile=0.8, vix_min_periods=5))
    # Day 5: p80 of 10,12,14,16,18 = 16 + 0.2*2 = 16.4 < 17. Day 6: of 12,14,16,17,18 = 17.2 < 30.
    assert out["vix_p80"].round(2).tolist()[5:] == [16.4, 17.2]
    assert out["vix_flag"].tolist()[5:] == [True, True]
    assert out["vix_flag"].isna().tolist()[:5] == [True] * 5


def test_date_event_by_drawdown_and_by_news():
    idx = {"nifty50": frame(CLOSES)}
    rules = label.Rules()
    ev = {"name": "x", "method": "drawdown", "index": "nifty50", "search": [DAYS[10], DAYS[39]]}
    assert label.date_event(ev, idx, rules) == (DAYS[17], DAYS[26])
    news = {"name": "y", "method": "news", "index": "nifty50", "news_date": DAYS[3],
            "search": [DAYS[0], DAYS[24]]}  # fmt: skip
    assert label.date_event(news, idx, rules) == (DAYS[3], DAYS[17])  # lowest close by day 24
    with pytest.raises(ValueError, match="no qualifying"):
        label.date_event({**ev, "search": [DAYS[0], DAYS[5]]}, idx, rules)
    # "fall": peak 100 on day 0, trough 85 on day 26 -> starts the session after the peak.
    fall = {"name": "z", "method": "fall", "index": "nifty50", "search": [DAYS[0], DAYS[39]]}
    assert label.date_event(fall, idx, rules) == (DAYS[1], DAYS[26])
    with pytest.raises(ValueError, match="fell only"):
        label.date_event(
            {**fall, "search": [DAYS[2], DAYS[16]]}, {"nifty50": frame([100.0] + [95] * 20)}, rules
        )


def test_no_training_window_overlaps_its_test_event():
    """PLAN Phase 7 acceptance, on the real configs/stress_events.yaml."""
    cfg = load_yaml("stress_events.yaml")
    assert cfg["splits"], "no splits configured"
    assert label.check_splits(cfg["splits"], cfg["events"]) == []
    for s in cfg["splits"].values():
        assert pd.Timestamp(s["train"][1]) < pd.Timestamp(cfg["events"][s["test"]]["start"])


def test_check_splits_reports_an_overlap():
    events = {"e": {"start": "2020-03-06", "end": "2020-03-23"}}
    bad = {"S": {"train": ["2016-01-01", "2020-03-06"], "test": "e"}}
    assert label.check_splits(bad, events) == [
        "S: training ends 2020-03-06, test e starts 2020-03-06"
    ]
    assert label.check_splits({"S": {"train": ["2016-01-01", "2019-12-31"], "test": "zz"}}, events)


def test_regime_table_flags_and_event_labels():
    nifty = frame(CLOSES)
    vix = pd.DataFrame({"date": DAYS[: len(CLOSES)], "close": [15.0] * len(CLOSES)})
    events = {"crash": {"start": DAYS[17], "end": DAYS[26]}}
    out = label.regime_table(nifty, vix, events, label.Rules(vix_min_periods=5))
    assert out["dd_flag"].sum() == 12  # every breach day, blips included
    assert out["dd_episode"].notna().sum() == 14  # days 17-30 of the qualifying episode
    assert out.loc[out["event"] == "crash", "date"].tolist() == DAYS[17:27]
    assert not out["vix_flag"].fillna(False).astype(bool).any()  # flat VIX never exceeds its p80
