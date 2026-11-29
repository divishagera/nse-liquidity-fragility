"""Stress regimes (PLAN Phase 7): rule-based stress flags, drawdown episodes and event dates.

Rule-based flags (proposal §6.5), per trading day:
- dd_flag: NIFTY 50 closes more than 10% below its running peak;
- vix_flag: India VIX closes above the 80th percentile of the previous 250 sessions (only
  where that history exists; VIX starts in July 2010).

Event dates (D-006, D-023). Single-day breaches are common (2021-12-20 is one), so a stress
*episode* is a run of breach days in which consecutive breaches are at most `max_gap` trading
days apart, and it counts only with at least `min_days` breach days. An event starts on the
first breach day of its episode (the same rule for every event) and ends at the episode's
lowest close. Events the NIFTY 50 rule does not flag are dated on the index they concern
(the early-2024 small/mid-cap fall on NIFTY Smallcap 250, from its peak to its trough), or from
the news date to the index's trough (the Adani episode).
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date

import numpy as np
import pandas as pd


@dataclass(frozen=True)
class Rules:
    drawdown_threshold: float = 0.10
    episode_max_gap: int = 10
    episode_min_days: int = 10
    vix_window: int = 250
    vix_quantile: float = 0.80
    vix_min_periods: int = 120


def drawdown(close: pd.Series) -> pd.DataFrame:
    """Running peak and drawdown (close / peak - 1, so -0.1 is 10% below the peak)."""
    peak = close.cummax()
    return pd.DataFrame({"peak": peak, "drawdown": close / peak - 1})


def episodes(dates: pd.Series, close: pd.Series, rules: Rules = Rules()) -> pd.DataFrame:
    """Drawdown episodes of one index: first and last breach, breach days, trough, and whether
    the episode is long enough to count as stress. Inputs are aligned and sorted by date."""
    dd = drawdown(close.reset_index(drop=True))["drawdown"]
    dates, close = dates.reset_index(drop=True), close.reset_index(drop=True)
    breach = np.flatnonzero(dd.to_numpy() < -rules.drawdown_threshold)
    cols = ["first_breach", "last_breach", "breach_days", "trough_date", "trough_close",
            "max_drawdown", "qualifies"]  # fmt: skip
    if breach.size == 0:
        return pd.DataFrame(columns=cols)
    # A new episode starts where more than max_gap non-breach days separate two breaches.
    group = np.cumsum(np.r_[1, np.diff(breach) - 1 > rules.episode_max_gap])
    rows = []
    for g in np.unique(group):
        idx = breach[group == g]
        span = slice(idx[0], idx[-1] + 1)
        t = span.start + int(np.argmin(close.iloc[span].to_numpy()))
        rows.append({
            "first_breach": dates.iloc[idx[0]], "last_breach": dates.iloc[idx[-1]],
            "breach_days": len(idx), "trough_date": dates.iloc[t],
            "trough_close": float(close.iloc[t]), "max_drawdown": float(dd.iloc[span].min()),
            "qualifies": len(idx) >= rules.episode_min_days,
        })  # fmt: skip
    return pd.DataFrame(rows, columns=cols)


def vix_flag(vix: pd.Series, rules: Rules = Rules()) -> pd.DataFrame:
    """Trailing percentile of the previous `vix_window` closes (today excluded, so there is no
    look-ahead) and whether today's close is above it; null until `vix_min_periods` exist."""
    p = (
        vix.shift(1)
        .rolling(rules.vix_window, min_periods=rules.vix_min_periods)
        .quantile(rules.vix_quantile)
    )
    flag = (vix > p).astype("boolean").where(p.notna())
    return pd.DataFrame({"vix_p80": p, "vix_flag": flag})


def date_event(
    event: dict, index_daily: dict[str, pd.DataFrame], rules: Rules
) -> tuple[date, date]:
    """(start, end) of one configured event.

    method "drawdown": the qualifying episode of `index` whose first breach falls in `search`;
    start = first breach, end = trough.
    method "fall": a sharp fall that spends too few days beyond the threshold to form an
    episode; end = the index's lowest close in `search`, start = the session after the running
    peak before it, and the fall must exceed the threshold.
    method "news": start = first session on or after `news_date`; end = the index's lowest
    close from the start to the end of `search`."""
    frame = index_daily[event["index"]]
    lo, hi = (pd.Timestamp(d).date() for d in event["search"])
    if event["method"] == "drawdown":
        ep = episodes(frame["date"], frame["close"], rules)
        hit = ep[ep["qualifies"] & (ep["first_breach"] >= lo) & (ep["first_breach"] <= hi)]
        if hit.empty:
            raise ValueError(
                f"{event['name']}: no qualifying {event['index']} episode in {lo}..{hi}"
            )
        first = hit.iloc[0]
        return first["first_breach"], first["trough_date"]
    if event["method"] == "fall":
        w = frame[(frame["date"] >= lo) & (frame["date"] <= hi)]
        trough = w.loc[w["close"].idxmin()]
        upto = frame[frame["date"] <= trough["date"]].reset_index(drop=True)
        peak_pos = int(upto["close"].to_numpy().argmax())  # first day at the running peak
        depth = trough["close"] / upto["close"].iloc[peak_pos] - 1
        if depth > -rules.drawdown_threshold:
            raise ValueError(f"{event['name']}: {event['index']} fell only {depth:.1%}")
        return upto["date"].iloc[peak_pos + 1], trough["date"]
    if event["method"] == "news":
        news = pd.Timestamp(event["news_date"]).date()
        w = frame[(frame["date"] >= news) & (frame["date"] <= hi)]
        if w.empty:
            raise ValueError(f"{event['name']}: no {event['index']} sessions after {news}")
        return w["date"].iloc[0], w.loc[w["close"].idxmin(), "date"]
    raise ValueError(f"{event['name']}: unknown method {event['method']!r}")


def check_splits(splits: dict, events: dict) -> list[str]:
    """Problems with the train/test splits: a training window that does not end before its
    test event starts, or a split pointing at an unknown event. Empty means fine."""
    problems = []
    for name, s in splits.items():
        ev = events.get(s["test"])
        if ev is None:
            problems.append(f"{name}: unknown test event {s['test']!r}")
            continue
        train_end = pd.Timestamp(s["train"][1]).date()
        start = pd.Timestamp(ev["start"]).date()
        if not train_end < start:
            problems.append(f"{name}: training ends {train_end}, test {s['test']} starts {start}")
    return problems


def regime_table(
    nifty: pd.DataFrame, vix: pd.DataFrame, events: dict, rules: Rules = Rules()
) -> pd.DataFrame:
    """One row per NIFTY trading day: drawdown and VIX flags, the stress episode (if any) and
    the named event whose window holds the day."""
    out = nifty[["date", "close"]].rename(columns={"close": "nifty_close"}).reset_index(drop=True)
    dd = drawdown(out["nifty_close"])
    out["nifty_peak"], out["nifty_drawdown"] = dd["peak"], dd["drawdown"]
    out["dd_flag"] = out["nifty_drawdown"] < -rules.drawdown_threshold
    v = vix[["date", "close"]].rename(columns={"close": "vix_close"}).sort_values("date")
    v = pd.concat(
        [v.reset_index(drop=True), vix_flag(v["vix_close"].reset_index(drop=True), rules)], axis=1
    )
    out = out.merge(v, on="date", how="left")
    out["dd_episode"] = None
    for e in episodes(out["date"], out["nifty_close"], rules).itertuples():
        if e.qualifies:
            inside = (out["date"] >= e.first_breach) & (out["date"] <= e.last_breach)
            out.loc[inside, "dd_episode"] = str(e.first_breach)
    out["stressed"] = out["dd_flag"] | out["vix_flag"].fillna(False).astype(bool)
    out["event"] = None
    for key, ev in events.items():
        inside = (out["date"] >= pd.Timestamp(ev["start"]).date()) & (
            out["date"] <= pd.Timestamp(ev["end"]).date()
        )
        out.loc[inside, "event"] = key
    return out
