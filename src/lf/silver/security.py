"""Security master: one stable `security_id` per stock across ISIN and symbol changes (D-013).

ISIN is not a stable key: most face-value splits issue a new ISIN (NESTLEIND, CANBK, HEG in
2024), symbols get renamed, and old-format files before 2010-2015 carry no ISIN at all. The
linking works on *spells*, one per (symbol, isin) with its first and last trading day, which is
a small table even for the whole market. Spells are joined when

1. they share an ISIN (a renamed symbol keeps its ISIN),
2. the same symbol moves to the next spell within MAX_GAP trading days without overlap
   (a new ISIN at a split; or the switch from no-ISIN rows to the first rows with an ISIN), or
3. NSE's symbol-change list says old -> new on a date where the old symbol's spell ends and the
   new symbol's spell starts, each within MAX_GAP trading days (symbol and ISIN changed together,
   or a rename in the years without ISINs).

`security_id` is the first ISIN of the linked group in time, or NOISIN:<symbol> for a group
that never reaches a row with an ISIN.
"""

from __future__ import annotations

import bisect
from datetime import date
from pathlib import Path

import pandas as pd

from lf.ingest.dates import parse_nse_date

MAX_GAP = 5  # trading days between the end of one spell and the start of the next


class _UnionFind:
    def __init__(self, n: int):
        self.parent = list(range(n))

    def find(self, i: int) -> int:
        while self.parent[i] != i:
            self.parent[i] = self.parent[self.parent[i]]
            i = self.parent[i]
        return i

    def union(self, a: int, b: int) -> None:
        ra, rb = self.find(a), self.find(b)
        if ra != rb:
            self.parent[max(ra, rb)] = min(ra, rb)


def read_symbol_changes(path: Path) -> pd.DataFrame:
    """NSE symbolchange.csv -> (old, new, effective) with stripped text."""
    raw = pd.read_csv(path, dtype=str, keep_default_na=False)
    raw.columns = [c.strip().upper() for c in raw.columns]
    return pd.DataFrame(
        {
            "old": raw["OLD SYMBOL"].str.strip(),
            "new": raw["NEW SYMBOL"].str.strip(),
            "effective": raw["EFFECTIVE DATE"].str.strip().map(parse_nse_date),
        }
    )


def link_spells(
    spells: pd.DataFrame, calendar: list[date], symbol_changes: pd.DataFrame | None = None
) -> pd.DataFrame:
    """Add `security_id`, `link_rule` and `symbol` (current symbol) to a spell table.

    `spells` has one row per (symbol_raw, isin) with first_date and last_date; isin may be null.
    `calendar` is the sorted list of market trading days, used to measure gaps."""
    sp = spells.sort_values(["first_date", "symbol_raw"]).reset_index(drop=True).copy()
    pos = {d: k for k, d in enumerate(calendar)}

    def at(d: date) -> int:  # position of d, or of the next trading day if d is not one
        return pos[d] if d in pos else bisect.bisect_left(calendar, d)

    first = [at(d) for d in sp["first_date"]]
    last = [at(d) for d in sp["last_date"]]
    uf = _UnionFind(len(sp))
    rule = ["root"] * len(sp)

    # 1. Same ISIN.
    for _, idx in sp[sp["isin"].notna()].groupby("isin").groups.items():
        idx = sorted(idx)
        for i in idx[1:]:
            uf.union(idx[0], i)
            rule[i] = "same_isin"

    # 2. The same symbol continues in its next spell.
    for _, idx in sp.groupby("symbol_raw").groups.items():
        idx = sorted(idx, key=lambda i: first[i])
        for a, b in zip(idx, idx[1:], strict=False):
            if last[a] < first[b] <= last[a] + MAX_GAP:
                uf.union(a, b)
                rule[b] = rule[b] if rule[b] != "root" else "same_symbol"

    # 3. NSE symbol changes.
    if symbol_changes is not None and len(sp):
        by_symbol = {s: sorted(i) for s, i in sp.groupby("symbol_raw").groups.items()}
        for old, new, eff in symbol_changes[["old", "new", "effective"]].itertuples(index=False):
            e = at(eff)
            ends = [i for i in by_symbol.get(old, []) if e - MAX_GAP <= last[i] < e]
            starts = [i for i in by_symbol.get(new, []) if e <= first[i] <= e + MAX_GAP]
            if ends and starts:
                a, b = max(ends, key=lambda i: last[i]), min(starts, key=lambda i: first[i])
                uf.union(a, b)
                rule[b] = rule[b] if rule[b] != "root" else "symbol_change"

    sp["group"] = [uf.find(i) for i in range(len(sp))]
    sp["link_rule"] = rule
    ids, current = {}, {}
    for g, part in sp.groupby("group"):
        with_isin = part[part["isin"].notna()].sort_values(["first_date", "isin"])
        ids[g] = (
            with_isin["isin"].iloc[0]
            if len(with_isin)
            else "NOISIN:" + part.sort_values("first_date")["symbol_raw"].iloc[0]
        )
        current[g] = part.sort_values(["last_date", "first_date"])["symbol_raw"].iloc[-1]
    sp["security_id"] = sp["group"].map(ids)
    sp["symbol"] = sp["group"].map(current)
    return sp.drop(columns="group")
