"""Reference tables: AMFI market-cap lists, NIFTY 50 and India VIX daily, sector lists, and the
official corporate-action records, all read from Bronze.

AMFI lists are read from .xlsx only: the PDF-only Jul-Dec 2017 list is not parsed, so AMFI
starts with Jan-Jun 2018 (FEASIBILITY P8). The header row is the one holding "ISIN" (row 2 in
the files seen so far) and columns are matched by name prefix, since the wording varies.
"""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import pandas as pd

from lf.ingest.amfi import year_from_filename
from lf.ingest.dates import parse_nse_date
from lf.ingest.download import json_rows

AMFI_COLUMNS = {  # output column -> header prefix in the AMFI files
    "company": "company",
    "isin": "isin",
    "nse_symbol": "nse symbol",
    "avg_mcap_cr": "average of all",
    "category": "categori",
}


def amfi_period(name: str) -> tuple[str, date] | None:
    """('2019H2', 2019-12-31) for '...Jul-Dec 2019.xlsx'; ('2024H1', 2024-06-30) for
    '...30Jun2024...'. None if the name has no year or no Jun/Dec."""
    year, low = year_from_filename(name), name.lower()
    if year is None:
        return None
    if "dec" in low:
        return f"{year}H2", date(year, 12, 31)
    if "jun" in low:
        return f"{year}H1", date(year, 6, 30)
    return None


def _blank_to_none(s: pd.Series) -> pd.Series:
    s = s.astype("string").str.strip()
    return s.where(s.notna() & (s != ""), None)


def parse_amfi_xlsx(path: Path) -> pd.DataFrame:
    """One AMFI list -> company, isin, nse_symbol, avg_mcap_cr (Rs crore), category.

    ISIN 'NA' means missing (D-012); category values are trimmed (one reads ' Mid Cap')."""
    sheets = pd.read_excel(path, sheet_name=None, header=None, dtype=str)
    for raw in sheets.values():
        hits = raw.index[raw.apply(lambda r: r.astype(str).str.strip().eq("ISIN").any(), axis=1)]
        if len(hits):
            break
    else:
        raise ValueError(f"no ISIN header row in {path}")
    header = [str(c).strip() for c in raw.loc[hits[0]]]
    body = raw.loc[hits[0] + 1 :].set_axis(header, axis=1)
    out = {}
    for col, prefix in AMFI_COLUMNS.items():
        match = [h for h in header if h.lower().startswith(prefix)]
        if not match:
            raise ValueError(f"no column starting with {prefix!r} in {path}: {header}")
        out[col] = _blank_to_none(body[match[0]])
    df = pd.DataFrame(out)
    df["isin"] = df["isin"].where(df["isin"].str.upper() != "NA", None)
    df["avg_mcap_cr"] = pd.to_numeric(df["avg_mcap_cr"], errors="coerce").astype("float64")
    return df[df["company"].notna() | df["isin"].notna()].reset_index(drop=True)


def amfi_table(paths: list[Path]) -> tuple[pd.DataFrame, list[str]]:
    """All lists with their period. Where two hosts carry the same period, the parsed lists must
    agree; otherwise the longer one is kept and a note is returned for the QA report."""
    frames, notes = {}, []
    for path in sorted(paths):
        period = amfi_period(path.name)
        if period is None:
            notes.append(f"{path.name}: no period in the file name, skipped")
            continue
        df = parse_amfi_xlsx(path).assign(period=period[0], period_end=period[1],
                                          source_file=path.name)  # fmt: skip
        if period[0] in frames:
            prev = frames[period[0]]
            same = prev.drop(columns="source_file").equals(df.drop(columns="source_file"))
            if not same:
                notes.append(f"{period[0]}: {prev['source_file'].iloc[0]} and {path.name} differ")
                if len(df) <= len(prev):
                    continue
            else:
                continue
        frames[period[0]] = df
    cols = ["period", "period_end", "isin", "company", "nse_symbol", "avg_mcap_cr", "category",
            "source_file"]  # fmt: skip
    table = (
        pd.concat(frames.values(), ignore_index=True)[cols]
        if frames
        else pd.DataFrame(columns=cols)
    )
    return table, notes


def _json_rows(paths: list[Path]) -> list[dict]:
    return [
        row for p in sorted(paths) for row in (json_rows(json.loads(Path(p).read_bytes())) or [])
    ]


def index_table(paths_by_index: dict[str, list[Path]]) -> pd.DataFrame:
    """Daily index history from the NSE API months: index (the Bronze source, e.g. nifty50),
    date, index_name (as NSE wrote it: NIFTY 50 was 'S&P CNX NIFTY' in 2005), OHLC, traded_qty
    and turnover_cr."""
    frames = [_one_index(name, paths) for name, paths in sorted(paths_by_index.items())]
    frames = [f for f in frames if len(f)]
    return pd.concat(frames, ignore_index=True) if frames else _one_index("none", [])


def _one_index(name: str, paths: list[Path]) -> pd.DataFrame:
    rows = _json_rows(paths)
    df = pd.DataFrame(
        {
            "index": name,
            "date": [parse_nse_date(r["EOD_TIMESTAMP"]) for r in rows],
            "index_name": [r.get("EOD_INDEX_NAME") for r in rows],
            "open": [r.get("EOD_OPEN_INDEX_VAL") for r in rows],
            "high": [r.get("EOD_HIGH_INDEX_VAL") for r in rows],
            "low": [r.get("EOD_LOW_INDEX_VAL") for r in rows],
            "close": [r.get("EOD_CLOSE_INDEX_VAL") for r in rows],
            "traded_qty": [r.get("HIT_TRADED_QTY") for r in rows],
            "turnover_cr": [r.get("HIT_TURN_OVER") for r in rows],
        }
    )
    return _typed_daily(df, ("open", "high", "low", "close", "turnover_cr"), ("traded_qty",))


def vix_table(paths: list[Path]) -> pd.DataFrame:
    """India VIX daily: date, OHLC, prev_close."""
    rows = _json_rows(paths)
    df = pd.DataFrame(
        {
            "date": [parse_nse_date(r["EOD_TIMESTAMP"]) for r in rows],
            "open": [r.get("EOD_OPEN_INDEX_VAL") for r in rows],
            "high": [r.get("EOD_HIGH_INDEX_VAL") for r in rows],
            "low": [r.get("EOD_LOW_INDEX_VAL") for r in rows],
            "close": [r.get("EOD_CLOSE_INDEX_VAL") for r in rows],
            "prev_close": [r.get("EOD_PREV_CLOSE") for r in rows],
        }
    )
    return _typed_daily(df, ("open", "high", "low", "close", "prev_close"), ())


def _typed_daily(df: pd.DataFrame, doubles, longs) -> pd.DataFrame:
    for c in doubles:
        df[c] = pd.to_numeric(df[c], errors="coerce").astype("float64")
    for c in longs:
        df[c] = pd.to_numeric(df[c], errors="coerce").astype("Int64")
    dup = df["date"].duplicated(keep=False)
    if dup.any():
        raise ValueError(f"duplicate dates in index data: {sorted(set(df.loc[dup, 'date']))[:5]}")
    return df.sort_values("date").reset_index(drop=True)


def sector_table(paths: list[Path]) -> pd.DataFrame:
    """NSE index constituent lists -> isin, symbol, industry, source_list. Columns are found by
    name (rule 6); an ISIN in several lists keeps the first list's industry."""
    frames = []
    for path in sorted(paths):
        raw = pd.read_csv(path, dtype=str, keep_default_na=False)
        cols = {c.strip().lower(): c for c in raw.columns}
        isin = next(c for k, c in cols.items() if "isin" in k)
        industry = next(c for k, c in cols.items() if "industry" in k)
        symbol = next(c for k, c in cols.items() if k == "symbol")
        frames.append(pd.DataFrame({
            "isin": raw[isin].str.strip(), "symbol": raw[symbol].str.strip(),
            "industry": raw[industry].str.strip(), "source_list": path.name,
        }))  # fmt: skip
    cols = ["isin", "symbol", "industry", "source_list"]
    if not frames:
        return pd.DataFrame(columns=cols)
    return pd.concat(frames, ignore_index=True).drop_duplicates("isin")[cols]


def corporate_action_records(paths: list[Path]) -> list[dict]:
    """Every official record in the corporate_actions JSON months."""
    return _json_rows(paths)
