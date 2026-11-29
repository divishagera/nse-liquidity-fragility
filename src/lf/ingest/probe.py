"""Phase 1 feasibility probe: sample downloads, real schemas and the intraday profile.

    python -m lf.ingest.probe intraday    # profile data/bronze/intraday_raw (read-only)
    python -m lf.ingest.probe download    # throttled sample downloads into data/probe/
    python -m lf.ingest.probe schemas     # read headers and layouts of the downloaded files
    python -m lf.ingest.probe overlap     # old vs UDiFF on the same days; delivery and AMFI joins
    python -m lf.ingest.probe all

Raw samples go to data/probe/ (git-ignored, outside Bronze); findings go to reports/feasibility/.
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import re
import zipfile
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import openpyxl
import pandas as pd

from lf.config import paths, repo_root
from lf.ingest import intraday_profile as ip
from lf.ingest import sources
from lf.ingest.http import PoliteSession, sha256_file

INTRADAY_DIR = paths()["bronze"] / "intraday_raw"
CSV_DIR = INTRADAY_DIR / "extracted" / "FullDataCsv"
PROBE_DIR = repo_root() / "data" / "probe"
OUT_DIR = paths()["reports"] / "feasibility"
NOT_FOUND_CACHE = PROBE_DIR / "_not_found.json"

GO_START, GO_END = date(2019, 1, 1), date(2020, 12, 31)
OLD_MONTH = (2024, 6)
UDIFF_MONTHS = [(2024, 6), (2024, 8)]  # June overlaps the old format; August is after the switch
MTO_MONTHS = [(2024, 6), (2024, 8)]
AMFI_PERIOD, AMFI_EXT = "Jul-Dec 2019", ".xlsx"
DEPTH_YEARS = (2005, 2010, 2015, 2020)
URL_BUILDERS = {
    "bhavcopy_old": sources.bhavcopy_old_url,
    "bhavcopy_udiff": sources.bhavcopy_udiff_url,
    "mto": sources.mto_url,
    "sec_bhavdata": sources.sec_bhavdata_url,
}


def _weekdays(year: int, month: int) -> list[date]:
    d, out = date(year, month, 1), []
    while d.month == month:
        if d.weekday() < 5:
            out.append(d)
        d += timedelta(1)
    return out


def _dest(source: str, url: str, d: date | None = None) -> Path:
    sub = f"{d.year}" if d else ""
    return PROBE_DIR / source / sub / sources.filename_from_url(url)


def _write_json(name: str, obj: dict) -> None:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    (OUT_DIR / name).write_text(json.dumps(obj, indent=2, default=str) + "\n")


# ---------------------------------------------------------------- intraday


def check_zip_hash(directory: Path = INTRADAY_DIR) -> dict:
    """Compare files with the hash line(s) in SHA256SUMS; count lines that are not hashes."""
    lines = (directory / "SHA256SUMS").read_text(errors="replace").splitlines()
    entries = [m.groups() for ln in lines if (m := re.match(r"^([0-9a-f]{64})\s+\*?(\S+)$", ln))]
    other = [ln for ln in lines if ln.strip() and not re.match(r"^[0-9a-f]{64}\s", ln)]
    results = {
        name: sha256_file(directory / name) == digest
        for digest, name in entries
        if (directory / name).exists()
    }
    return {"hash_lines": len(entries), "non_hash_lines": len(other), "matches": results}


def run_intraday() -> dict:
    master = ip.load_master(CSV_DIR)
    sd = ip.symbol_days(CSV_DIR)
    stocks = master.loc[master["segment"] == "NSE", "key"].tolist()
    indices = master.loc[master["segment"] == "INDICES", "key"].tolist()

    cal = ip.trading_calendar(sd, GO_START, GO_END)
    cal_checks = ip.calendar_checks(sd, cal, GO_START, GO_END)
    cov_main = ip.coverage(sd, cal, stocks)
    cov_strict = ip.coverage(sd, cal, stocks, min_session_bars=ip.strict_min_bars())
    cov_year = {y: ip.coverage(sd, [d for d in cal if d.year == y], stocks) for y in (2019, 2020)}
    ends = ip.end_dates(sd, stocks + indices)
    march = ip.month_check(sd, cal, stocks, 2020, 3)

    per_key = sd.groupby("key").agg(
        rows=("bars", "sum"),
        session_bars=("session_bars", "sum"),
        distinct_ts=("distinct_ts", "sum"),
        bad_offset=("bad_offset", "sum"),
        null_values=("null_values", "sum"),
        high_lt_low=("high_lt_low", "sum"),
        ohlc_outside_range=("ohlc_outside_range", "sum"),
        nonpositive_price=("nonpositive_price", "sum"),
        zero_volume=("zero_volume", "sum"),
    )
    per_key["out_of_session_bars"] = per_key["rows"] - per_key["session_bars"]
    per_key["duplicate_ts"] = per_key["rows"] - per_key["distinct_ts"]
    per_key["zero_volume_share"] = (per_key["zero_volume"] / per_key["rows"]).round(5)

    table = (
        master.set_index("key")[["tradingsymbol", "name", "segment"]]
        .join(ends)
        .join(per_key.drop(columns=["distinct_ts", "zero_volume", "session_bars"]))
    )
    table["cov_2019_2020"] = cov_main.round(4)
    table["cov_2019_2020_strict"] = cov_strict.round(4)
    for y, c in cov_year.items():
        table[f"cov_{y}"] = c.round(4)
    table["mar2020_days"] = march["days_present"]
    table["mar2020_min_bars"] = march["min_bars"]
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    table.reset_index().to_csv(OUT_DIR / "intraday_symbols.csv", index=False)

    in_window = sd[sd["key"].isin(stocks) & sd["date"].isin(set(cal))]
    bars = in_window["valid_session_bars"]
    stock_sd = sd[sd["key"].isin(stocks)]
    empty_by_date = (
        stock_sd[stock_sd["null_values"] > 0]
        .groupby("date")
        .agg(empty_rows=("null_values", "sum"), stocks=("key", "nunique"))
        .sort_values("empty_rows", ascending=False)
    )
    weekend_all = sorted({d for d in sd["date"] if d.weekday() >= 5})
    stock_ends = ends.loc[stocks]
    summary = {
        "zip_hash_check": check_zip_hash(),
        "files": int(sd["key"].nunique()),
        "stocks": len(stocks),
        "indices": len(indices),
        "rows_total": int(sd["bars"].sum()),
        "first_date": min(sd["date"]),
        "last_date": max(sd["date"]),
        "stock_last_date_counts": {
            str(d): int(n) for d, n in stock_ends["last_date"].value_counts().sort_index().items()
        },
        "stocks_stopping_16_31_mar_2020": stock_ends.index[stock_ends["stops_in_window"]].tolist(),
        "stocks_first_date_after_2019_01_01": stock_ends.loc[
            stock_ends["first_date"] > GO_START, "first_date"
        ].to_dict(),
        "calendar_2019_2020": {"trading_days": len(cal), **cal_checks},
        "weekend_sessions_all_years": weekend_all,
        "go_main": ip.go_decision(cov_main),
        "go_strict": ip.go_decision(cov_strict),
        "go_by_year": {y: ip.go_decision(c) for y, c in cov_year.items()},
        "stocks_below_90pct_main": cov_main[cov_main < 0.9].round(4).to_dict(),
        "march_2020": {
            "trading_days": int(march["days_expected"].iloc[0]),
            "stocks_with_all_days": int((march["days_present"] == march["days_expected"]).sum()),
            "stocks_missing_days": march.loc[
                march["days_present"] < march["days_expected"], "days_present"
            ].to_dict(),
            "min_session_bars_any_stock_day": float(march["min_bars"].min()),
        },
        "stock_days_2019_2020_priced_session_bars": {
            "count": int(bars.size),
            "share_with_375": round(float((bars == ip.BARS_PER_SESSION).mean()), 4),
            "share_below_strict_338": round(float((bars < ip.strict_min_bars()).mean()), 4),
            "quantiles": {q: float(bars.quantile(q)) for q in (0.0, 0.001, 0.01, 0.5, 1.0)},
        },
        "empty_rows_top_dates_stocks": {
            str(d): {"empty_rows": int(r.empty_rows), "stocks": int(r.stocks)}
            for d, r in empty_by_date.head(10).iterrows()
        },
        "stock_days_with_empty_rows": {
            label: {
                "stock_days": len(part),
                "with_empty_rows": int((part["null_values"] > 0).sum()),
                "share": round(float((part["null_values"] > 0).mean()), 4),
                "empty_rows": int(part["null_values"].sum()),
            }
            for label, part in (("all_years", stock_sd), ("calendar_2019_2020", in_window))
        },
        "quality_totals_stocks": per_key.loc[stocks][
            [
                "out_of_session_bars",
                "duplicate_ts",
                "bad_offset",
                "null_values",
                "high_lt_low",
                "ohlc_outside_range",
                "nonpositive_price",
                "zero_volume",
            ]
        ]
        .sum()
        .astype(int)
        .to_dict(),
        "zero_volume_share_stocks_median": float(per_key.loc[stocks, "zero_volume_share"].median()),
        "zero_volume_share_indices_median": float(
            per_key.loc[indices, "zero_volume_share"].median()
        ),
    }
    _write_json("intraday_summary.json", summary)
    return summary


# ---------------------------------------------------------------- downloads


def _load_not_found() -> set[str]:
    return set(json.loads(NOT_FOUND_CACHE.read_text())) if NOT_FOUND_CACHE.exists() else set()


def run_download() -> None:
    sess = PoliteSession(min_interval=2.0, jitter=0.5)
    not_found = _load_not_found()
    rows: list[dict] = []
    run_id = datetime.now(UTC).isoformat(timespec="seconds")

    def fetch(purpose: str, source: str, url: str, dest: Path) -> str:
        if url in not_found:
            rows.append(
                {"purpose": purpose, "source": source, "url": url, "outcome": "not_found_cached"}
            )
            return "not_found"
        r = sess.fetch(url, dest)
        rows.append({"purpose": purpose, "source": source, **r.as_dict()})
        if r.outcome == "not_found":
            not_found.add(url)
        print(f"{r.outcome:10} {r.status} {source:15} {url}", flush=True)
        return r.outcome

    samples = [("bhavcopy_old", OLD_MONTH)]
    samples += [("bhavcopy_udiff", m) for m in UDIFF_MONTHS]
    samples += [("mto", m) for m in MTO_MONTHS]
    for source, (y, m) in samples:
        for d in _weekdays(y, m):
            url = URL_BUILDERS[source](d)
            fetch("sample", source, url, _dest(source, url, d))

    page, attempts, error = sess.get(sources.AMFI_CATEGORISATION_PAGE)
    ok = page is not None and page.ok
    rows.append({
        "purpose": "amfi_page", "source": "amfi", "url": sources.AMFI_CATEGORISATION_PAGE,
        "outcome": "fetched" if ok else "failed", "attempts": attempts, "error": error,
        "status": page.status_code if page is not None else None,
    })  # fmt: skip
    links = sources.amfi_list_links(page.text) if ok else []
    (PROBE_DIR / "amfi").mkdir(parents=True, exist_ok=True)
    (PROBE_DIR / "amfi" / "links.txt").write_text("\n".join(links) + "\n")
    picks = [
        u for u in links if AMFI_PERIOD in sources.filename_from_url(u) and u.endswith(AMFI_EXT)
    ]
    for url in picks[:1]:
        fetch("sample", "amfi", url, PROBE_DIR / "amfi" / sources.filename_from_url(url))

    summary_path = OUT_DIR / "intraday_summary.json"
    if summary_path.exists():
        cal = json.loads(summary_path.read_text())["calendar_2019_2020"]
        for purpose, key in (
            ("calendar_missing_weekday", "missing_weekdays"),
            ("calendar_weekend_session", "weekend_sessions"),
        ):
            for s in cal[key]:
                d = date.fromisoformat(s)
                url = sources.bhavcopy_old_url(d)
                fetch(purpose, "bhavcopy_old", url, _dest("bhavcopy_old", url, d))
    else:
        print("intraday_summary.json missing: run `intraday` first for the calendar check")

    for source, build in URL_BUILDERS.items():
        for year in DEPTH_YEARS:
            d = date(year, 1, 3)
            for _ in range(3):  # first trading day on or after 3 January
                while d.weekday() >= 5:
                    d += timedelta(1)
                url = build(d)
                outcome = fetch(f"archive_depth_{year}", source, url, _dest(source, url, d))
                if outcome != "not_found":
                    break
                d += timedelta(1)

    NOT_FOUND_CACHE.write_text(json.dumps(sorted(not_found), indent=0) + "\n")
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    log = pd.DataFrame(rows)
    log["status"] = log["status"].astype("Int64")  # 200, not 200.0, next to empty values
    log.insert(0, "run_id", run_id)
    # Append, so a resumed run never overwrites the evidence of the run that made the requests.
    log_path = OUT_DIR / "probe_log.csv"
    if log_path.exists():
        prev = pd.read_csv(log_path, dtype=str, keep_default_na=False)
        if "run_id" not in prev:
            prev.insert(0, "run_id", min(t for t in prev["fetched_at"] if t))
        log = pd.concat([prev, log], ignore_index=True)
    log.to_csv(log_path, index=False)
    this_run = log[log["run_id"] == run_id]
    print(this_run.groupby(["purpose", "source", "outcome"]).size().to_string())


# ---------------------------------------------------------------- schemas


def _csv_profile(name: str, text: str) -> dict:
    lines = text.splitlines()
    df = pd.read_csv(io.StringIO(text))
    low_card = {
        c: df[c].value_counts().head(12).to_dict()
        for c in df.columns
        if df[c].dtype == object and df[c].nunique() <= 30
    }
    return {
        "file": name,
        "raw_header": lines[0] if lines else "",
        "raw_first_rows": lines[1:3],
        "rows": len(df),
        "columns": {c: str(t) for c, t in df.dtypes.items()},
        "null_counts": {c: int(n) for c, n in df.isna().sum().items() if n},
        "low_cardinality_values": low_card,
    }


def _zip_csv(path: Path) -> tuple[str, str]:
    with zipfile.ZipFile(path) as z:
        member = z.namelist()[0]
        return member, z.read(member).decode("utf-8", errors="replace")


def run_schemas() -> dict:
    out: dict = {}
    for source in ("bhavcopy_old", "bhavcopy_udiff"):
        files = sorted((PROBE_DIR / source).rglob("*.zip"))
        profiles = [_csv_profile(*_zip_csv(f)) for f in files]
        by_header: dict[str, list[str]] = {}
        for p in profiles:
            by_header.setdefault(p["raw_header"], []).append(p["file"])
        out[source] = {
            "files": len(files),
            "distinct_headers": sorted(by_header),
            "files_by_header": by_header,
            "rows_per_file": {p["file"]: p["rows"] for p in profiles},
            "example": profiles[0] if profiles else None,
        }

    mto_files = sorted((PROBE_DIR / "mto").rglob("*.DAT"))
    mto = []
    for f in mto_files:
        lines = f.read_text(errors="replace").splitlines()
        rec_types = pd.Series([ln.split(",", 1)[0] for ln in lines]).value_counts().to_dict()
        mto.append(
            {
                "file": f.name,
                "lines": len(lines),
                "first_lines": lines[:6],
                "first_field_counts": rec_types,
            }
        )
    out["mto"] = {
        "files": len(mto_files),
        "example": mto[0] if mto else None,
        "lines_per_file": {m["file"]: m["lines"] for m in mto},
        "distinct_first_lines": sorted({tuple(m["first_lines"][:4]) for m in mto}),
    }

    depth = []
    for f in sorted((PROBE_DIR / "sec_bhavdata").rglob("*.csv")):
        with open(f, newline="") as fh:
            depth.append({"file": f.name, "header": next(csv.reader(fh), [])})
    out["sec_bhavdata"] = depth

    amfi = []
    for f in sorted((PROBE_DIR / "amfi").glob("*.xlsx")):
        wb = openpyxl.load_workbook(f, read_only=True, data_only=True)
        for ws in wb.worksheets:
            rows = [list(r) for r in ws.iter_rows(min_row=1, max_row=8, values_only=True)]
            amfi.append(
                {
                    "file": f.name,
                    "sheet": ws.title,
                    "max_row": ws.max_row,
                    "max_column": ws.max_column,
                    "first_rows": rows,
                }
            )
    out["amfi"] = amfi
    _write_json("schemas.json", out)
    return out


# ---------------------------------------------------------------- overlap and joins

# Proposed mapping onto the PLAN.md Silver columns, written from the real headers
# (reports/feasibility/schemas.json). Columns not listed are dropped.
OLD_TO_COMMON = {
    "TIMESTAMP": "date", "SYMBOL": "symbol", "SERIES": "series", "ISIN": "isin",
    "OPEN": "open", "HIGH": "high", "LOW": "low", "CLOSE": "close", "LAST": "last",
    "PREVCLOSE": "prev_close", "TOTTRDQTY": "volume", "TOTTRDVAL": "traded_value",
    "TOTALTRADES": "num_trades",
}  # fmt: skip
UDIFF_TO_COMMON = {
    "TradDt": "date", "TckrSymb": "symbol", "SctySrs": "series", "ISIN": "isin",
    "OpnPric": "open", "HghPric": "high", "LwPric": "low", "ClsPric": "close", "LastPric": "last",
    "PrvsClsgPric": "prev_close", "TtlTradgVol": "volume", "TtlTrfVal": "traded_value",
    "TtlNbOfTxsExctd": "num_trades",
}  # fmt: skip
# MTO data rows have 7 fields but the header names only 6 (series is unnamed): parse by position.
MTO_FIELDS = ["record_type", "sr_no", "symbol", "series", "mto_volume", "deliverable_qty",
              "delivery_pct"]  # fmt: skip
COMPARE = ["isin", "open", "high", "low", "close", "last", "prev_close", "volume",
           "traded_value", "num_trades"]  # fmt: skip
KEY = ["date", "symbol", "series"]
# Types follow the Silver schema: prices and value are doubles, counts are (nullable) integers.
DOUBLE_COLS = ("open", "high", "low", "close", "last", "prev_close", "traded_value")
COUNT_COLS = ("volume", "num_trades")


def read_bhavcopy(path: Path, mapping: dict[str, str], date_format: str) -> pd.DataFrame:
    """Read one bhavcopy by column name. Text stays text: 'NA' is a real series code."""
    raw = pd.read_csv(path, dtype=str, keep_default_na=False)
    df = raw[[c for c in mapping if c in raw.columns]].rename(columns=mapping)
    for c in df.columns:
        df[c] = df[c].str.strip().replace("", None)
    df["date"] = pd.to_datetime(df["date"], format=date_format).dt.date
    for c in DOUBLE_COLS:
        if c in df:
            df[c] = pd.to_numeric(df[c]).astype("float64")
    for c in COUNT_COLS:
        if c in df:
            df[c] = pd.to_numeric(df[c]).astype("Int64")
    return df


def read_mto(path: Path) -> pd.DataFrame:
    lines = path.read_text(errors="replace").splitlines()
    rows = [ln.split(",") for ln in lines[4:] if ln.strip()]
    df = pd.DataFrame(rows, columns=MTO_FIELDS)
    df["date"] = pd.to_datetime(lines[1].split(",")[2], format="%d%m%Y").date()
    for c in ("mto_volume", "deliverable_qty", "delivery_pct"):
        df[c] = pd.to_numeric(df[c])
    return df


def _equal(a: pd.Series, b: pd.Series) -> pd.Series:
    if pd.api.types.is_numeric_dtype(a) and pd.api.types.is_numeric_dtype(b):
        return (a - b).abs() <= 1e-6 * b.abs().clip(lower=1)
    return a.astype(str) == b.astype(str)


def run_overlap() -> dict:
    old = pd.concat(
        read_bhavcopy(f, OLD_TO_COMMON, "%d-%b-%Y")
        for f in sorted((PROBE_DIR / "bhavcopy_old" / "2024").glob("*.zip"))
    )
    udf = pd.concat(
        read_bhavcopy(f, UDIFF_TO_COMMON, "%Y-%m-%d")
        for f in sorted((PROBE_DIR / "bhavcopy_udiff" / "2024").glob("*.zip"))
    )
    old_days = set(old["date"])
    u_jun = udf[udf["date"].isin(old_days)]
    out: dict = {
        "days_compared": len(old_days),
        "rows_old": len(old),
        "rows_udiff": len(u_jun),
        "duplicate_keys_old": int(old.duplicated(KEY).sum()),
        "duplicate_keys_udiff": int(udf.duplicated(KEY).sum()),
        "udiff_null_series_rows": udf[udf["series"].isna()][["date", "symbol", "isin"]]
        .head(10)
        .to_dict("records"),
    }

    m = old.merge(u_jun, on=KEY, how="outer", suffixes=("_old", "_udiff"), indicator=True)
    out["matched_rows"] = int((m["_merge"] == "both").sum())
    for side, tag in (("left_only", "old_only"), ("right_only", "udiff_only")):
        part = m[m["_merge"] == side]
        out[f"{tag}_rows"] = len(part)
        out[f"{tag}_by_series"] = part["series"].fillna("<null>").value_counts().head(15).to_dict()
    both = m[m["_merge"] == "both"]
    fields, examples = {}, []
    for c in COMPARE:
        eq = _equal(both[f"{c}_old"], both[f"{c}_udiff"])
        fields[c] = {"match_rate": round(float(eq.mean()), 6), "mismatches": int((~eq).sum())}
        bad = both.loc[~eq, KEY + [f"{c}_old", f"{c}_udiff"]].head(5)
        examples += [{"field": c, **r} for r in bad.to_dict("records")]
    out["field_match"] = fields
    pd.DataFrame(examples).to_csv(OUT_DIR / "format_overlap_mismatches.csv", index=False)

    mto = pd.concat(read_mto(f) for f in sorted((PROBE_DIR / "mto" / "2024").glob("*.DAT")))
    out["mto_rows"] = len(mto)
    out["mto_duplicate_keys"] = int(mto.duplicated(KEY).sum())
    out["mto_series"] = mto["series"].value_counts().head(10).to_dict()
    joins = {}
    for name, bhav in (
        ("old_jun", old),
        ("udiff_jun", u_jun),
        ("udiff_aug", udf[~udf["date"].isin(old_days)]),
    ):
        days = set(bhav["date"])
        mt = mto[mto["date"].isin(days)]
        j = bhav.merge(mt, on=KEY, how="left", indicator=True)
        hit = j["_merge"] == "both"
        eq_rows = j["series"] == "EQ"
        pct = (j.loc[hit, "deliverable_qty"] / j.loc[hit, "mto_volume"] * 100).round(2)
        joins[name] = {
            "days": len(days),
            "bhav_rows": len(bhav),
            "eq_rows_with_delivery": round(float(hit[eq_rows].mean()), 4),
            "all_rows_with_delivery": round(float(hit.mean()), 4),
            "mto_rows_matched": round(float(len(j[hit]) / max(len(mt), 1)), 4),
            "volume_equals_mto_volume": round(
                float((j.loc[hit, "volume"] == j.loc[hit, "mto_volume"]).mean()), 4
            ),
            "delivery_pct_consistent": round(
                float(((pct - j.loc[hit, "delivery_pct"]).abs() <= 0.011).mean()), 4
            ),
            "unmatched_by_series": j.loc[~hit, "series"]
            .fillna("<null>")
            .value_counts()
            .head(8)
            .to_dict(),
        }
    out["delivery_join"] = joins

    out["amfi"] = amfi_summary()
    _write_json("format_overlap.json", out)
    return out


def amfi_summary() -> dict:
    files = sorted((PROBE_DIR / "amfi").glob("*.xlsx"))
    if not files:
        return {}
    raw = pd.read_excel(files[0], sheet_name=0, header=None)
    header_row = int(raw.index[raw.apply(lambda r: r.astype(str).eq("ISIN").any(), axis=1)][0])
    df = pd.read_excel(files[0], sheet_name=0, header=header_row)
    cat_col = next(c for c in df.columns if str(c).startswith("Categori"))
    nse_col = next(c for c in df.columns if str(c).strip() == "NSE Symbol")
    master = ip.load_master(CSV_DIR)
    stocks = master[master["segment"] == "NSE"]
    hit = stocks.merge(
        df[[nse_col, cat_col]], left_on="tradingsymbol", right_on=nse_col, how="left"
    )
    return {
        "file": files[0].name,
        "header_row_index": header_row,
        "rows": len(df),
        "columns": [str(c) for c in df.columns],
        "category_counts": df[cat_col].value_counts(dropna=False).to_dict(),
        "isin_unique": bool(df["ISIN"].is_unique),
        "rows_without_nse_symbol": int(df[nse_col].isna().sum()),
        "intraday_stocks_found_by_nse_symbol": int(hit[cat_col].notna().sum()),
        "intraday_stock_categories": hit[cat_col].value_counts(dropna=False).to_dict(),
        "intraday_stocks_not_found": hit.loc[hit[cat_col].isna(), "tradingsymbol"].tolist(),
    }


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("step", choices=["intraday", "download", "schemas", "overlap", "all"])
    step = parser.parse_args(argv).step
    if step in ("intraday", "all"):
        s = run_intraday()
        print(json.dumps({k: s[k] for k in ("last_date", "go_main", "go_strict")}, default=str))
    if step in ("download", "all"):
        run_download()
    if step in ("schemas", "all"):
        run_schemas()
        print(f"wrote {OUT_DIR / 'schemas.json'}")
    if step in ("overlap", "all"):
        o = run_overlap()
        print(json.dumps({k: o[k] for k in ("days_compared", "matched_rows", "field_match")}))


if __name__ == "__main__":
    main()
