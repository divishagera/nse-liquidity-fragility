"""Coverage report for Bronze: expected vs downloaded trading days, plus the other sources.

Expected trading days are the NIFTY 50 dates (an independent source); without NIFTY data the
report falls back to weekdays that did not return 404, and says so. Outputs, in
reports/ingest/: coverage.md, coverage_by_year.csv, missing_days.csv, header_variants.csv.
"""

from __future__ import annotations

import zipfile
from datetime import date
from pathlib import Path

import pandas as pd

from lf.ingest import amfi, bhavcopy, corporate_actions, delivery, indices
from lf.ingest.dates import month_chunks, parse_nse_date, weekdays
from lf.ingest.manifest import Manifest
from lf.ingest.sources import filename_from_url

GATE = 0.99  # PLAN.md Phase 2: >= 99% of expected trading days for bhavcopy
DAILY_GROUPS = {"bhavcopy": bhavcopy.SOURCES, "delivery": (delivery.SOURCE,)}
MONTHLY = {
    indices.NIFTY: indices.DATE_FIELD,
    indices.SMALLCAP: indices.DATE_FIELD,
    indices.MIDCAP: indices.DATE_FIELD,
    indices.VIX: indices.DATE_FIELD,
    corporate_actions.SOURCE: corporate_actions.DATE_FIELD,
}


def _status_by_date(files: pd.DataFrame) -> dict[date, str]:
    """One status per date; a downloaded row wins if a date has several."""
    out: dict[date, str] = {}
    for d, status in zip(files["date"], files["status"], strict=True):
        if out.get(d) != "downloaded":
            out[d] = status
    return out


def daily_coverage(
    files: pd.DataFrame, calendar: set[date], start: date, end: date
) -> tuple[pd.DataFrame, pd.DataFrame, list[date], str]:
    """(by-year table, missing days, downloaded days outside the calendar, calendar note).

    `files` holds the manifest rows of one daily source group."""
    status = _status_by_date(files[(files["date"] >= start) & (files["date"] <= end)])
    cal = {d for d in calendar if start <= d <= end}
    if cal:
        expected, note = sorted(cal), "NIFTY 50 trading days"
    else:
        expected = [d for d in weekdays(start, end) if status.get(d) != "not_found"]
        note = "weekdays without a 404 (no NIFTY 50 data in Bronze for this range)"
    exp = set(expected)
    got = {d for d, s in status.items() if s == "downloaded"}
    holidays = {d for d, s in status.items() if s == "not_found" and d not in exp}
    extra = sorted(got - exp)

    years = range(start.year, end.year + 1)
    by_year = pd.DataFrame(
        {
            "year": list(years),
            "expected": [sum(d.year == y for d in exp) for y in years],
            "downloaded": [sum(d.year == y for d in exp & got) for y in years],
            "holiday_404": [sum(d.year == y for d in holidays) for y in years],
            "outside_calendar": [sum(d.year == y for d in extra) for y in years],
        }
    )
    by_year["missing"] = by_year["expected"] - by_year["downloaded"]
    by_year["coverage"] = (
        by_year["downloaded"] / by_year["expected"].where(by_year["expected"] > 0)
    ).round(4)
    missing = pd.DataFrame(
        [(d, f"{d:%a}", status.get(d, "not requested")) for d in sorted(exp - got)],
        columns=["date", "weekday", "status"],
    )
    return by_year, missing, extra, note


def _first_lines(path: Path, n: int) -> list[str]:
    if path.suffix == ".zip":
        with zipfile.ZipFile(path) as z, z.open(z.namelist()[0]) as f:
            return [f.readline().decode("utf-8", "replace").rstrip("\r\n") for _ in range(n)]
    with open(path, encoding="utf-8", errors="replace") as f:
        return [f.readline().rstrip("\r\n") for _ in range(n)]


def header_variants(files: pd.DataFrame, bronze: Path) -> pd.DataFrame:
    """First and last date of each distinct header: the bhavcopy CSV header and, for MTO, the
    column-name line (line 4) plus the field count of the first data row (FEASIBILITY P2, P5)."""
    rows = []
    for r in files[files["status"] == "downloaded"].itertuples():
        path = Path(bronze) / r.path
        if r.source in bhavcopy.SOURCES:
            header = _first_lines(path, 1)[0]
            fields = len(header.split(","))
        else:
            lines = _first_lines(path, 5)
            header, fields = lines[3], len(lines[4].split(","))
        rows.append((r.source, r.date, header, fields))
    df = pd.DataFrame(rows, columns=["source", "date", "header", "fields"])
    if df.empty:
        return pd.DataFrame(
            columns=["source", "first_date", "last_date", "files", "fields", "header"]
        )
    return (
        df.groupby(["source", "header", "fields"], sort=False)
        .agg(first_date=("date", "min"), last_date=("date", "max"), files=("date", "size"))
        .reset_index()
        .sort_values(["source", "first_date"])[
            ["source", "first_date", "last_date", "files", "fields", "header"]
        ]
    )


def monthly_summary(
    files: pd.DataFrame,
    bronze: Path,
    source: str,
    date_field: str,
    start: date,
    end: date,
    today: date,
) -> dict:
    months = [first for first, last in month_chunks(start, end) if last < today]
    status = _status_by_date(files[files["source"] == source])
    counts = pd.Series([status.get(m, "not requested") for m in months]).value_counts().to_dict()
    in_range, dates = set(months), []
    for r in files[(files["source"] == source) & (files["status"] == "downloaded")].itertuples():
        if r.date in in_range:
            dates += [
                parse_nse_date(row[date_field]) for row in indices.read_rows(Path(bronze) / r.path)
            ]
    return {
        "source": source,
        "months": len(months),
        **{
            s: int(counts.get(s, 0))
            for s in ("downloaded", "empty", "failed", "invalid", "not requested")
        },
        "rows": len(dates),
        "first_date": min(dates) if dates else None,
        "last_date": max(dates) if dates else None,
    }


def _md_table(df: pd.DataFrame) -> str:
    cols = list(df.columns)
    lines = ["| " + " | ".join(cols) + " |", "|" + "---|" * len(cols)]
    for row in df.itertuples(index=False):
        lines.append("| " + " | ".join("" if pd.isna(v) else str(v) for v in row) + " |")
    return "\n".join(lines)


def build(
    manifest: Manifest, bronze: Path, out_dir: Path, start: date, end: date, today: date
) -> dict:
    """Write the report files and return the headline numbers."""
    bronze, out_dir = Path(bronze), Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    calendar = indices.trading_calendar(bronze)
    files = manifest.files()
    md = [
        "# Bronze coverage (Phase 2)",
        "",
        f"Range {start} to {end}. Generated by `python -m lf.ingest coverage` on {today} from the "
        "manifest (`data/meta/bronze_manifest.sqlite`) and the files in `data/bronze/`.",
        "",
    ]
    by_year_all, missing_all, headline = [], [], {}
    for group, srcs in DAILY_GROUPS.items():
        by_year, missing, extra, note = daily_coverage(
            files[files["source"].isin(srcs)], calendar, start, end
        )
        exp, got = int(by_year["expected"].sum()), int(by_year["downloaded"].sum())
        share = got / exp if exp else 0.0
        headline[group] = {"expected": exp, "downloaded": got, "coverage": round(share, 4)}
        verdict = ("PASS" if share >= GATE else "FAIL") if group == "bhavcopy" else "reported only"
        md += [
            f"## {group.capitalize()} ({', '.join(srcs)})",
            "",
            f"Expected days: {note}. **{got:,} of {exp:,} downloaded ({share:.2%}); "
            f"gate ≥ {GATE:.0%}: {verdict}.**",
            "",
            _md_table(by_year),
            "",
            f"Missing expected days ({len(missing)}): "
            + (
                ", ".join(
                    f"{d} ({s})" for d, s in zip(missing["date"], missing["status"], strict=True)
                )
                or "none"
            )
            + ".",
            "",
            f"Downloaded days outside the calendar ({len(extra)}): "
            + (", ".join(f"{d} ({d:%a})" for d in extra) or "none")
            + ".",
            "",
        ]
        by_year_all.append(by_year.assign(source=group))
        missing_all.append(missing.assign(source=group))

    pd.concat(by_year_all)[["source", "year", "expected", "downloaded", "missing", "coverage",
                            "holiday_404", "outside_calendar"]].to_csv(
        out_dir / "coverage_by_year.csv", index=False
    )  # fmt: skip
    pd.concat(missing_all)[["source", "date", "weekday", "status"]].to_csv(
        out_dir / "missing_days.csv", index=False
    )

    daily_files = files[files["source"].isin(bhavcopy.SOURCES + (delivery.SOURCE,))]
    daily_files = daily_files[(daily_files["date"] >= start) & (daily_files["date"] <= end)]
    hv = header_variants(daily_files, bronze)
    hv.to_csv(out_dir / "header_variants.csv", index=False)
    md += [
        "## Header variants",
        "",
        "First and last date of each distinct header (bhavcopy: CSV header; delivery: the "
        "column-name line, with `fields` = fields in the first data row).",
        "",
        _md_table(hv.assign(header=hv["header"].map(lambda h: f"`{h}`"))),
        "",
    ]

    monthly = pd.DataFrame(
        [monthly_summary(files, bronze, s, f, start, end, today) for s, f in MONTHLY.items()]
    )
    md += [
        "## Monthly API pulls (indices, India VIX, corporate actions)",
        "",
        "One request per calendar month; `rows` and the dates are read from the stored JSON.",
        "",
        _md_table(monthly),
        "",
    ]

    am = files[files["source"] == amfi.SOURCE].copy()
    if not am.empty:
        names = am["url"].map(filename_from_url)
        am["year"] = names.map(amfi.year_from_filename).astype("Int64")
        am["ext"] = names.map(lambda n: Path(n).suffix.lower())
        am = am.groupby(["year", "ext", "status"]).size().rename("files").reset_index()
    md += ["## AMFI market-cap lists", "", _md_table(am) if not am.empty else "No AMFI files.", ""]

    ref = files[files["source"] == corporate_actions.REFERENCE][["date", "path", "status", "bytes"]]
    ref = ref.astype({"bytes": "Int64"})
    md += ["## NSE reference snapshots", "", _md_table(ref) if not ref.empty else "None.", ""]

    (out_dir / "coverage.md").write_text("\n".join(md))
    return headline
