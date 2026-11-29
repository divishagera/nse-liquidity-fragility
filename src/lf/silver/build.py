"""Build the Silver tables from Bronze (PLAN Phase 3).

Daily pipeline: parse every bhavcopy in the range (Spark) -> keep EQ/BE/BZ -> link (symbol, isin)
spells into security_ids and keep equity shares (D-013, D-018) -> official corporate actions and
the split detector -> backward adjustment and returns -> delivery join -> silver/daily.

Small tables (security master, corporate actions, detector flags, reference tables) are pandas
frames written as single Parquet files; silver/daily and silver/intraday_1m are written by Spark,
partitioned by year.
"""

from __future__ import annotations

import bisect
import glob
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

import pandas as pd
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from lf.config import repo_root
from lf.ingest import bhavcopy as bhav_source
from lf.ingest import delivery as delivery_source
from lf.ingest.indices import INDEX_SOURCES
from lf.ingest.manifest import Manifest
from lf.silver import adjust, intraday, reference, split_detect
from lf.silver.parse_bhavcopy import read_bhavcopy, read_mto
from lf.silver.schema import DAILY_COLUMNS, KEEP_SERIES, is_equity_isin
from lf.silver.security import link_spells, read_symbol_changes

OVERRIDES = repo_root() / "configs" / "ca_overrides.csv"


@dataclass
class DailyBuild:
    """What the daily build produced, for writing and for the QA report."""

    daily: DataFrame
    spells: pd.DataFrame
    actions: pd.DataFrame
    detected: pd.DataFrame
    events: pd.DataFrame
    series_counts: pd.DataFrame
    calendar: list[date]
    notes: list[str] = field(default_factory=list)


def bronze_inputs(
    manifest: Manifest, bronze: Path, start: date, end: date
) -> tuple[list[str], list[str], list[date]]:
    """Downloaded bhavcopy and MTO paths in [start, end], and the trading days they cover."""
    files = manifest.files(bhav_source.SOURCES + (delivery_source.SOURCE,))
    files = files[
        (files["status"] == "downloaded") & (files["date"] >= start) & (files["date"] <= end)
    ]
    bhav = files[files["source"].isin(bhav_source.SOURCES)].sort_values("date")
    mto = files[files["source"] == delivery_source.SOURCE].sort_values("date")
    return (
        [str(bronze / p) for p in bhav["path"]],
        [str(bronze / p) for p in mto["path"]],
        sorted(bhav["date"]),
    )


def _equity(spells: pd.DataFrame) -> pd.Series:
    """Keep a spell if its ISIN is an equity share, or (no ISIN) its security is one or has no
    ISIN at all (NOISIN: delisted before ISINs appear in the files)."""
    own = spells["isin"].map(is_equity_isin)
    sec = spells["security_id"].map(lambda s: s.startswith("NOISIN:") or is_equity_isin(s))
    return own | (spells["isin"].isna() & sec)


def _action_context(
    spark: SparkSession, rows: DataFrame, actions: pd.DataFrame, spells: pd.DataFrame,
    calendar: list[date],
) -> pd.DataFrame:  # fmt: skip
    """Map each official action to an equity security and its first row on or after the
    ex-date (within APPLY_WITHIN trading days)."""
    spells = spells[spells["equity"]]
    by_isin = dict(zip(spells["isin"], spells["security_id"], strict=True))
    acts = actions.reset_index(drop=True).copy()
    acts["action_id"] = acts.index
    sid = []
    for isin, sym, ex, kind in acts[["isin", "symbol", "ex_date", "kind"]].itertuples(index=False):
        if kind not in adjust.PLACED_KINDS:  # dividends, AGMs, ...: never placed on a day
            sid.append(None)
            continue
        s = by_isin.get(isin) if isin else None
        if s is None:  # fall back to the symbol traded around the ex-date
            hit = spells[(spells["symbol_raw"] == sym) & (spells["first_date"] <= ex)
                         & (spells["last_date"] >= ex)]  # fmt: skip
            s = hit["security_id"].iloc[0] if len(hit) else None
        sid.append(s)
    acts["security_id"] = sid
    acts["ex_pos"] = [bisect.bisect_left(calendar, d) for d in acts["ex_date"]]
    known = acts[acts["security_id"].notna()]
    ctx_cols = ["security_id", "apply_date", "close", "prev_close_row", "r_raw"]
    if known.empty:
        return acts.assign(**{c: None for c in ctx_cols[1:]})

    w = Window.partitionBy("security_id").orderBy("date")
    rl = rows.select(
        "security_id", "date", "pos", "close",
        F.lag("close").over(w).alias("prev_close_row"),
    ).withColumn("r_raw", F.log(F.col("close") / F.col("prev_close_row")))  # fmt: skip
    a = spark.createDataFrame(
        known[["action_id", "security_id", "ex_date", "ex_pos"]],
        "action_id long, security_id string, ex_date date, ex_pos long",
    )
    first = Window.partitionBy("action_id").orderBy("date")
    hit = (
        a.join(rl, "security_id")
        .where(
            (F.col("date") >= F.col("ex_date"))
            & (F.col("pos") <= F.col("ex_pos") + adjust.APPLY_WITHIN)
        )
        .withColumn("k", F.row_number().over(first))
        .where("k = 1")
        .select("action_id", F.col("date").alias("apply_date"), "close", "prev_close_row", "r_raw")
        .toPandas()
    )
    return acts.merge(hit, on="action_id", how="left")


def check_dates(raw: DataFrame, calendar: list[date]) -> None:
    """Every date parsed from the files must be one of the manifest's trading days (one file per
    day). A mismatch would otherwise be dropped silently by the calendar join and corrupt the
    security spells, as a two-digit year in one 2020 file once did."""
    seen = {r["date"] for r in raw.select("date").distinct().collect()}
    if seen != set(calendar):
        bad = sorted(seen - set(calendar))[:5]
        missing = sorted(set(calendar) - seen)[:5]
        raise ValueError(
            f"bhavcopy dates differ from the manifest: unexpected {bad}, missing {missing}"
        )


def build_daily(
    spark: SparkSession, manifest: Manifest, bronze: Path, start: date, end: date
) -> DailyBuild:
    bhav_paths, mto_paths, calendar = bronze_inputs(manifest, bronze, start, end)
    if not bhav_paths:
        raise RuntimeError(f"no downloaded bhavcopy files between {start} and {end}")
    raw_all = read_bhavcopy(spark, bhav_paths).cache()
    check_dates(raw_all, calendar)
    series_counts = raw_all.groupBy("series").count().toPandas()
    raw = raw_all.where(F.col("series").isin(*KEEP_SERIES)).withColumnRenamed(
        "symbol", "symbol_raw"
    )

    spells = (
        raw.groupBy("symbol_raw", "isin")
        .agg(
            F.min("date").alias("first_date"),
            F.max("date").alias("last_date"),
            F.count("*").alias("rows"),
        )  # fmt: skip
        .toPandas()
    )
    snaps = sorted(glob.glob(str(bronze / "nse_reference" / "*" / "symbolchange.csv")))
    changes = read_symbol_changes(Path(snaps[-1])) if snaps else None
    spells = link_spells(spells, calendar, changes)
    spells["equity"] = _equity(spells)
    notes = [] if snaps else ["no symbolchange.csv snapshot: symbol-change links skipped"]

    keymap = spells[spells["equity"]].assign(isin_key=spells["isin"].fillna(""))
    km = spark.createDataFrame(
        keymap[["symbol_raw", "isin_key", "security_id", "symbol"]],
        "symbol_raw string, isin_key string, security_id string, symbol string",
    )
    cal = spark.createDataFrame([(d, k) for k, d in enumerate(calendar)], "date date, pos long")
    rows = (
        raw.withColumn("isin_key", F.coalesce("isin", F.lit("")))
        .join(F.broadcast(km), ["symbol_raw", "isin_key"])
        .drop("isin_key")
        .join(F.broadcast(cal), "date")
        .cache()
    )

    ca_paths = sorted((bronze / "corporate_actions").glob("*/*.json"))
    actions = adjust.parse_records(reference.corporate_action_records(ca_paths))
    actions = actions[(actions["ex_date"] >= start) & (actions["ex_date"] <= end)]
    actions = adjust.resolve_official(_action_context(spark, rows, actions, spells, calendar))

    cands = split_detect.candidates(rows).toPandas()
    applied = actions[actions["applied"]]
    official_days = set(zip(applied["security_id"], applied["apply_date"], strict=True))
    placed = actions[actions["security_id"].notna() & actions["apply_date"].notna()]
    record_days = set(zip(placed["security_id"], placed["apply_date"], strict=True))
    detected = split_detect.classify(cands, official_days, record_days) if len(cands) else cands
    overrides = adjust.read_overrides(OVERRIDES) if OVERRIDES.exists() else pd.DataFrame(
        columns=["security_id", "date", "ratio", "action"])  # fmt: skip
    events = adjust.final_events(actions, detected, overrides)

    mto = read_mto(spark, mto_paths).select(
        "date", F.col("symbol").alias("symbol_raw"), "series", "deliverable_qty", "delivery_pct"
    )
    daily = (
        adjust.apply_events(spark, rows, events)
        .join(mto, ["date", "symbol_raw", "series"], "left")
        .select(*DAILY_COLUMNS)
        .withColumn("year", F.year("date"))
    )
    return DailyBuild(daily, spells, actions, detected, events, series_counts, calendar, notes)


def write_table(df: pd.DataFrame, out: Path) -> None:
    """A small table as one Parquet file in its own folder (readable by Spark and pandas)."""
    out.mkdir(parents=True, exist_ok=True)
    for old in out.glob("*.parquet"):
        old.unlink()
    df.to_parquet(out / "part-0.parquet", index=False)


def write_daily(b: DailyBuild, silver: Path) -> None:
    b.daily.write.mode("overwrite").partitionBy("year").parquet(str(silver / "daily"))
    write_table(
        b.spells[["security_id", "symbol", "symbol_raw", "isin", "first_date", "last_date", "rows",
                  "link_rule", "equity"]],
        silver / "security_master",
    )  # fmt: skip
    write_table(
        b.actions[["security_id", "symbol", "isin", "series", "ex_date", "apply_date", "subject",
                   "kind", "ratio", "applied", "reason"]],
        silver / "corporate_actions",
    )  # fmt: skip
    det_cols = ["security_id", "symbol_raw", "date", "isin", "prev_isin", "close", "prev_close_row",
                "r_raw", "ratio_label", "nearest_ratio", "deviation", "vol_ratio", "isin_changed",
                "official_match", "official_record", "confidence", "applied"]  # fmt: skip
    det = b.detected[det_cols] if len(b.detected) else pd.DataFrame(columns=det_cols)
    write_table(det, silver / "ca_detected")


def build_reference(bronze: Path, silver: Path, spells: pd.DataFrame | None) -> list[str]:
    """index_daily, vix_daily, amfi_mcap and sector. Returns notes for the QA report."""
    by_index = {i: list((bronze / i).glob("*/*.json")) for i in INDEX_SOURCES}
    write_table(reference.index_table(by_index), silver / "index_daily")
    write_table(reference.vix_table(list((bronze / "india_vix").glob("*/*.json"))),
                silver / "vix_daily")  # fmt: skip
    amfi, notes = reference.amfi_table(list((bronze / "amfi").glob("*/*.xlsx")))
    by_isin = (
        dict(zip(spells["isin"], spells["security_id"], strict=True)) if spells is not None else {}
    )
    amfi["security_id"] = amfi["isin"].map(by_isin)
    write_table(amfi, silver / "amfi_mcap")
    snaps = sorted((bronze / "nse_reference").glob("????-??-??"))
    lists = sorted(snaps[-1].glob("ind_*list*.csv")) if snaps else []
    sector = reference.sector_table(lists)
    sector["security_id"] = sector["isin"].map(by_isin)
    write_table(sector, silver / "sector")
    if not lists:
        notes.append("no NSE index constituent lists in Bronze yet: silver/sector is empty")
    return notes


def build_intraday(
    spark: SparkSession, bronze: Path, silver: Path, spells: pd.DataFrame, only: list[str] | None
) -> None:
    csv_dir = bronze / "intraday_raw" / "extracted" / "FullDataCsv"
    master = pd.read_csv(csv_dir / "master.csv", dtype=str)
    keys = intraday.symbol_map(master, spells)
    bars = intraday.read_intraday(spark, csv_dir, keys, only)
    bars.write.mode("overwrite").partitionBy("year").parquet(str(silver / "intraday_1m"))
