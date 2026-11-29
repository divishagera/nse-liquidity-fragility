"""silver/intraday_1m: the Kaggle 1-minute bars, regular session only, with security_id.

- Timestamps look like '2017-01-02 09:15:00+05:30'. The first 19 characters are IST wall time
  and are stored as TIMESTAMP_NTZ (no zone), so Spark, pandas, Polars and DuckDB all read 09:15
  as 09:15. A zoned TIMESTAMP would be stored as UTC and show up as 03:45 outside Spark. The
  offset is kept as a column for the QA check (Phase 1 found only +05:30).
- Only 09:15-15:29 bars are kept, which drops the Muhurat evenings and the 15:30 bars (P13).
- Empty rows (all values null, e.g. the March 2020 trading halts) are kept as missing, not
  filled (P10).
- File keys mangle '&' and '-' (M_M__EQ__NSE__NSE__MINUTE is M&M), so the symbol comes from
  master.csv (P12). Stocks get the security_id whose symbol was traded last on or before the
  dataset's end; index files get none.
"""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pandas as pd
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

SESSION_FIRST, SESSION_LAST = "09:15", "15:29"
DATASET_END = date(2021, 1, 1)
CSV_SCHEMA = "timestamp string, open double, high double, low double, close double, volume double"
COLUMNS = ["ts", "date", "tradingsymbol", "security_id", "segment", "open", "high", "low",
           "close", "volume", "utc_offset"]  # fmt: skip


def symbol_map(master: pd.DataFrame, spells: pd.DataFrame) -> pd.DataFrame:
    """key -> tradingsymbol, segment, security_id (None for indices or unmatched symbols)."""
    live = spells[spells["first_date"] <= DATASET_END]
    last = live.sort_values("last_date").groupby("symbol_raw").tail(1)
    sid = dict(zip(last["symbol_raw"], last["security_id"], strict=True))
    out = master[["key", "tradingsymbol", "segment"]].copy()
    out["security_id"] = [
        sid.get(s) if seg == "NSE" else None
        for s, seg in zip(out["tradingsymbol"], out["segment"], strict=True)
    ]
    return out


def read_intraday(
    spark: SparkSession, csv_dir: Path, keys: pd.DataFrame, only: list[str] | None = None
) -> DataFrame:
    """Session bars of every file in `keys` (or the `only` keys), as COLUMNS plus year."""
    keys = keys if only is None else keys[keys["key"].isin(only)]
    paths = [str(Path(csv_dir) / f"{k}.csv") for k in keys["key"]]
    km = spark.createDataFrame(keys, "key string, tradingsymbol string, segment string, "
                                     "security_id string")  # fmt: skip
    bars = (
        spark.read.csv(paths, header=True, schema=CSV_SCHEMA)
        .withColumn("key", F.regexp_extract(F.input_file_name(), r"([^/]+)\.csv$", 1))
        .withColumn("ts", F.to_timestamp_ntz(F.substring("timestamp", 1, 19)))
        .withColumn("utc_offset", F.substring("timestamp", 20, 6))
        .withColumn("hhmm", F.date_format("ts", "HH:mm"))
        .where(F.col("hhmm").between(SESSION_FIRST, SESSION_LAST))
        .withColumn("date", F.to_date("ts"))
        .withColumn("volume", F.col("volume").cast("long"))
    )
    return bars.join(F.broadcast(km), "key").select(*COLUMNS).withColumn("year", F.year("date"))
