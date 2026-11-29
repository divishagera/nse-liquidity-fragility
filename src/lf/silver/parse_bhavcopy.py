"""Bhavcopy (old format and UDiFF) and MTO delivery parsers: Bronze files -> typed rows.

Each file is parsed by a plain pandas function (unit-testable), and Spark runs it over the
Bronze files with `binaryFile` + `mapInPandas`. Spark cannot read .zip archives directly, and
this keeps Bronze untouched (no extracted copies).

Text columns are read as strings with no NA sentinels: `NA` is a real series code (D-012).
"""

from __future__ import annotations

import io
import math
import zipfile
from collections.abc import Iterator
from datetime import date

import pandas as pd
from pyspark.sql import DataFrame, SparkSession

from lf.ingest.dates import parse_nse_date
from lf.silver.schema import (
    MTO_FIELDS,
    MTO_SCHEMA,
    OLD_TO_COMMON,
    RAW_SCHEMA,
    UDIFF_TO_COMMON,
)

RAW_COLUMNS = [c.split()[0] for c in RAW_SCHEMA.split(", ")]
FILES_PER_PARTITION = 32  # bounds the Arrow batch: each row carries a whole file


def _parse_date(text: str, fmt: str) -> date:
    return date.fromisoformat(text) if fmt == "udiff" else parse_nse_date(text)


def parse_bhavcopy_bytes(content: bytes) -> pd.DataFrame:
    """One bhavcopy .zip (either format) -> rows with RAW_SCHEMA columns.

    The format is recognised from the header. Old-format files before 2010-2015 have no ISIN
    and no TOTALTRADES column (FEASIBILITY P2); those come out as null."""
    with zipfile.ZipFile(io.BytesIO(content)) as z:
        raw = pd.read_csv(z.open(z.namelist()[0]), dtype=str, keep_default_na=False)
    raw.columns = [c.strip() for c in raw.columns]
    fmt = "old" if "SYMBOL" in raw.columns else "udiff"
    mapping = OLD_TO_COMMON if fmt == "old" else UDIFF_TO_COMMON
    df = raw[[c for c in mapping if c in raw.columns]].rename(columns=mapping)
    for c in df.columns:
        df[c] = df[c].str.strip().replace("", None)
    df["date"] = df["date"].map(lambda t: _parse_date(t, fmt))
    for c in ("open", "high", "low", "close", "prev_close", "traded_value"):
        df[c] = pd.to_numeric(df[c]).astype("float64")
    for c in ("volume", "num_trades"):
        df[c] = (
            pd.to_numeric(df[c]).astype("Int64") if c in df else pd.array([None] * len(df), "Int64")
        )
    if "isin" not in df:
        df["isin"] = None
    df["source_format"] = fmt
    return df[RAW_COLUMNS]


def parse_mto_bytes(content: bytes) -> pd.DataFrame:
    """One MTO_DDMMYYYY.DAT file -> (date, symbol, series, mto_volume, deliverable_qty,
    delivery_pct). Data rows have 7 fields; the header names only 6 (D-012)."""
    lines = content.decode("utf-8", errors="replace").splitlines()
    day = pd.to_datetime(lines[1].split(",")[2], format="%d%m%Y").date()
    rows = [ln.split(",") for ln in lines[4:] if ln.strip()]
    df = pd.DataFrame([r for r in rows if len(r) == len(MTO_FIELDS)], columns=MTO_FIELDS)
    df = df[df["record_type"] == "20"]
    out = pd.DataFrame({"date": [day] * len(df)})
    for c in ("symbol", "series"):
        out[c] = df[c].str.strip().values
    out["mto_volume"] = pd.to_numeric(df["mto_volume"]).astype("Int64").values
    out["deliverable_qty"] = pd.to_numeric(df["deliverable_qty"]).astype("Int64").values
    out["delivery_pct"] = pd.to_numeric(df["delivery_pct"]).astype("float64").values
    return out


def _over_files(spark: SparkSession, paths: list[str], parse, schema: str) -> DataFrame:
    if not paths:
        return spark.createDataFrame([], schema)
    files = spark.read.format("binaryFile").load(paths).select("path", "content")
    files = files.repartition(max(1, math.ceil(len(paths) / FILES_PER_PARTITION)), "path")

    def run(batches: Iterator[pd.DataFrame]) -> Iterator[pd.DataFrame]:
        for batch in batches:
            for content in batch["content"]:
                yield parse(bytes(content))

    return files.mapInPandas(run, schema=schema)


def read_bhavcopy(spark: SparkSession, paths: list[str]) -> DataFrame:
    """All rows of the given bhavcopy files, both formats, in RAW_SCHEMA."""
    return _over_files(spark, paths, parse_bhavcopy_bytes, RAW_SCHEMA)


def read_mto(spark: SparkSession, paths: list[str]) -> DataFrame:
    return _over_files(spark, paths, parse_mto_bytes, MTO_SCHEMA)
