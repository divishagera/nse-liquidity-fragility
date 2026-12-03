"""Untimed benchmark inputs in data/bench/: security subsets for E1/E9 (and E2), E4 file copies
and E5 storage layouts.

python -m lf.bench.prepare [--only subsets|e4|e5] [--cleanup]   # --cleanup deletes e4/ and e5/
"""

from __future__ import annotations

import argparse
import json
import shutil
import zlib
from pathlib import Path

import duckdb
import pandas as pd

from lf.config import load_yaml, paths, repo_root
from lf.features.daily import INPUT_COLUMNS

BENCH = repo_root() / "data" / "bench"


def in_subset(security_id: str, fraction: float) -> bool:
    """Deterministic and nested: a security in the 1% subset is in every larger one."""
    return zlib.crc32(security_id.encode()) % 10_000 < round(fraction * 10_000)


def subset_dir(fraction: float) -> Path:
    return BENCH / "subsets" / f"f{round(fraction * 100):03d}"


def dir_mb(path: Path) -> float:
    return round(sum(f.stat().st_size for f in path.rglob("*") if f.is_file()) / 2**20, 1)


def prepare_subsets(silver: Path, fractions: list[float], start, end) -> dict:
    cols = INPUT_COLUMNS + ["year"]  # INPUT_COLUMNS already has close
    df = pd.read_parquet(silver, columns=cols)
    df = df[(df["date"] >= start) & (df["date"] <= end)]
    ids = df["security_id"].unique()
    meta = {}
    for f in fractions:
        keep = {s for s in ids if in_subset(s, f)}
        out = subset_dir(f)
        if out.exists():
            shutil.rmtree(out)
        part = df[df["security_id"].isin(keep)]
        part.to_parquet(out, partition_cols=["year"], index=False)
        meta[str(f)] = {"rows": len(part), "securities": len(keep), "mb": dir_mb(out)}
    return meta


def prepare_e4(silver: Path, start, end) -> dict:
    """CSV and single-file Parquet copies of silver/daily for [start, end] (disk: D-036)."""
    e4 = BENCH / "e4"
    e4.mkdir(parents=True, exist_ok=True)
    src = (f"(SELECT * FROM read_parquet('{silver}/*/*.parquet', hive_partitioning = true) "
           f"WHERE date BETWEEN DATE '{start}' AND DATE '{end}')")  # fmt: skip
    con = duckdb.connect()
    con.sql(f"COPY (SELECT * EXCLUDE (year) FROM {src} ORDER BY date, security_id) "
            f"TO '{e4 / 'daily.csv'}' (HEADER)")  # fmt: skip
    con.sql(f"COPY (SELECT * EXCLUDE (year) FROM {src} ORDER BY date, security_id) "
            f"TO '{e4 / 'daily.parquet'}' (FORMAT parquet)")  # fmt: skip
    return {
        "csv": {"path": str(e4 / "daily.csv"),
                "mb": round((e4 / "daily.csv").stat().st_size / 2**20, 1)},
        "parquet": {"path": str(e4 / "daily.parquet"),
                    "mb": round((e4 / "daily.parquet").stat().st_size / 2**20, 1)},
        "parquet_partitioned": {"path": str(silver), "mb": dir_mb(silver)},
    }  # fmt: skip


def prepare_e5(silver: Path, buckets: int) -> dict:
    """E5 layouts of silver/daily (2005-2025): one unpartitioned Parquet file, the year-
    partitioned Silver table itself, and a Spark bucketed table partitioned by year with
    `buckets` hash buckets of security_id (D-004, D-039). The bucketed copy is written with one
    task per bucket, so each year holds `buckets` files."""
    from lf.bench.workloads import BUCKETED_TABLE, WAREHOUSE
    from lf.spark import get_spark

    e5 = BENCH / "e5"
    e5.mkdir(parents=True, exist_ok=True)
    single = e5 / "daily.parquet"
    duckdb.connect().sql(
        f"COPY (SELECT * EXCLUDE (year) FROM read_parquet('{silver}/*/*.parquet', "
        f"hive_partitioning = true) ORDER BY date, security_id) TO '{single}' (FORMAT parquet)"
    )
    bucketed = e5 / "bucketed"
    spark = get_spark("local", app="bench-prepare-e5", conf_overrides=WAREHOUSE)
    (spark.read.parquet(str(silver)).repartition(buckets, "security_id").write
     .mode("overwrite").partitionBy("year").bucketBy(buckets, "security_id")
     .sortBy("security_id", "date").option("path", str(bucketed))
     .saveAsTable(BUCKETED_TABLE))  # fmt: skip
    spark.stop()
    return {
        "none": {"path": str(single), "mb": round(single.stat().st_size / 2**20, 1)},
        "year": {"path": str(silver), "mb": dir_mb(silver)},
        "year_bucket": {"path": str(bucketed), "mb": dir_mb(bucketed)},
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m lf.bench.prepare")
    parser.add_argument("--cleanup", action="store_true", help="delete the E4 and E5 copies")
    parser.add_argument("--only", choices=["subsets", "e4", "e5"], help="prepare one part (disk)")
    args = parser.parse_args(argv)
    if args.cleanup:
        for part in ("e4", "e5", "warehouse"):
            shutil.rmtree(BENCH / part, ignore_errors=True)
        return 0
    cfg = load_yaml("experiments.yaml")
    silver = paths()["silver"] / "daily"
    path = BENCH / "meta.json"
    meta = json.loads(path.read_text()) if path.exists() else {}
    if args.only in (None, "subsets"):
        meta["subsets"] = prepare_subsets(silver, cfg["e1"]["fractions"], cfg["start"], cfg["end"])
    if args.only in (None, "e4"):
        meta["e4"] = prepare_e4(silver, cfg["e4"]["start"], cfg["e4"]["end"])
    if args.only in (None, "e5"):
        meta["e5"] = prepare_e5(silver, cfg["e5"]["buckets"])
    BENCH.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(meta, indent=2) + "\n")
    print(json.dumps(meta, indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
