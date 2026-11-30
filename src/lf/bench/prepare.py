"""Untimed benchmark inputs in data/bench/: security subsets for E1/E9 and E4 file copies.

python -m lf.bench.prepare [--cleanup]   # --cleanup deletes the E4 copies afterwards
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


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m lf.bench.prepare")
    parser.add_argument("--cleanup", action="store_true", help="delete the E4 copies")
    parser.add_argument("--only", choices=["subsets", "e4"], help="prepare one part (disk)")
    args = parser.parse_args(argv)
    if args.cleanup:
        shutil.rmtree(BENCH / "e4", ignore_errors=True)
        return 0
    cfg = load_yaml("experiments.yaml")
    silver = paths()["silver"] / "daily"
    path = BENCH / "meta.json"
    meta = json.loads(path.read_text()) if path.exists() else {}
    if args.only in (None, "subsets"):
        meta["subsets"] = prepare_subsets(silver, cfg["e1"]["fractions"], cfg["start"], cfg["end"])
    if args.only in (None, "e4"):
        meta["e4"] = prepare_e4(silver, cfg["e4"]["start"], cfg["e4"]["end"])
    BENCH.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(meta, indent=2) + "\n")
    print(json.dumps(meta, indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
