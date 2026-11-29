"""Phase 3 Silver CLI: build the Silver tables from Bronze, then write the QA report.

    python -m lf.silver build --sample                      # 2024-05-01 to 2024-08-31
    python -m lf.silver build --start 2019-01-01 --end 2020-12-31
    python -m lf.silver build --tables reference            # daily | reference | intraday
    python -m lf.silver qa                                  # report from data/silver/ only

`build` runs the QA report at the end when silver/daily exists.
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import date

import pandas as pd

from lf.config import paths
from lf.ingest.manifest import Manifest
from lf.silver import build, quality
from lf.spark import get_spark

FULL_RANGE = (date(2005, 1, 1), date(2025, 12, 31))
SAMPLE_RANGE = (date(2024, 5, 1), date(2024, 8, 31))  # crosses the 2024-07-08 UDiFF switch
SAMPLE_INTRADAY = ["RELIANCE__EQ__NSE__NSE__MINUTE", "M_M__EQ__NSE__NSE__MINUTE",
                   "NIFTY_50__EQ__INDICES__NSE__MINUTE"]  # fmt: skip
TABLES = ("daily", "reference", "intraday")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m lf.silver", description=__doc__.splitlines()[0]
    )
    parser.add_argument("command", choices=["build", "qa"])
    parser.add_argument("--start", type=date.fromisoformat, default=FULL_RANGE[0])
    parser.add_argument("--end", type=date.fromisoformat, default=FULL_RANGE[1])
    parser.add_argument(
        "--sample", action="store_true", help="2024-05 to 2024-08, 3 intraday files"
    )
    parser.add_argument(
        "--tables", default=",".join(TABLES), help="comma list of " + ", ".join(TABLES)
    )
    args = parser.parse_args(argv)
    start, end = SAMPLE_RANGE if args.sample else (args.start, args.end)
    tables = [t.strip() for t in args.tables.split(",") if t.strip()]
    if unknown := set(tables) - set(TABLES):
        parser.error(f"unknown tables: {sorted(unknown)}")

    p = paths()
    bronze, silver, meta = p["bronze"], p["silver"], p["meta"]
    qa_dir = p["reports"] / "tables"
    spark = get_spark("local", app="lf-silver")
    info_path = silver / "_build_info.json"

    if args.command == "build":
        spells = None
        if "daily" in tables:
            with Manifest(meta / "bronze_manifest.sqlite") as manifest:
                b = build.build_daily(spark, manifest, bronze, start, end)
                build.write_daily(b, silver)
            spells = b.spells
            info = {
                "start": str(start), "end": str(end), "trading_days": len(b.calendar),
                "series_counts": b.series_counts.to_dict("list"), "notes": b.notes,
            }  # fmt: skip
            info_path.write_text(json.dumps(info, indent=2) + "\n")
            print(f"daily: {len(b.calendar)} trading days, {b.spells['security_id'].nunique():,} "
                  f"securities, {len(b.events):,} adjustment events")  # fmt: skip
        elif (silver / "security_master").exists():
            spells = pd.read_parquet(silver / "security_master")
        if "reference" in tables:
            notes = build.build_reference(bronze, silver, spells)
            if info_path.exists():
                info = json.loads(info_path.read_text())
                info["notes"] = [n for n in info["notes"] if "silver/sector" not in n] + notes
                info_path.write_text(json.dumps(info, indent=2) + "\n")
            print("reference: index_daily, vix_daily, amfi_mcap, sector")
        if "intraday" in tables:
            if spells is None:
                parser.error("intraday needs silver/security_master: build daily first")
            build.build_intraday(spark, bronze, silver, spells,
                                 SAMPLE_INTRADAY if args.sample else None)  # fmt: skip
            print("intraday_1m written")

    if (silver / "daily").exists() and info_path.exists():
        r = quality.report(spark, silver, qa_dir)
        print(f"QA: {r['extreme']:,} of {r['returns']:,} returns with |ret| > {quality.EXTREME} "
              f"and closes >= Rs 1 ({r['share']:.4%}; {r['sub_rupee']:,} sub-rupee apart), "
              f"duplicates {r['duplicates']}: "
              f"{'PASS' if r['passed'] else 'FAIL'}; wrote {qa_dir / 'silver_qa.md'}")  # fmt: skip
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
