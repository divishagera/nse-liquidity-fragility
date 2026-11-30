"""Phase 11: benchmark harness pieces."""

import json
from datetime import date

import pandas as pd
import pytest
from test_baseline_parity import market

from lf.bench import analyse, prepare, workloads


def test_subsets_are_deterministic_and_nested():
    ids = [f"S{i:05d}" for i in range(5000)]
    small = {s for s in ids if prepare.in_subset(s, 0.01)}
    mid = {s for s in ids if prepare.in_subset(s, 0.25)}
    assert small <= mid and {s for s in ids if prepare.in_subset(s, 1.0)} == set(ids)
    assert small == {s for s in ids if prepare.in_subset(s, 0.01)}
    assert 0.20 < len(mid) / len(ids) < 0.30  # about a quarter


def test_stage_totals_only_count_new_stages():
    stages = [
        {"stageId": 3, "executorRunTime": 999, "inputBytes": 999, "peakExecutionMemory": 999},
        {"stageId": 4, "executorRunTime": 10, "inputBytes": 100, "shuffleWriteBytes": 5,
         "peakExecutionMemory": 40},
        {"stageId": 5, "executorRunTime": 20, "inputBytes": 0, "diskBytesSpilled": 7,
         "peakExecutionMemory": 60},
    ]  # fmt: skip
    t = workloads.stage_totals(stages, after_id=3)
    assert (t["executorRunTime"], t["inputBytes"], t["shuffleWriteBytes"]) == (30, 100, 5)
    assert (t["diskBytesSpilled"], t["peakExecutionMemory"], t["stages"]) == (7, 60, 2)


def test_medians_skip_warmup_and_speedup_efficiency(tmp_path):
    lines = []
    for cores, secs in ((1, [99, 8.0, 8.2]), (2, [99, 4.0, 4.4]), (4, [99, 2.5, 2.5])):
        for i, s in enumerate(secs):
            cfg = {"exp": "E2", "workload": "mc", "engine": "spark", "cores": cores}
            lines.append({"config": cfg,
                          "git": "abc", "warmup": i == 0, "seconds": s})  # fmt: skip
    path = tmp_path / "r.jsonl"
    path.write_text("\n".join(json.dumps(x) for x in lines) + "\n")
    df = analyse.load(path)
    m = analyse.medians(df, ["workload", "cores"])
    assert m["seconds"].tolist() == [8.1, 4.2, 2.5] and m["runs"].tolist() == [2, 2, 2]
    s = analyse.speedup(m)
    assert s["speedup"].tolist() == pytest.approx([1.0, 8.1 / 4.2, 8.1 / 2.5])
    assert s["efficiency"].tolist() == pytest.approx([1.0, 8.1 / 4.2 / 2, 8.1 / 2.5 / 4])


def test_single_node_workload_runs_on_a_partitioned_subset(tmp_path):
    rows = market().assign(close=10.0, year=2024)
    rows["date"] = pd.to_datetime(rows["date"]).dt.date
    rows.to_parquet(tmp_path / "sub", partition_cols=["year"], index=False)
    for engine in ("pandas", "polars", "duckdb"):
        n = workloads.single_node(
            engine, str(tmp_path / "sub"), date(2024, 1, 1), date(2024, 12, 31)
        )
        assert n == len(rows)
