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


# ---------------------------------------------------------------- D-039 additions


def test_crossovers_by_hand():
    piv = pd.DataFrame({"spark": [5.0, 4.0, 3.0], "a": [1.0, 5.0, 9.0], "b": [9.0, 9.0, 9.0],
                        "c": [1.0, 1.0, 1.0]}, index=[10, 100, 1000])  # fmt: skip
    cross = analyse.crossovers(piv)
    assert cross == {"a": (10, 100), "b": (None, 10), "c": None}


def test_weak_scaling_efficiency_by_hand():
    e3 = pd.DataFrame({"cores": [1, 2, 4], "seconds": [10.0, 12.5, 20.0]})
    assert analyse.weak_efficiency(e3)["efficiency"].tolist() == pytest.approx([1.0, 0.8, 0.5])


def test_swap_power_and_rss_readers(tmp_path):
    vm = tmp_path / "vmstat"
    vm.write_text("nr_free_pages 1\npswpin 256\npswpout 512\n")
    before = workloads.swap_pages(vm)
    assert before == {"pswpin": 256, "pswpout": 512}
    after = {"pswpin": 256 + 256, "pswpout": 512 + 1024}  # 1 MB in, 4 MB out (4 KiB pages)
    assert workloads.swap_mb(before, after) == {"swap_in_mb": 1.0, "swap_out_mb": 4.0}
    assert workloads.swap_pages(tmp_path / "missing") == {}
    ps = tmp_path / "ps"
    for name, typ, online in (("AC", "Mains", "0"), ("BAT0", "Battery", None)):
        (ps / name).mkdir(parents=True)
        (ps / name / "type").write_text(typ + "\n")
        if online is not None:
            (ps / name / "online").write_text(online + "\n")
    assert workloads.power_state(ps) == "battery"
    (ps / "AC" / "online").write_text("1\n")
    assert workloads.power_state(ps) == "ac"
    assert workloads.power_state(tmp_path / "none") == "unknown"
    assert workloads.peak_rss_mb() > 0
    assert workloads.vm_hwm_mb("Name:\tjava\nVmPeak:\t 9000 kB\nVmHWM:\t  204800 kB\n") == 200.0
    assert workloads.vm_hwm_mb("Name:\tjava\n") is None


def test_configs_cover_every_experiment_and_cluster_shapes():
    from lf.bench import run
    from lf.config import load_yaml

    cfg = load_yaml("experiments.yaml")
    meta = {"subsets": {str(f): {"rows": 100} for f in cfg["e1"]["fractions"]},
            "e4": {f: {"path": "x", "mb": 1} for f in cfg["e4"]["formats"]},
            "e5": {lay: {"path": "y", "mb": 1} for lay in cfg["e5"]["layouts"]}}  # fmt: skip
    cs = run.configs(cfg, meta)
    assert {c["exp"] for c in cs} == {"E1", "E2", "E3", "E4", "E5", "E6", "E7", "E8"}
    e2 = [c for c in cs if c["exp"] == "E2"]
    assert {c["workload"] for c in e2} == {"features", "intraday", "mc"}
    assert sorted({(c["workers"], c["cores_per_worker"], c["worker_mem_mb"]) for c in e2}) == [
        (1, 1, 4096), (1, 2, 4096), (2, 2, 2048), (4, 2, 1024)]  # fmt: skip
    e3 = {c["cores"]: c["P"] for c in cs if c["exp"] == "E3"}
    assert e3 == {1: 100, 2: 200, 4: 400, 8: 800}
    e5 = [c for c in cs if c["exp"] == "E5"]
    assert len(e5) == 15 and all(
        c["conf"]["spark.sql.shuffle.partitions"] == c["shuffle_partitions"] for c in e5
    )
    # cluster configurations come grouped by shape, so the cluster starts once per shape
    shapes = [run.shape_key(c) for c in cs if run.shape_key(c)]
    assert shapes == sorted(shapes, key=lambda s: s[0] * s[1])


def test_worker_spark_conf_local_and_cluster():
    from lf.bench import worker

    assert worker.spark_conf({"cores": 4, "conf": {"x": 1}}) == {"spark.master": "local[4]",
                                                                 "x": 1}  # fmt: skip
    c = worker.spark_conf({"mode": "cluster", "cores": 4, "cores_per_worker": 2,
                           "worker_mem_mb": 2048})  # fmt: skip
    assert c == {"spark.executor.cores": 2, "spark.executor.memory": "2048m",
                 "spark.cores.max": 4}  # fmt: skip


def test_run_refuses_battery(monkeypatch):
    from lf.bench import run

    monkeypatch.setattr(run, "power_state", lambda: "battery")
    assert run.main(["--only", "E1"]) == 2


def test_analyse_writes_every_section_from_results_alone(tmp_path):
    def rec(cfg, secs):
        return [{"config": cfg, "git": "abc", "warmup": i == 0, "seconds": s, "power": "ac",
                 "spark": {"shuffleWriteBytes": 2**20, "stages": 3}}
                for i, s in enumerate([99.0, secs, secs])]  # fmt: skip

    lines = []
    for eng, base in (("spark", 4.0), ("pandas", 1.0)):
        for rows, f in ((100, 0.1), (1000, 1.0)):
            t = base * rows / 100 if eng == "pandas" else base + rows / 1000
            lines += rec({"exp": "E1", "workload": "features", "engine": eng, "fraction": f,
                          "rows": rows}, t)  # fmt: skip
    for cores, w_, c_ in ((1, 1, 1), (2, 1, 2), (4, 2, 2)):
        for wl in ("features", "mc", "intraday"):
            lines += rec(
                {
                    "exp": "E2",
                    "workload": wl,
                    "engine": "spark",
                    "mode": "cluster",
                    "workers": w_,
                    "cores_per_worker": c_,
                    "cores": cores,
                },
                8.0 / cores,
            )
        lines += rec({"exp": "E3", "workload": "mc", "engine": "spark", "mode": "cluster",
                      "workers": w_, "cores_per_worker": c_, "cores": cores, "P": 100 * cores},
                     5.0 + cores)  # fmt: skip
    for lay in ("none", "year"):
        for n in (8, 200):
            lines += rec({"exp": "E5", "workload": "e5", "engine": "spark", "layout": lay,
                          "shuffle_partitions": n}, 3.0)  # fmt: skip
    lines += rec({"exp": "E6", "workload": "score", "engine": "spark", "cache": False}, 4.0)
    lines += rec({"exp": "E6", "workload": "score", "engine": "spark", "cache": True}, 2.0)
    lines += rec({"exp": "E7", "workload": "grid", "engine": "spark",
                  "strategy": "sort_merge"}, 6.0)  # fmt: skip
    lines += rec({"exp": "E8", "workload": "intraday", "engine": "spark", "aqe": True}, 5.0)
    path = tmp_path / "r.jsonl"
    path.write_text("\n".join(json.dumps(x) for x in lines) + "\n")
    text = analyse.analyse(analyse.load(path), tmp_path, analyse.failures(path))
    for title in (
        "E1/E9",
        "E2: strong scaling (standalone cluster",
        "E3: weak scaling",
        "E5: shuffle partitions",
        "E6: caching",
        "E7: join strategy",
        "E8: adaptive",
    ):
        assert title in text, title
    assert "Spark overtakes pandas between 100 and 1,000 rows" in text
    for png in ("e1_runtime_vs_size", "e2_speedup", "e3_weak_scaling", "e5_partitioning"):
        assert (tmp_path / f"{png}.png").exists()
    e6 = text.split("E6: caching")[1].split("##")[0]
    assert "0.5" in e6  # cache on takes half the time of cache off (vs_first)


def test_bucketed_layout_drops_the_security_shuffle_and_matches_a_path_read(spark, tmp_path):
    """E5 year_bucket (D-039): registered in a session the way lf.bench.worker does it, the
    bucketed table feeds the security_id windows without a shuffle, and gives the same rows.
    That needs the calendar join to be a broadcast join, as it is on data this small; on the
    full panel it is a sort-merge join on date and the buckets go unused (D-039)."""
    from pandas.testing import assert_frame_equal
    from pyspark.sql import functions as F
    from test_features_spark import synthetic

    from lf.bench import workloads as w
    from lf.features import daily, spec

    rows, _ = synthetic(spark)
    plain = str(tmp_path / "plain")
    rows.withColumn("year", F.year("date")).write.partitionBy("year").parquet(plain)
    (spark.read.parquet(plain).repartition(2, "security_id").write.partitionBy("year")
     .bucketBy(2, "security_id").sortBy("security_id", "date")
     .option("path", str(tmp_path / "bucketed")).saveAsTable(w.BUCKETED_TABLE))  # fmt: skip
    w.register_bucketed(spark, str(tmp_path / "bucketed"), 2)

    def build(src):
        r = src.select(*daily.INPUT_COLUMNS)
        return daily.features(spark, r, r).select(*spec.DAILY_COLUMNS)

    aqe = spark.conf.get("spark.sql.adaptive.enabled")
    spark.conf.set("spark.sql.adaptive.enabled", "false")
    try:
        b, p = build(spark.table(w.BUCKETED_TABLE)), build(spark.read.parquet(plain))
        plan_b = b._jdf.queryExecution().executedPlan().toString()
        plan_p = p._jdf.queryExecution().executedPlan().toString()
        assert "SelectedBucketsCount: 2 out of 2" in plan_b
        assert "hashpartitioning(security_id" not in plan_b
        assert "hashpartitioning(security_id" in plan_p  # the shuffle the layout removes
        key = ["security_id", "date"]
        assert_frame_equal(b.toPandas().sort_values(key).reset_index(drop=True),
                           p.toPandas().sort_values(key).reset_index(drop=True))  # fmt: skip
    finally:
        spark.conf.set("spark.sql.adaptive.enabled", aqe)
        spark.sql(f"DROP TABLE IF EXISTS {w.BUCKETED_TABLE}")


def test_resume_keeps_only_configurations_finished_on_ac():
    from lf.bench import run

    def rec(cfg, warm, power="ac", **kw):
        return {"config": {**cfg, "warmup": 1, "measured": 3}, "warmup": warm, "power": power,
                "seconds": 1.0, **kw}  # fmt: skip

    a = {"exp": "E1", "workload": "mc", "P": 10, "path": "/old/copy"}
    b = {"exp": "E1", "workload": "mc", "P": 5000}
    c = {"exp": "E4", "workload": "e4", "fmt": "csv", "size_mb": 700.0}
    rows = (
        [rec(a, True)]
        + [rec(a, False)] * 3  # done: warm-up + 3 measured on AC
        + [rec(b, True)]
        + [rec(b, False)] * 2
        + [rec(b, False, "battery")]  # one on battery
        + [rec(c, True)]
        + [rec(c, False)] * 2
    )  # interrupted after 2 measured runs
    done, rest = run.finished(rows)
    assert done == {run.config_key(rows[0]["config"])}
    assert len(rest) == 4 + 3
    # the input copy's path and size do not decide whether a configuration matches
    moved = {**a, "path": "/new/copy", "warmup": 1, "measured": 3}
    assert run.config_key(moved) in done
