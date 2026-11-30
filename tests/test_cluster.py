"""Phase 0b acceptance: a job runs on the standalone cluster (skipped when none is running).

The job runs in a subprocess: this test process already holds a local SparkSession, and
getOrCreate() would return it instead of connecting to the cluster.
"""

import json
import socket
import subprocess
import sys
import urllib.request

import pytest

from lf.config import repo_root


def _cluster_up() -> bool:
    try:
        socket.create_connection(("127.0.0.1", 7077), timeout=1).close()
        return True
    except OSError:
        return False


pytestmark = pytest.mark.skipif(not _cluster_up(), reason="no cluster (make cluster-up N=2)")

JOB = """
import json, sys, requests
from pyspark.sql import functions as F
from lf.spark import get_spark
spark = get_spark("cluster", app="lf-cluster-test")
out = sys.argv[1]
df = spark.range(100_000).withColumn("g", F.col("id") % 7)
df.write.mode("overwrite").partitionBy("g").parquet(out)
back = spark.read.parquet(out)
agg = {r.g: r["count"] for r in back.groupBy("g").count().collect()}
sc = spark.sparkContext
ex = requests.get(f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}/executors").json()
print("RESULT " + json.dumps({"master": sc.master, "rows": back.count(), "groups": len(agg),
                              "executors": sum(e["id"] != "driver" for e in ex),
                              "java": sc._jvm.java.lang.System.getProperty("java.version")}))
spark.stop()
"""


def test_master_lists_two_alive_workers():
    d = json.load(urllib.request.urlopen("http://127.0.0.1:8080/json/", timeout=5))
    assert d["status"] == "ALIVE"
    assert sum(w["state"] == "ALIVE" for w in d["workers"]) >= 2


def test_job_runs_in_cluster_mode(tmp_path):
    p = subprocess.run([sys.executable, "-c", JOB, str(tmp_path / "t")], capture_output=True,
                       text=True, cwd=repo_root(), timeout=300)  # fmt: skip
    line = next((ln for ln in p.stdout.splitlines() if ln.startswith("RESULT ")), None)
    assert line, p.stderr[-3000:]
    r = json.loads(line[7:])
    assert r["master"] == "spark://127.0.0.1:7077"
    assert (r["rows"], r["groups"]) == (100_000, 7)
    assert r["executors"] >= 2 and r["java"].startswith("17")
