"""SparkSession factory. Every Spark job gets its session from get_spark() (CLAUDE.md rule 3)."""

from __future__ import annotations

import os
import sys
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

from pyspark.sql import SparkSession

from lf.config import load_yaml, repo_root

MODES = ("local", "cluster")
SYSTEM_TEMURIN_17 = Path("/usr/lib/jvm/temurin-17-jdk")


def java_major_version(java_home: Path) -> int:
    """Major Java version from <java_home>/release, e.g. "17.0.21" -> 17 and "1.8.0_402" -> 8."""
    for line in (Path(java_home) / "release").read_text().splitlines():
        if line.startswith("JAVA_VERSION="):
            parts = line.split("=", 1)[1].strip().strip('"').split(".")
            return int(parts[1] if parts[0] == "1" else parts[0])
    raise ValueError(f"No JAVA_VERSION line in {java_home}/release")


def _default_candidates() -> list[Path]:
    return [SYSTEM_TEMURIN_17, repo_root() / ".tools" / "jdk-17"]


def find_java17(candidates: Iterable[Path] | None = None) -> Path:
    """First Java 17 home among $JAVA_HOME, the dnf Temurin package and .tools/jdk-17."""
    homes = [Path(os.environ["JAVA_HOME"])] if os.environ.get("JAVA_HOME") else []
    homes += list(candidates) if candidates is not None else _default_candidates()
    for home in homes:
        try:
            if java_major_version(home) == 17:
                return home
        except (OSError, ValueError):
            continue
    raise RuntimeError(
        "Spark 3.5 needs Java 17, and none was found in "
        + ", ".join(str(h) for h in homes)
        + ". Run `make jdk` (project-local Temurin 17) or install temurin-17-jdk (DECISIONS D-007)."
    )


def _conf_value(value: Any) -> str:
    return str(value).lower() if isinstance(value, bool) else str(value)


def get_spark(
    mode: str = "local",
    app: str = "lf",
    conf_overrides: Mapping[str, Any] | None = None,
) -> SparkSession:
    """Create or reuse the SparkSession for `mode`, configured from configs/spark.yaml."""
    if mode not in MODES:
        raise ValueError(f"mode must be one of {MODES}, got {mode!r}")

    os.environ["JAVA_HOME"] = str(find_java17())
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    cfg = load_yaml("spark.yaml")
    profile = cfg[mode]
    conf = {**cfg.get("common", {}), **profile.get("conf", {}), **(conf_overrides or {})}

    builder = SparkSession.builder.appName(app).master(profile["master"])
    for key, value in conf.items():
        builder = builder.config(key, _conf_value(value))
    return builder.getOrCreate()
