"""Repo-relative configuration: YAML files in configs/ and data lake paths."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

import yaml


def repo_root() -> Path:
    """Repo root: $LF_ROOT if set, else two levels above src/lf/ (editable install)."""
    env = os.environ.get("LF_ROOT")
    if env:
        return Path(env).resolve()
    return Path(__file__).resolve().parents[2]


def load_yaml(name: str) -> dict[str, Any]:
    """Load configs/<name> as a dict."""
    with open(repo_root() / "configs" / name, encoding="utf-8") as f:
        return yaml.safe_load(f) or {}


def paths() -> dict[str, Path]:
    """Data lake and report locations from configs/paths.yaml, as absolute paths.

    Symlinks are not resolved, so data/ can point to another disk while jobs keep using the
    repo path (the path the cluster containers mount).
    """
    root = repo_root()
    return {key: root / value for key, value in load_yaml("paths.yaml").items()}
