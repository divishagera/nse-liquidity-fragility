"""Liquidation cost and days to liquidate (PLAN Appendix A; D-001)."""

from __future__ import annotations

import numpy as np

DAYS_TOLERANCE = 1e-9  # D-001: stops float error from adding a day at whole numbers


def cost(S, sigma, adv, Q, Y):
    """Cost as a fraction of position value: 0.5 * S + Y * sigma * sqrt(Q / ADV)."""
    return 0.5 * np.asarray(S) + Y * np.asarray(sigma) * np.sqrt(np.asarray(Q) / np.asarray(adv))


def days(Q, adv, p):
    """ceil(Q / (p * ADV) - 1e-9): partial days count as a full trading day."""
    return np.ceil(np.asarray(Q) / (p * np.asarray(adv)) - DAYS_TOLERANCE).astype(int)


def scenario_params(spec: dict, k: float, s: float) -> tuple[float, float]:
    """(k, s) applied by one scenario: {"vol": bool, "volume": bool} -> (k or 1, s or 0)."""
    return (k if spec["vol"] else 1.0, s if spec["volume"] else 0.0)
