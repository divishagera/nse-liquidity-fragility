"""Corporate-action adjustment from NSE's official records, plus the backward price factors.

Ratios (price after / price before), from the record subject (D-019):
- face-value split or consolidation "From Rs X ... To Rs Y": Y / X
- bonus "a:b" (a new shares for every b held): b / (a + b)
- rights "a:b @ Premium Rs p": theoretical ex-rights price over the last close P,
  (b*P + a*(FV + p)) / ((a + b) * P), only when the issue price FV + p is below P
Demergers, capital reductions and anything else are recorded but not applied.

`adj_factor(t)` is the product of the ratios of the events applied after t, so the latest
prices are unadjusted and adj_close is continuous across each event. The factor only rescales
earlier prices: returns, Amihud, Corwin-Schultz, sigma and ADV use no information from after t.
"""

from __future__ import annotations

import math
import re
from datetime import date

import pandas as pd
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from lf.ingest.dates import parse_nse_date

APPLY_WITHIN = 5  # trading days after the ex-date in which the security must trade
PRICE_KINDS = ("split", "consolidation", "bonus")  # checked against the price move
# Kinds placed on a security's trading day: the adjustable ones, and those that move the price
# without being adjusted (they block the split detector on that day). Dividends etc. are not.
PLACED_KINDS = PRICE_KINDS + ("rights", "demerger", "capital_reduction", "amalgamation")

_RS = r"r[se]\.?\s*([\d.]+)"  # "Rs 10", "Rs10", "Re 1", "Rs.2"
_SPLIT = re.compile(rf"(split|sub-?division).*?from\s*{_RS}.*?to\s*{_RS}", re.I)
_CONSOLIDATION = re.compile(rf"consolidat.*?from\s*{_RS}.*?to\s*{_RS}", re.I)
_BONUS = re.compile(r"bonus\s*(\d+)\s*:\s*(\d+)", re.I)
_RIGHTS = re.compile(rf"rights\s*(\d+)\s*:\s*(\d+)\s*@\s*(?:premium|prm)\.?\s*{_RS}", re.I)
_OTHER = (("demerger", "demerger"), ("capital reduction", "capital_reduction"),
          ("amalgamation", "amalgamation"), ("rights", "rights"))  # fmt: skip


def parse_subject(subject: str, face_value: str | None = None) -> list[dict]:
    """Corporate actions in one record subject, each {kind, ratio, rights terms...}.

    `ratio` is set for splits, consolidations and bonuses; rights carry (a, b, issue_price)
    because their factor needs the last close. Unparsed kinds have ratio None."""
    out: list[dict] = []
    if m := _SPLIT.search(subject):
        x, y = float(m.group(2)), float(m.group(3))
        out.append({"kind": "split", "ratio": y / x if x else None})
    if m := _CONSOLIDATION.search(subject):
        x, y = float(m.group(1)), float(m.group(2))
        out.append({"kind": "consolidation", "ratio": y / x if x else None})
    if m := _BONUS.search(subject):
        a, b = int(m.group(1)), int(m.group(2))
        out.append({"kind": "bonus", "ratio": b / (a + b) if a + b else None})
    if m := _RIGHTS.search(subject):
        fv = pd.to_numeric(face_value, errors="coerce")
        issue = float(fv) + float(m.group(3)) if pd.notna(fv) else None
        out.append({"kind": "rights", "ratio": None, "a": int(m.group(1)),
                    "b": int(m.group(2)), "issue_price": issue})  # fmt: skip
    if not out:
        low = subject.lower()
        kind = next((k for word, k in _OTHER if word in low), None)
        if kind:
            out.append({"kind": kind, "ratio": None})
    return out


def rights_factor(a: int, b: int, issue_price: float | None, prev_close: float) -> float | None:
    """Theoretical ex-rights price / last close for a:b rights at issue_price; None if the issue
    price is unknown or not below the last close (such rights do not dilute the price)."""
    if issue_price is None or not prev_close or issue_price >= prev_close:
        return None
    terp = (b * prev_close + a * issue_price) / (a + b)
    return terp / prev_close


def parse_records(records: list[dict]) -> pd.DataFrame:
    """Official records (NSE API rows) -> one row per parsed action, with the record fields.

    The same action listed twice (same security, ex-date, kind and terms) is kept once."""
    rows = []
    for r in records:
        try:
            ex_date = parse_nse_date(r.get("exDate") or "")
        except (ValueError, IndexError):
            continue  # no usable ex-date ("-")
        actions = parse_subject(r.get("subject") or "", r.get("faceVal"))
        base = {
            "symbol": (r.get("symbol") or "").strip(),
            "isin": (r.get("isin") or "").strip() or None,
            "series": (r.get("series") or "").strip(),
            "ex_date": ex_date,
            "subject": (r.get("subject") or "").strip(),
        }
        for act in actions or [{"kind": "other", "ratio": None}]:
            rows.append({**base, **act})
    cols = ["symbol", "isin", "series", "ex_date", "subject", "kind", "ratio", "a", "b",
            "issue_price"]  # fmt: skip
    df = pd.DataFrame(rows, columns=cols)
    return df.drop_duplicates(["symbol", "isin", "ex_date", "kind", "ratio", "a", "b"])


def resolve_official(ctx: pd.DataFrame) -> pd.DataFrame:
    """Decide which official actions to apply. `ctx` has one row per parsed action with the
    security's first row on or after the ex-date: security_id, apply_date (None if no row within
    APPLY_WITHIN trading days), close, prev_close_row (the security's previous close) and r_raw.

    Split, bonus and consolidation actions on one day are applied together if their combined
    ratio brings the raw return closer to zero; rights are applied whenever their factor exists.
    Returns ctx with `ratio` (filled for rights), `applied` and `reason`."""
    out = ctx.copy()
    out["applied"], out["reason"] = False, None
    for i, r in out.iterrows():
        if r["kind"] == "rights" and pd.notna(r["a"]) and pd.notna(r["prev_close_row"]):
            issue = None if pd.isna(r["issue_price"]) else float(r["issue_price"])
            out.at[i, "ratio"] = rights_factor(int(r["a"]), int(r["b"]), issue, r["prev_close_row"])
    for i, r in out.iterrows():
        if r["kind"] not in PRICE_KINDS + ("rights",):
            out.at[i, "reason"] = f"{r['kind']}: not adjusted"
        elif pd.isna(r["security_id"]):
            out.at[i, "reason"] = "no matching security"
        elif pd.isna(r["apply_date"]):
            out.at[i, "reason"] = f"no trade within {APPLY_WITHIN} trading days of the ex-date"
        elif pd.isna(r["prev_close_row"]):
            out.at[i, "reason"] = "no earlier rows to adjust"
        elif pd.isna(r["ratio"]):
            out.at[i, "reason"] = (
                "rights issue price unknown or not below the last close"
                if r["kind"] == "rights" else "ratio not parsed"
            )  # fmt: skip
        elif r["kind"] == "rights":
            out.at[i, "applied"] = True

    price = out[out["kind"].isin(PRICE_KINDS) & out["reason"].isna()]
    for _, part in price.groupby(["security_id", "apply_date"]):
        total = math.prod(part["ratio"])  # e.g. a split and a bonus on one day (CGCL 2024)
        r_raw = part["r_raw"].iloc[0]
        if abs(r_raw - math.log(total)) < abs(r_raw):
            out.loc[part.index, "applied"] = True
        else:
            out.loc[part.index, "reason"] = (
                f"record without price move: ratio {total:.4g}, close/prev {math.exp(r_raw):.4g}"
            )
    return out


def final_events(
    official: pd.DataFrame, detected: pd.DataFrame, overrides: pd.DataFrame
) -> pd.DataFrame:
    """One row per (security_id, date) with the combined log ratio to apply and its source.

    Overrides (configs/ca_overrides.csv) win: `apply` sets the ratio for that day, `reject`
    removes whatever official or detected event was there."""
    parts = []
    off = official[official["applied"]]
    if len(off):
        g = off.groupby(["security_id", "apply_date"])["ratio"]
        parts.append(
            g.apply(lambda s: math.log(math.prod(s))).rename("log_ratio").reset_index()
            .rename(columns={"apply_date": "date"}).assign(source="official")
        )  # fmt: skip
    det = detected[detected["applied"]] if len(detected) else detected
    if len(det):
        parts.append(det.assign(log_ratio=det["nearest_ratio"].map(math.log), source="detected")[
            ["security_id", "date", "log_ratio", "source"]])  # fmt: skip
    cols = ["security_id", "date", "log_ratio", "source"]
    ev = pd.concat(parts, ignore_index=True) if parts else pd.DataFrame(columns=cols)
    if len(overrides):
        overridden = set(zip(overrides["security_id"], overrides["date"], strict=True))
        keep = [k not in overridden for k in zip(ev["security_id"], ev["date"], strict=True)]
        add = overrides[overrides["action"] == "apply"]
        add = add.assign(log_ratio=add["ratio"].map(math.log), source="override")[cols]
        ev = pd.concat([ev[keep], add], ignore_index=True)
    return ev[cols].sort_values(["security_id", "date"]).reset_index(drop=True)


def read_overrides(path) -> pd.DataFrame:
    df = pd.read_csv(path, dtype=str, keep_default_na=False, comment="#")
    df = df[df["security_id"].str.strip() != ""]
    return pd.DataFrame(
        {
            "security_id": df["security_id"].str.strip(),
            "date": df["date"].map(lambda s: date.fromisoformat(s.strip())),
            "ratio": pd.to_numeric(df["ratio"].replace("", None)),
            "action": df["action"].str.strip().str.lower(),
        }
    )


def apply_events(spark: SparkSession, rows: DataFrame, events: pd.DataFrame) -> DataFrame:
    """Add adj_factor, adj_open/high/low/close, ret and gap_days to `rows` (one row per
    security_id and date, with a `pos` trading-day index)."""
    schema = "security_id string, date date, event_log double"
    ev = spark.createDataFrame(
        [(r.security_id, r.date, float(r.log_ratio)) for r in events.itertuples()], schema
    )
    w = Window.partitionBy("security_id").orderBy("date")
    after = w.rowsBetween(1, Window.unboundedFollowing)
    out = (
        rows.join(F.broadcast(ev), ["security_id", "date"], "left")
        .withColumn("event_log", F.coalesce("event_log", F.lit(0.0)))
        .withColumn("adj_factor", F.exp(F.coalesce(F.sum("event_log").over(after), F.lit(0.0))))
    )
    for c in ("open", "high", "low", "close"):
        out = out.withColumn(f"adj_{c}", F.col(c) * F.col("adj_factor"))
    return (
        out.withColumn("ret", F.log(F.col("adj_close") / F.lag("adj_close").over(w)))
        .withColumn("gap_days", (F.col("pos") - F.lag("pos").over(w)).cast("int"))
        .drop("event_log")
    )
