"""Column mappings, Spark schemas and filters shared by the Silver builders.

The bhavcopy mappings were written from the real headers in Phase 1 (FEASIBILITY.md §3); both
formats are read by column name, never by position (D-012). Columns not listed are dropped.
"""

from __future__ import annotations

import re

OLD_TO_COMMON = {
    "TIMESTAMP": "date", "SYMBOL": "symbol", "SERIES": "series", "ISIN": "isin",
    "OPEN": "open", "HIGH": "high", "LOW": "low", "CLOSE": "close", "LAST": "last",
    "PREVCLOSE": "prev_close", "TOTTRDQTY": "volume", "TOTTRDVAL": "traded_value",
    "TOTALTRADES": "num_trades",
}  # fmt: skip
UDIFF_TO_COMMON = {
    "TradDt": "date", "TckrSymb": "symbol", "SctySrs": "series", "ISIN": "isin",
    "OpnPric": "open", "HghPric": "high", "LwPric": "low", "ClsPric": "close", "LastPric": "last",
    "PrvsClsgPric": "prev_close", "TtlTradgVol": "volume", "TtlTrfVal": "traded_value",
    "TtlNbOfTxsExctd": "num_trades",
}  # fmt: skip
# MTO data rows have 7 fields but the header names only 6 (series is unnamed): parse by position.
MTO_FIELDS = ["record_type", "sr_no", "symbol", "series", "mto_volume", "deliverable_qty",
              "delivery_pct"]  # fmt: skip

PRICE_COLS = ("open", "high", "low", "close", "prev_close")
RAW_SCHEMA = (
    "date date, symbol string, series string, isin string, open double, high double, "
    "low double, close double, prev_close double, volume long, traded_value double, "
    "num_trades long, source_format string"
)
MTO_SCHEMA = (
    "date date, symbol string, series string, mto_volume long, deliverable_qty long, "
    "delivery_pct double"
)
DAILY_COLUMNS = [
    "date", "security_id", "isin", "symbol", "symbol_raw", "series",
    "open", "high", "low", "close", "prev_close", "volume", "traded_value", "num_trades",
    "deliverable_qty", "delivery_pct", "adj_factor", "adj_open", "adj_high", "adj_low",
    "adj_close", "ret", "gap_days", "source_format",
]  # fmt: skip

# Equity series kept in silver/daily, as one history per stock (D-018): BE and BZ are
# trade-for-trade segments that stocks move in and out of; a stock is never in two on one day.
KEEP_SERIES = ("EQ", "BE", "BZ")

# Indian ISINs: "IN" + issuer type (E = company) + 4-character issuer code + 2-digit security
# type + 2-digit serial + check digit. Type 01 is equity shares; 2024 data also shows 20 for
# rights entitlements (*-RE symbols). INF... are mutual fund units, i.e. ETFs (D-018).
_EQUITY_ISIN = re.compile(r"^INE[0-9A-Z]{4}01[0-9A-Z]{2}[0-9]$")


def is_equity_isin(isin: str | None) -> bool:
    return bool(isin) and bool(_EQUITY_ISIN.match(isin))
