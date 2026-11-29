"""URLs of the raw sources. Patterns verified against the live archives in Phase 1."""

from __future__ import annotations

import re
from datetime import date
from urllib.parse import unquote, urljoin

NSE_ARCHIVES = "https://nsearchives.nseindia.com"
OLD_FORMAT_LAST_DAY = date(2024, 7, 5)  # old bhavcopy format ends here ...
UDIFF_FIRST_DAY = date(2024, 7, 8)  # ... UDiFF is the official format from here
AMFI_CATEGORISATION_PAGE = "https://www.amfiindia.com/otherdata/categorisation-of-stocks"

# Fixed English abbreviations: strftime("%b") depends on the locale.
MONTHS = ("JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC")


def bhavcopy_old_url(d: date) -> str:
    mon = MONTHS[d.month - 1]
    return (
        f"{NSE_ARCHIVES}/content/historical/EQUITIES/{d.year}/{mon}/"
        f"cm{d.day:02d}{mon}{d.year}bhav.csv.zip"
    )


def bhavcopy_udiff_url(d: date) -> str:
    return f"{NSE_ARCHIVES}/content/cm/BhavCopy_NSE_CM_0_0_0_{d:%Y%m%d}_F_0000.csv.zip"


def mto_url(d: date) -> str:
    return f"{NSE_ARCHIVES}/archives/equities/mto/MTO_{d:%d%m%Y}.DAT"


def sec_bhavdata_url(d: date) -> str:
    return f"{NSE_ARCHIVES}/products/content/sec_bhavdata_full_{d:%d%m%Y}.csv"


def filename_from_url(url: str) -> str:
    """Decoded last path component, e.g. '...Jul-Dec%202019.xlsx' -> '...Jul-Dec 2019.xlsx'."""
    return unquote(url.split("?", 1)[0].rstrip("/").rsplit("/", 1)[-1])


def amfi_list_links(html: str, base: str = AMFI_CATEGORISATION_PAGE) -> list[str]:
    """Market-cap list files (.xlsx/.xls/.pdf) linked from the AMFI categorisation page.

    File names follow no fixed pattern ("Average Market Capitalisation ...",
    "AverageMarketCapitalization30Jun2024", "Avg. Market Capitalization ..."), so links are
    scraped and kept when the decoded name mentions "capitali[sz]ation".
    """
    found = re.findall(r"""(?:https?://|/)[^\s"'\\<>]+?\.(?:xlsx|xls|pdf)\b""", html, re.I)
    links: list[str] = []
    for raw in found:
        url = urljoin(base, raw)
        if re.search(r"capitali[sz]ation", unquote(url), re.I) and url not in links:
            links.append(url)
    return links


# ---------------------------------------------------------------- NSE JSON APIs (verified Phase 2)
# www.nseindia.com answers these without cookies. The older /api/historical/... paths return 503;
# /api/historicalOR/... serves the same data. Each call returns at most 70 rows, so callers ask
# for one calendar month at a time (DECISIONS D-015).
NSE_API = "https://www.nseindia.com/api"
JSON_HEADERS = {"Accept": "application/json"}


def _api_date(d: date) -> str:
    return f"{d:%d-%m-%Y}"


def index_history_url(index_type: str):
    """URL builder for one index's daily history, e.g. index_history_url("NIFTY 50")."""
    quoted = index_type.replace(" ", "%20")

    def url(first: date, last: date) -> str:
        return (
            f"{NSE_API}/historicalOR/indicesHistory?indexType={quoted}"
            f"&from={_api_date(first)}&to={_api_date(last)}"
        )

    return url


nifty50_url = index_history_url("NIFTY 50")
# Small- and mid-cap indices date the stress events that NIFTY 50 does not flag (D-023).
nifty_smallcap250_url = index_history_url("NIFTY SMALLCAP 250")
nifty_midcap150_url = index_history_url("NIFTY MIDCAP 150")


def india_vix_url(first: date, last: date) -> str:
    return f"{NSE_API}/historicalOR/vixhistory?from={_api_date(first)}&to={_api_date(last)}"


def corporate_actions_url(first: date, last: date) -> str:
    return (
        f"{NSE_API}/corporates-corporateActions?index=equities"
        f"&from_date={_api_date(first)}&to_date={_api_date(last)}"
    )


# Current-state reference files (snapshots): symbol changes, company name changes, equity list.
REFERENCE_FILES = ("symbolchange.csv", "namechange.csv", "EQUITY_L.csv")


# Index constituent lists carry an Industry column: the sector source for silver/sector (Phase 3).
INDEX_LIST_FILES = (
    "ind_niftytotalmarket_list.csv",
    "ind_niftymicrocap250_list.csv",
    "ind_nifty500list.csv",
)


def reference_url(name: str) -> str:
    folder = "indices" if name in INDEX_LIST_FILES else "equities"
    return f"{NSE_ARCHIVES}/content/{folder}/{name}"
