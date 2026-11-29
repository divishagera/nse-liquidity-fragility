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
_MONTHS = ("JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC")


def bhavcopy_old_url(d: date) -> str:
    mon = _MONTHS[d.month - 1]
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
