from datetime import date

from lf.ingest import sources

ARCH = "https://nsearchives.nseindia.com"


def test_bhavcopy_old_url_uses_fixed_month_abbreviations():
    assert sources.bhavcopy_old_url(date(2024, 6, 3)) == (
        f"{ARCH}/content/historical/EQUITIES/2024/JUN/cm03JUN2024bhav.csv.zip"
    )
    assert sources.bhavcopy_old_url(date(2019, 3, 4)).endswith("/2019/MAR/cm04MAR2019bhav.csv.zip")


def test_udiff_mto_and_sec_bhavdata_urls():
    d = date(2024, 8, 8)
    assert sources.bhavcopy_udiff_url(d) == (
        f"{ARCH}/content/cm/BhavCopy_NSE_CM_0_0_0_20240808_F_0000.csv.zip"
    )
    assert sources.mto_url(d) == f"{ARCH}/archives/equities/mto/MTO_08082024.DAT"
    assert sources.sec_bhavdata_url(d) == f"{ARCH}/products/content/sec_bhavdata_full_08082024.csv"


def test_format_switch_dates():
    assert sources.OLD_FORMAT_LAST_DAY == date(2024, 7, 5)
    assert sources.UDIFF_FIRST_DAY == date(2024, 7, 8)


def test_filename_from_url_decodes_spaces():
    url = "https://x/d/Avg.%20Market%20Capitalization%20Jul-Dec%202019.xlsx?v=1"
    assert sources.filename_from_url(url) == "Avg. Market Capitalization Jul-Dec 2019.xlsx"


def test_amfi_list_links_keeps_market_cap_files_only():
    rel = "/Themes/Theme1/downloads/Avg.%20Market%20Capitalization%20Jul-Dec%202019.xlsx"
    html = (
        f'<a href="{rel}">x</a>'
        '{\\"url\\":\\"https://portal.amfiindia.com/spages/AverageMarketCapitalization30Jun2026.xlsx\\"}'
        '<a href="https://www.amfiindia.com/Themes/Theme1/downloads/Adoption-of-Districts.pdf">'
        f'<a href="{rel}">duplicate</a>'
        '<a href="/x/Average%20Market%20Capitalisation%202021.pdf">british spelling</a>'
    )
    assert sources.amfi_list_links(html) == [
        f"https://www.amfiindia.com{rel}",
        "https://portal.amfiindia.com/spages/AverageMarketCapitalization30Jun2026.xlsx",
        "https://www.amfiindia.com/x/Average%20Market%20Capitalisation%202021.pdf",
    ]
