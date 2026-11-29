from datetime import date
from pathlib import Path

from fakes import FakeResponse, RoutedSession, polite

from lf.ingest import amfi, sources
from lf.ingest.download import check_pdf, check_zip

T = "https://www.amfiindia.com/Themes/Theme1/downloads/"
U2017 = (
    T + "Avg.%20Market%20Capitalization%20of%20listed%20companies%20during%20-Jul-Dec%202017.pdf"
)
U2024X = (
    "https://www.amfiindia.com/uploads/Average_Market_Capitalization_30_Jun2024_2a1ab4c1d8.xlsx"
)
U2024P = T + "AverageMarketCapitalization30Jun2024.pdf"


def test_year_from_real_amfi_file_names():
    # Names as linked from the AMFI page in Phase 1 (data/probe/amfi/links.txt), decoded.
    assert amfi.year_from_filename(sources.filename_from_url(U2017)) == 2017
    assert (
        amfi.year_from_filename("Average_Market_Capitalization_30_Jun2024_2a1ab4c1d8.xlsx") == 2024
    )
    assert amfi.year_from_filename(
        "AverageMarketCapitalizationoflistedcompaniesduringthesixmonthsended30June2022.xlsx"
    ) == 2022  # fmt: skip
    assert amfi.year_from_filename(
        "Average Market Capitalization of Listed Companies during Jul - Dec_2020_Final.pdf"
    ) == 2020  # fmt: skip
    assert amfi.year_from_filename("list.xlsx") is None


def test_jobs_keep_lists_in_the_year_range():
    urls = [U2017, U2024X, U2024P, T + "Adoption-2024.docx", T + "Average%20Market%20Cap.xlsx"]
    jobs = amfi.jobs(urls, date(2024, 1, 1), date(2024, 12, 31))
    assert [j.dest for j in jobs] == [
        Path("amfi/2024/Average_Market_Capitalization_30_Jun2024_2a1ab4c1d8.xlsx"),
        Path("amfi/2024/AverageMarketCapitalization30Jun2024.pdf"),
        Path("amfi/unknown/Average Market Cap.xlsx"),
    ]
    assert [j.check for j in jobs] == [check_zip, check_pdf, check_zip]
    (old,) = amfi.jobs(urls[:1], date(2005, 1, 1), date(2025, 12, 31))
    assert old.dest == Path(
        "amfi/2017/Avg. Market Capitalization of listed companies during -Jul-Dec 2017.pdf"
    )


def test_links_are_cached_so_a_rerun_makes_no_request(tmp_path):
    page = f'<a href="{U2024P}">x</a><a href="{U2024X}">y</a>'.encode()
    fake = RoutedSession({sources.AMFI_CATEGORISATION_PAGE: FakeResponse(200, page, "text/html")})
    sess, _ = polite(fake)
    cache = tmp_path / "amfi_links.txt"
    assert amfi.links(sess, cache) == [U2024P, U2024X]
    assert amfi.links(sess, cache) == [U2024P, U2024X]
    assert len(fake.calls) == 1
    amfi.links(sess, cache, refresh=True)
    assert len(fake.calls) == 2
