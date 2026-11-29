from datetime import date

from lf.ingest.dates import (
    bhavcopy_format,
    month_chunks,
    month_end,
    parse_nse_date,
    request_days,
    weekdays,
)


def test_june_2024_has_20_weekdays():
    days = weekdays(date(2024, 6, 1), date(2024, 6, 30))  # 1 June 2024 is a Saturday
    assert len(days) == 20
    assert (days[0], days[-1]) == (date(2024, 6, 3), date(2024, 6, 28))


def test_request_days_add_weekend_sessions_in_range_only():
    calendar = {date(2024, 1, 20), date(2024, 1, 22), date(2023, 12, 30)}  # Sat, Mon, Sat
    days = request_days(date(2024, 1, 19), date(2024, 1, 22), calendar)
    assert days == [date(2024, 1, 19), date(2024, 1, 20), date(2024, 1, 22)]


def test_month_chunks_are_whole_months_including_leap_february():
    assert month_chunks(date(2024, 1, 15), date(2024, 3, 10)) == [
        (date(2024, 1, 1), date(2024, 1, 31)),
        (date(2024, 2, 1), date(2024, 2, 29)),
        (date(2024, 3, 1), date(2024, 3, 31)),
    ]


def test_month_chunks_cross_the_year_end():
    assert month_chunks(date(2023, 12, 5), date(2024, 1, 2)) == [
        (date(2023, 12, 1), date(2023, 12, 31)),
        (date(2024, 1, 1), date(2024, 1, 31)),
    ]
    assert month_end(date(2024, 12, 15)) == date(2024, 12, 31)


def test_bhavcopy_format_switches_after_5_july_2024():
    assert bhavcopy_format(date(2024, 7, 5)) == "old"
    assert bhavcopy_format(date(2024, 7, 6)) == "udiff"
    assert bhavcopy_format(date(2024, 7, 8)) == "udiff"
    assert bhavcopy_format(date(2005, 1, 3)) == "old"


def test_parse_nse_date_ignores_case_and_locale():
    assert parse_nse_date("13-APR-2005") == date(2005, 4, 13)
    assert parse_nse_date("18-Jan-2005") == date(2005, 1, 18)
    assert parse_nse_date(" 01-DEC-2024 ") == date(2024, 12, 1)
    assert parse_nse_date("13-Jul-20") == date(2020, 7, 13)  # the one two-digit-year file
