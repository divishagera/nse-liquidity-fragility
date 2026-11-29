"""Content checks that keep error pages out of Bronze, and the NIFTY trading calendar."""

import json
from datetime import date

from fakes import zip_bytes

from lf.ingest import indices
from lf.ingest.download import check_json, check_pdf, check_text, check_xls, check_zip

NSE_404 = b'<!DOCTYPE html>\n<html lang="en">\n<head>'
AKAMAI = b"<HTML><HEAD>\n<TITLE>Access Denied</TITLE>"
MTO = b"Security Wise Delivery Position - Compulsory Rolling Settlement\n10,MTO,03062024\n"


def test_zip_pdf_and_xls_checks():
    assert check_zip(zip_bytes()) == "ok"
    assert check_zip(NSE_404) == "invalid: not a zip archive"
    assert check_pdf(b"%PDF-1.7 ...") == "ok"
    assert check_pdf(AKAMAI) == "invalid: not a PDF"
    assert check_xls(b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1") == "ok"


def test_text_check_rejects_html_and_empty_bodies():
    assert check_text(MTO) == "ok"
    assert check_text(b"SYMBOL,NAME OF COMPANY\n") == "ok"
    assert check_text(NSE_404) == "invalid: HTML page"
    assert check_text(AKAMAI) == "invalid: HTML page"
    assert check_text(b"  \n") == "invalid: empty body"


def test_json_check_tells_rows_from_empty_and_errors():
    assert check_json(b'{"data":[{"EOD_TIMESTAMP":"01-JAN-2024"}]}') == "ok"
    assert check_json(b'[{"symbol":"ABC"}]') == "ok"
    assert check_json(b'{"data":[]}') == "empty"
    assert check_json(b"[]") == "empty"
    assert check_json(NSE_404) == "invalid: not JSON"
    assert check_json(b'{"error":"busy"}') == "invalid: no row list in the JSON"


def test_trading_calendar_reads_both_json_shapes(tmp_path):
    folder = tmp_path / "nifty50" / "2005"
    folder.mkdir(parents=True)
    rows = [{"EOD_TIMESTAMP": "13-APR-2005"}, {"EOD_TIMESTAMP": "12-APR-2005"}]
    (folder / "nifty50_2005-04.json").write_text(json.dumps({"data": rows}))
    (folder / "nifty50_2005-05.json").write_text(json.dumps([{"EOD_TIMESTAMP": "02-MAY-2005"}]))
    assert indices.trading_calendar(tmp_path) == {
        date(2005, 4, 12), date(2005, 4, 13), date(2005, 5, 2),
    }  # fmt: skip
    assert indices.trading_calendar(tmp_path / "nowhere") == set()
