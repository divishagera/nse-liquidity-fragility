"""Tiny Bronze fixtures for the Silver tests: bhavcopy zips (both formats), MTO files, corporate
action JSON and a manifest that lists them. Headers are the real ones from Phase 1."""

from __future__ import annotations

import io
import json
import zipfile
from datetime import date
from pathlib import Path

from lf.ingest import sources
from lf.ingest.http import FetchResult, sha256_file
from lf.ingest.manifest import Manifest

OLD_HEADER = ("SYMBOL,SERIES,OPEN,HIGH,LOW,CLOSE,LAST,PREVCLOSE,TOTTRDQTY,TOTTRDVAL,TIMESTAMP,"
              "TOTALTRADES,ISIN,")  # fmt: skip
OLD_HEADER_2005 = "SYMBOL,SERIES,OPEN,HIGH,LOW,CLOSE,LAST,PREVCLOSE,TOTTRDQTY,TOTTRDVAL,TIMESTAMP,"
UDIFF_HEADER = (
    "TradDt,BizDt,Sgmt,Src,FinInstrmTp,FinInstrmId,ISIN,TckrSymb,SctySrs,XpryDt,"
    "FininstrmActlXpryDt,StrkPric,OptnTp,FinInstrmNm,OpnPric,HghPric,LwPric,ClsPric,LastPric,"
    "PrvsClsgPric,UndrlygPric,SttlmPric,OpnIntrst,ChngInOpnIntrst,TtlTradgVol,TtlTrfVal,"
    "TtlNbOfTxsExctd,SsnId,NewBrdLotQty,Rmks,Rsvd1,Rsvd2,Rsvd3,Rsvd4"
)


def bar(symbol, series, isin, o, h, lo, c, prev, vol, trades=10):
    """One security-day; traded value = close x volume."""
    return dict(symbol=symbol, series=series, isin=isin, open=o, high=h, low=lo, close=c,
                prev=prev, vol=vol, value=round(c * vol, 2), trades=trades)  # fmt: skip


def _zip(name: str, text: str) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr(name, text)
    return buf.getvalue()


def old_zip(d: date, bars: list[dict], with_isin: bool = True) -> bytes:
    mon = sources.MONTHS[d.month - 1]
    lines = [OLD_HEADER if with_isin else OLD_HEADER_2005]
    for b in bars:
        cols = [b["symbol"], b["series"], b["open"], b["high"], b["low"], b["close"], b["close"],
                b["prev"], b["vol"], b["value"], f"{d.day:02d}-{mon}-{d.year}"]  # fmt: skip
        if with_isin:
            cols += [b["trades"], b["isin"]]
        lines.append(",".join(map(str, cols)) + ",")
    return _zip(f"cm{d:%d}{mon}{d.year}bhav.csv", "\n".join(lines) + "\n")


def udiff_zip(d: date, bars: list[dict]) -> bytes:
    lines = [UDIFF_HEADER]
    for k, b in enumerate(bars):
        lines.append(",".join(map(str, [
            d, d, "CM", "NSE", "STK", k + 1, b["isin"], b["symbol"], b["series"], "", "", "", "",
            f"{b['symbol']} LTD", b["open"], b["high"], b["low"], b["close"], b["close"], b["prev"],
            "", b["close"], "", "", b["vol"], b["value"], b["trades"], "F1", 1, "", "", "", "", "",
        ])))  # fmt: skip
    return _zip(f"BhavCopy_NSE_CM_0_0_0_{d:%Y%m%d}_F_0000.csv", "\n".join(lines) + "\n")


def mto_text(d: date, rows: list[tuple[str, str, int, int]]) -> bytes:
    lines = [
        "Security Wise Delivery Position - Compulsory Rolling Settlement",
        f"10,MTO,{d:%d%m%Y},208721272,0000752",
        "Trade Date <x>,Settlement Type <N>,Settlement No <1>,Settlement Date <x>",
        "Record Type,Sr No,Name of Security,Quantity Traded,Deliverable Quantity(gross across "
        "client level),% of Deliverable Quantity to Traded Quantity",
    ]
    for k, (sym, series, qty, deliv) in enumerate(rows):
        lines.append(f"20,{k + 1},{sym},{series},{qty},{deliv},{deliv / qty * 100:.2f}")
    return ("\n".join(lines) + "\n").encode()


class TinyBronze:
    """A Bronze folder plus manifest under tmp_path."""

    def __init__(self, root: Path):
        self.bronze = root / "bronze"
        self.manifest = Manifest(root / "meta" / "m.sqlite")

    def add(self, source: str, day: date | None, rel: str, content: bytes) -> Path:
        path = self.bronze / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)
        r = FetchResult(f"url:{rel}", str(path), "downloaded", 200, None, len(content),
                        sha256_file(path), 1, 0.1, "2026-11-29T00:00:00+00:00")  # fmt: skip
        self.manifest.record("r", source, day, rel, r)
        return path

    def bhavcopy(self, d: date, bars: list[dict], fmt: str = "old", with_isin: bool = True):
        if fmt == "old":
            mon = sources.MONTHS[d.month - 1]
            name = f"bhavcopy_old/{d.year}/cm{d:%d}{mon}{d.year}bhav.csv.zip"
            return self.add("bhavcopy_old", d, name, old_zip(d, bars, with_isin))
        name = f"bhavcopy_udiff/{d.year}/BhavCopy_NSE_CM_0_0_0_{d:%Y%m%d}_F_0000.csv.zip"
        return self.add("bhavcopy_udiff", d, name, udiff_zip(d, bars))

    def mto(self, d: date, rows):
        return self.add("delivery", d, f"delivery/{d.year}/MTO_{d:%d%m%Y}.DAT", mto_text(d, rows))

    def corporate_actions(self, month: date, records: list[dict]):
        rel = f"corporate_actions/{month.year}/corporate_actions_{month:%Y-%m}.json"
        return self.add("corporate_actions", month, rel, json.dumps(records).encode())
