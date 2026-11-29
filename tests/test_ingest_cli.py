from datetime import date

from fakes import zip_bytes

from lf.ingest.__main__ import verify
from lf.ingest.http import FetchResult, sha256_file
from lf.ingest.manifest import Manifest


def test_verify_finds_changed_missing_and_unknown_files(tmp_path, capsys):
    bronze = tmp_path / "bronze"
    with Manifest(tmp_path / "m.sqlite") as m:
        for n in (1, 2, 3):
            rel = f"bhavcopy_old/2024/f{n}.zip"
            path = bronze / rel
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(zip_bytes())
            r = FetchResult(f"u{n}", str(path), "downloaded", 200, None, 1, sha256_file(path), 1,
                            0.1, "2026-11-29T00:00:00+00:00")  # fmt: skip
            m.record("r", "bhavcopy_old", date(2024, 1, n), rel, r)
        (bronze / "intraday_raw").mkdir()
        (bronze / "intraday_raw" / "placed_by_hand.zip").write_bytes(b"x")  # ignored
        assert verify(m, bronze) == 0

        (bronze / "bhavcopy_old/2024/f2.zip").write_bytes(b"changed")
        (bronze / "bhavcopy_old/2024/f3.zip").unlink()
        (bronze / "bhavcopy_old/2024/stray.zip").write_bytes(b"x")
        capsys.readouterr()
        assert verify(m, bronze) == 1
    out = capsys.readouterr().out
    assert "verified 1 of 3 files" in out
    assert "missing: 1\n  bhavcopy_old/2024/f3.zip" in out
    assert "hash changed: 1\n  bhavcopy_old/2024/f2.zip" in out
    assert "not in manifest: 1\n  bhavcopy_old/2024/stray.zip" in out
