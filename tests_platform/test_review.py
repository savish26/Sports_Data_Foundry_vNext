import io
import time
from zipfile import ZIP_BZIP2, ZIP_DEFLATED, BadZipFile, ZipFile

import duckdb
import pytest

from foundry import extensions
from foundry.platform import _connection
from foundry.prepare_sources import _deliveries, _member


@pytest.mark.parametrize("pair", [("caught", "timed out"), ("bowled", "timed out"),
                                  ("bowled", "run out"), ("bowled", "caught")])
def test_grouped_pairs(pair):
    ball = {"runs": {"total": 0, "batter": 0, "extras": 0}, "wickets": [{"kind": k} for k in pair]}
    rows = _deliveries([{"team": "A", "overs": [{"over": 0, "deliveries": [ball]}]}])
    if pair == ("bowled", "caught"):
        with pytest.raises(ValueError, match="dismissals"):
            list(rows)
    else:
        assert next(rows)[6] == 2


@pytest.mark.parametrize("codec", [ZIP_BZIP2, ZIP_DEFLATED])
def test_member_limits(codec):
    buf = io.BytesIO()
    with ZipFile(buf, "w", codec) as z:
        z.writestr("1.json", b"x" * 70000)
    with ZipFile(buf) as z:
        entry = z.getinfo("1.json")
        if codec == ZIP_DEFLATED:
            entry.file_size = 100
        with pytest.raises((ValueError, BadZipFile)):
            _member(z, entry)


def test_extension_limits_and_redirect():
    assert extensions._NoRedirect().redirect_request(None, None, 302, "", {}, "https://example.org") is None
    with pytest.raises(ValueError, match="resource limit"):
        extensions._stream(io.BytesIO(b"123"), io.BytesIO(), 2, time.monotonic() + 10)


def test_damaged_extension_cache(tmp_path):
    with _connection(tmp_path) as con:
        version, platform = con.execute("select version(), platform from pragma_platform()").fetchall()[0]
        cache = tmp_path / version / platform
        cache.mkdir(parents=True, exist_ok=True)
        for name in extensions.EXTENSIONS:
            (cache / f"{name}.duckdb_extension").write_bytes(b"not an extension")
        with pytest.raises(duckdb.Error, match="extension"):
            extensions.install(con, tmp_path)
