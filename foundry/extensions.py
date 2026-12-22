from __future__ import annotations

import gzip
import os
import re
import tempfile
import time
from pathlib import Path
from urllib.request import HTTPRedirectHandler, Request, build_opener

import duckdb

REPOSITORY = "https://extensions.duckdb.org"
EXTENSIONS = ("httpfs", "ducklake")
VERSION = "v2.0.1"
COMPRESSED_LIMIT = 64 * 1024 * 1024
EXTENSION_LIMIT = 256 * 1024 * 1024
CHUNK = 1024 * 1024


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def _stream(src, dst, limit: int, deadline: float) -> None:
    size = 0
    while block := src.read(CHUNK):
        size += len(block)
        if size > limit or time.monotonic() > deadline:
            raise ValueError("extension download exceeds resource limit")
        dst.write(block)
    if not size:
        raise ValueError("empty extension")
    dst.flush()
    os.fsync(dst.fileno())


def install(con: duckdb.DuckDBPyConnection, directory: Path) -> None:
    version, platform = con.execute("SELECT version(), platform FROM pragma_platform()").fetchall()[0]
    if version != VERSION or not re.fullmatch(r"[a-z0-9_]{1,80}", platform):
        raise RuntimeError(f"expected signed extension for {VERSION}, found {version}/{platform}")
    cache = directory / version / platform
    cache.mkdir(parents=True, exist_ok=True)
    if cache.resolve() != cache:
        raise ValueError("extension cache paths cannot be symlinks")
    opener = build_opener(_NoRedirect())
    new_files = []
    try:
        for name in EXTENSIONS:
            target = cache / f"{name}.duckdb_extension"
            if target.exists():
                if not target.is_file() or target.resolve() != target:
                    raise ValueError("invalid existing extension file")
                continue
            url = f"{REPOSITORY}/{version}/{platform}/{name}.duckdb_extension.gz"
            deadline = time.monotonic() + 180
            with tempfile.TemporaryFile(dir=cache) as compressed:
                request = Request(url, headers={"Accept-Encoding": "identity", "User-Agent": "Foundry/1"})
                with opener.open(request, timeout=30) as response:
                    if response.status != 200 or response.url != url:
                        raise ValueError("unexpected extension response")
                    length = response.headers.get("Content-Length")
                    if length is not None and not (0 < int(length) <= COMPRESSED_LIMIT):
                        raise ValueError("invalid extension content length")
                    _stream(response, compressed, COMPRESSED_LIMIT, deadline)
                compressed.seek(0)
                fd, name_tmp = tempfile.mkstemp(prefix=".extension-", dir=cache)
                temporary = Path(name_tmp)
                try:
                    with os.fdopen(fd, "wb") as dst, gzip.GzipFile(fileobj=compressed) as src:
                        _stream(src, dst, EXTENSION_LIMIT, deadline)
                    os.replace(temporary, target)
                    new_files.append(target)
                finally:
                    temporary.unlink(missing_ok=True)
        for name in EXTENSIONS:
            con.execute(f"LOAD {name}")
    except BaseException:
        for path in new_files:
            path.unlink(missing_ok=True)
        raise
