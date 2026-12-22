from __future__ import annotations

import csv
import hashlib
import os
import re
import stat
import tempfile
from collections.abc import Iterator
from contextlib import contextmanager, nullcontext
from pathlib import Path
from typing import Final

import duckdb

from .extensions import EXTENSIONS
from .extensions import install as install_extensions
from .r2 import affirm_storage, r2_config, storage_path
from .registry import Source, load_registry

MAX_OBJECT_BYTES: Final = 256 * 1024 * 1024
BUFFER: Final = 1024 * 1024
MAX_COLUMNS: Final = 256
PROVENANCE: Final = ("source_sha256", "source_ref", "source_license")


def _root(state_dir: Path, *, create: bool = True) -> Path:
    root = Path(os.path.abspath(state_dir))
    if root.resolve() != root:
        raise ValueError("state directory must be a real directory, not a symlink")
    if create:
        root.mkdir(parents=True, exist_ok=True)
    if root.resolve() != root or not root.is_dir():
        raise ValueError("state directory must be a real directory, not a symlink")
    return root


def _path(root: Path, *parts: str) -> Path:
    child = root.joinpath(*parts)
    if not child.is_relative_to(root) or child.resolve() != child:
        raise ValueError("managed path escapes the local state directory")
    return child


def _literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _identifier(value: str) -> str:
    return '"' + value.replace('"', '""') + '"'


@contextmanager
def writer_lock(state_dir: Path) -> Iterator[None]:
    root = _root(state_dir)
    lock = _path(root, ".writer.lock")
    try:
        fd = os.open(lock, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    except FileExistsError as exc:
        raise RuntimeError(f"another writer or a stale writer lock exists at {lock}") from exc
    try:
        with os.fdopen(fd, "w", encoding="ascii") as owner:
            owner.write(f"{os.getpid()}\n")
            owner.flush()
            os.fsync(owner.fileno())
        yield
    finally:
        lock.unlink(missing_ok=True)


def extension_directory(state_dir: Path) -> Path:
    root = _root(state_dir)
    override = os.environ.get("FOUNDRY_EXTENSION_DIRECTORY")
    if override is None:
        return _path(root, "extensions")
    path = Path(override)
    if not path.is_absolute() or path.resolve() != path:
        raise ValueError("FOUNDRY_EXTENSION_DIRECTORY must be an absolute non-symlink path")
    return path


def _connection(directory: Path) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(
        config={
            "autoload_known_extensions": False,
            "autoinstall_known_extensions": False,
            "allow_unsigned_extensions": False,
            "extension_directory": str(directory),
            "threads": 2,
        }
    )
    con.execute("SET enable_progress_bar = false")
    return con


@contextmanager
def connect_lake(state_dir: Path, *, read_only: bool = False) -> Iterator[duckdb.DuckDBPyConnection]:
    root = _root(state_dir, create=not read_only)
    catalog = _path(root, "catalog.ducklake")
    data = _path(root, "lake_data")
    remote = r2_config()
    if read_only and (not catalog.is_file() or (remote is None and not data.is_dir())):
        raise ValueError("no initialized DuckLake state at that path")
    affirm_storage(root, remote, create=not read_only)
    if not read_only and remote is None:
        data.mkdir(exist_ok=True)
    with _connection(extension_directory(root)) as con:
        try:
            for name in EXTENSIONS:
                con.execute(f"LOAD {name}")
        except duckdb.Error as exc:
            raise RuntimeError("DuckLake extension is unavailable; run an explicit bootstrap install") from exc
        attach = _literal(f"ducklake:{catalog}")
        if remote is not None:
            remote.create_secret(con)
        store = _literal(storage_path(root))
        options = (f"DATA_PATH {store}, READ_ONLY" if read_only else
                   f"DATA_PATH {store}, DATA_INLINING_ROW_LIMIT 0")
        try:
            con.execute(f"ATTACH {attach} AS lake ({options})")
            yield con
        except duckdb.Error:
            if remote is not None:
                raise RuntimeError("R2 catalog operation failed; check the scoped storage configuration") from None
            raise


def _schemas(con: duckdb.DuckDBPyConnection) -> None:
    persisted = dict(con.execute(
        "SELECT option_name,value FROM lake.options() WHERE scope='GLOBAL'"
    ).fetchall())
    for name, value in (("parquet_compression", "zstd"), ("data_inlining_row_limit", "0")):
        if persisted.get(name) != value:
            con.execute("CALL lake.set_option(?, ?)", [name, value])
    for schema in ("bronze", "silver", "gold"):
        con.execute(f"CREATE SCHEMA IF NOT EXISTS lake.{schema}")
    con.execute("""
        CREATE TABLE IF NOT EXISTS lake.bronze.source_state (
            sport VARCHAR NOT NULL,
            table_name VARCHAR NOT NULL,
            source_ref VARCHAR NOT NULL,
            source_license VARCHAR NOT NULL,
            sha256 VARCHAR NOT NULL,
            size_bytes BIGINT NOT NULL,
            rows BIGINT NOT NULL,
            upstream_sha256 VARCHAR
        )
    """)
    prior = con.execute("DESCRIBE lake.bronze.source_state").fetchall()
    if "upstream_sha256" not in {column[0] for column in prior}:
        con.execute("ALTER TABLE lake.bronze.source_state ADD COLUMN upstream_sha256 VARCHAR")


def bootstrap(state_dir: Path, *, install: bool = False, lock: bool = True) -> Path:
    root = _root(state_dir)
    with writer_lock(root) if lock else nullcontext():
        if install:
            directory = extension_directory(root)
            if directory == root:
                raise ValueError("extension cache must be distinct from the state root")
            with writer_lock(directory), _connection(directory) as con:
                install_extensions(con, directory)
        with connect_lake(root) as con:
            _schemas(con)
    return root / "catalog.ducklake"


def _digest(path: Path) -> str:
    with path.open("rb") as data:
        return hashlib.file_digest(data, "sha256").hexdigest()


def _store(root: Path, fixture: Path) -> tuple[Path, str, int]:
    objects = _path(root, "objects", "sha256")
    objects.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=".incoming-", dir=objects)
    tmp = Path(tmp_name)
    digest = hashlib.sha256()
    size = 0
    try:
        with os.fdopen(fd, "wb") as copy, fixture.open("rb") as src:
            if not stat.S_ISREG(os.fstat(src.fileno()).st_mode):
                raise ValueError("source must be a regular file")
            while block := src.read(BUFFER):
                size += len(block)
                if size > MAX_OBJECT_BYTES:
                    raise ValueError("source exceeds configured byte limit")
                digest.update(block)
                copy.write(block)
            copy.flush()
            os.fsync(copy.fileno())
        if not size:
            raise ValueError("source file is empty")
        checksum = digest.hexdigest()
        blob = _path(root, "objects", "sha256", f"{checksum}.csv")
        if blob.exists():
            if not blob.is_file() or blob.stat().st_size != size or _digest(blob) != checksum:
                raise ValueError("immutable Bronze object checksum mismatch")
        else:
            os.replace(tmp, blob)
        return blob, checksum, size
    finally:
        tmp.unlink(missing_ok=True)


def _header(blob: Path) -> tuple[str, ...]:
    try:
        with blob.open(encoding="utf-8-sig", newline="") as stream:
            row = next(csv.reader(stream, strict=True))
    except (StopIteration, csv.Error, UnicodeError) as exc:
        raise ValueError("invalid source CSV header") from exc
    if (
        not row or len(row) > MAX_COLUMNS or len(set(row)) != len(row)
        or any(not re.fullmatch(r"[a-z][a-z0-9_]{0,62}", name) for name in row)
        or set(row) & set(PROVENANCE)
    ):
        raise ValueError("CSV header must contain unique lowercase identifiers without provenance names")
    return tuple(row)


def _state(con: duckdb.DuckDBPyConnection, source: Source) -> list[tuple]:
    return con.execute(
        "SELECT source_ref,source_license,sha256,size_bytes,upstream_sha256,rows "
        "FROM lake.bronze.source_state "
        "WHERE table_name=?",
        [source.table],
    ).fetchall()


def _ingest_one(
    con: duckdb.DuckDBPyConnection, source: Source, blob: Path, digest: str, size: int
) -> dict[str, str | int | bool | None]:
    table = f"lake.bronze.{_identifier(source.table)}"
    columns = _header(blob)
    previous = _state(con, source)
    if len(previous) > 1:
        raise ValueError(f"duplicate Bronze metadata for {source.table}")
    provenance = (source.ref, source.license, digest, size, source.upstream_sha256)
    audit = {"table": source.table, "sport": source.sport, "ref": source.ref,
             "license": source.license, "sha256": digest, "upstream_sha256": source.upstream_sha256}
    if source.assets:
        audit["assets"] = [{"url": url, "sha256": sha} for url, sha in source.assets]
    if previous:
        if previous[0][0].startswith("fixture://") != source.ref.startswith("fixture://"):
            raise ValueError(f"fixture and operator data require separate state directories: {source.table}")
        defined = con.execute(f"DESCRIBE {table}").fetchall()
        if tuple(field[0] for field in defined) != columns + PROVENANCE:
            raise ValueError(f"Bronze schema drift in {source.table}; explicit migration required")
        if previous[0][:5] == provenance:
            actual = con.execute(
                f"SELECT count(*), count(*) FILTER (WHERE source_sha256 IS DISTINCT FROM ? "
                f"OR source_ref IS DISTINCT FROM ? OR source_license IS DISTINCT FROM ?) FROM {table}",
                [digest, source.ref, source.license],
            ).fetchone()
            if actual != (previous[0][5], 0):
                raise ValueError(f"Bronze relation changed outside ingestion: {source.table}")
            rows = previous[0][5]
            return {**audit, "rows": rows, "changed": False}
    source_sql = (
        "SELECT input.*, CAST(? AS VARCHAR) AS source_sha256, "
        "CAST(? AS VARCHAR) AS source_ref, CAST(? AS VARCHAR) AS source_license "
        "FROM read_csv(?, header=true, all_varchar=true, delim=',', quote='\"', "
        "escape='\"', null_padding=false, strict_mode=true, ignore_errors=false) AS input"
    )
    parameters = [digest, source.ref, source.license, str(blob)]
    if previous:
        con.execute(f"DELETE FROM {table}")
        con.execute(f"INSERT INTO {table} {source_sql}", parameters)
    else:
        con.execute(f"CREATE TABLE {table} AS {source_sql}", parameters)
    actual = con.execute(f"SELECT count(*) FROM {table}").fetchone()
    if not actual or not actual[0]:
        raise ValueError(f"no data rows in {source.table}")
    rows = actual[0]
    con.execute("DELETE FROM lake.bronze.source_state WHERE table_name=?", [source.table])
    con.execute(
        "INSERT INTO lake.bronze.source_state "
        "(sport,table_name,source_ref,source_license,sha256,size_bytes,upstream_sha256,rows) "
        "VALUES (?,?,?,?,?,?,?,?)",
        [source.sport, source.table, *provenance, rows],
    )
    return {**audit, "rows": rows, "changed": True}


def ingest_fixtures(
    state_dir: Path, fixture_dir: Path, registry_path: Path | None = None, *, lock: bool = True
) -> list[dict[str, str | int | bool | None]]:
    root = _root(state_dir)
    fixture_root = Path(fixture_dir).resolve(strict=True)
    if not fixture_root.is_dir():
        raise ValueError("fixture source must be a directory")
    sources = load_registry(registry_path)
    if not sources:
        raise ValueError("registry does not contain an active source")
    with writer_lock(root) if lock else nullcontext(), connect_lake(root) as con:
        _schemas(con)
        con.execute("BEGIN")
        try:
            result = []
            for source in sources:
                fixture = _path(fixture_root, source.file)
                if not fixture.is_file():
                    raise ValueError(f"missing declared fixture {source.file}")
                result.append(_ingest_one(con, source, *_store(root, fixture)))
            con.execute("COMMIT")
            return result
        except BaseException:
            con.execute("ROLLBACK")
            raise
