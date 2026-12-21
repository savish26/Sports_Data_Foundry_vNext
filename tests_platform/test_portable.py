from __future__ import annotations

import json
from pathlib import Path

import duckdb
import pytest

from foundry import cli
from foundry.platform import bootstrap, connect_lake
from foundry.portable import package


def _archive(path: Path) -> None:
    with duckdb.connect(str(path)) as con:
        con.execute("CREATE SCHEMA archive")
        con.execute("CREATE TABLE archive.original AS SELECT 'preserved' AS marker")


def test_private_package_uses_only_approved_snapshot(tmp_path: Path) -> None:
    state = tmp_path / "lake"
    database = tmp_path / "today's candidate.duckdb"
    _archive(database)
    bootstrap(state)
    with connect_lake(state) as con:
        for name in cli.PUBLISHED:
            con.execute(f"CREATE TABLE lake.{name} AS SELECT 1 AS value")
        snapshot = con.execute("FROM ducklake_current_snapshot('lake')").fetchone()[0]
        con.execute("UPDATE lake.silver.games SET value = 99")
    release = {
        "version": 1, "mode": "operator", "project_version": cli.VERSION, "snapshot": snapshot,
        "passed_data_tests": 1, "row_counts": dict.fromkeys(cli.PUBLISHED, 1),
        "sources": [{"table": name, "ref": "synthetic", "sha256": "a" * 64}
                    for name in sorted(cli.REQUIRED_SOURCES)],
        "public_distribution": False,
    }
    cli._json(state / "current.json", release)
    cli._json(state / "releases" / f"{snapshot}.json", release)
    report = {"rows": {"synthetic": 1}}
    with pytest.raises(ValueError, match="does not match"):
        package(state, database, {**release, "snapshot": snapshot + 1}, report)
    package(state, database, {**release, "status": "built"}, report)
    with duckdb.connect(str(database), read_only=True) as con:
        assert con.execute("FROM archive.original").fetchall() == [("preserved",)]
        for name in cli.PUBLISHED:
            assert con.execute(f"FROM {name}").fetchall() == [(1,)]
        [(version, provenance, conversion)] = con.execute("FROM main.foundry_release").fetchall()
        assert version == snapshot
        assert json.loads(provenance) == release
        assert json.loads(conversion) == report


def test_packaging_needs_existing_database_and_approval(tmp_path: Path) -> None:
    database = tmp_path / "candidate.duckdb"
    with pytest.raises(FileNotFoundError):
        package(tmp_path, database, {}, {})
    assert not database.exists()
    _archive(database)
    with pytest.raises(ValueError, match="approved operator"):
        package(tmp_path, database, {}, {})
    with duckdb.connect(str(database), read_only=True) as con:
        assert con.execute("FROM archive.original").fetchall() == [("preserved",)]
