"""Add an approved operator snapshot to a private, disposable archive database."""

from __future__ import annotations

import json
import os
from pathlib import Path

import duckdb

from .cli import PROJECT, PUBLISHED, _active, _check_counts
from .platform import _literal, connect_lake


def package(state: Path, database: Path, release: dict, report: dict) -> None:
    """Populate an existing candidate. The caller owns promotion or disposal."""
    state = Path(os.path.abspath(state))
    database = database.resolve(strict=True)
    if not database.is_file() or not database.stat().st_size:
        raise ValueError("expected an existing archive database")
    if database.is_relative_to(PROJECT / "site"):
        raise ValueError("operator databases cannot be packaged in the viewer")

    approved = _active(state)
    if not approved or approved["mode"] != "operator":
        raise ValueError("packaging requires an approved operator snapshot")
    if approved != {key: value for key, value in release.items() if key != "status"}:
        raise ValueError("requested release does not match the approved snapshot")
    _check_counts(state, approved)
    snapshot = approved["snapshot"]
    provenance = json.dumps(approved, sort_keys=True, allow_nan=False)
    conversion = json.dumps(report, sort_keys=True, allow_nan=False)

    # Only the candidate is writable. An unsuccessful copy never changes the
    # approved lake or any previously promoted database.
    with connect_lake(state, read_only=True) as con:
        con.execute(f"ATTACH {_literal(str(database))} AS candidate")
        con.execute("BEGIN")
        con.execute("CREATE SCHEMA candidate.silver")
        con.execute("CREATE SCHEMA candidate.gold")
        for name in PUBLISHED:
            con.execute(
                f"CREATE TABLE candidate.{name} AS "
                f"SELECT * FROM lake.{name} AT (VERSION => {snapshot})"
            )
        con.execute("""
            CREATE TABLE candidate.main.foundry_release (
                snapshot BIGINT PRIMARY KEY, provenance JSON NOT NULL, conversion JSON NOT NULL
            )
        """)
        con.execute("INSERT INTO candidate.main.foundry_release VALUES (?, ?, ?)",
                    [snapshot, provenance, conversion])
        con.execute("COMMIT")
        con.execute("DETACH candidate")

    with duckdb.connect(str(database), read_only=True) as con:
        counts = {
            name: con.execute(f"SELECT count(*) FROM {name}").fetchall()[0][0]
            for name in PUBLISHED
        }
        recorded = con.execute(
            "SELECT snapshot, provenance, conversion FROM main.foundry_release"
        ).fetchall()
        if counts != approved["row_counts"] or recorded != [(snapshot, provenance, conversion)]:
            raise ValueError("packaged release failed verification")
