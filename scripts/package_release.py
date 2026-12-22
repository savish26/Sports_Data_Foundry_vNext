"""Prepare a public, attributed release from the daily workflow's approved inputs."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile

import duckdb

from foundry.cli import PROJECT, _active
from foundry.daily import _summary
from foundry.prepare_sources import CRICKET, NFL, _sha

MAX_ASSET_BYTES = 2 * 1024**3


def check_sources(approved: dict, report: dict) -> None:
    """Public releases are narrower than the local operator registry."""
    if approved.get("mode") != "operator":
        raise ValueError("Expected a real, approved daily database")
    files = report["source_files"]
    cricket = (f"{CRICKET}/all_json.zip", "ODC-By-1.0", files["all_json.zip"])
    schedule = (f"{NFL}/schedules/games.parquet", "CC-BY-4.0", files["games.parquet"])
    assets = report["nfl_sources"]
    years = range(1999, 1999 + len(assets))
    expected = [
        {"url": f"{NFL}/pbp/play_by_play_{year}.parquet",
         "sha256": files[f"play_by_play_{year}.parquet"]} for year in years
    ]
    if assets != expected or len(files) != len(expected) + 2 or len(assets) < 5:
        raise ValueError("Unexpected archive sources")
    # Only seasons from 2002 onward contribute to the NFL feature models.
    modeled = expected[3:]
    pairs = [(item["url"], item["sha256"]) for item in modeled]
    digest = hashlib.sha256(json.dumps(pairs, separators=(",", ":")).encode()).hexdigest()
    required = {
        "raw_cricket_matches": cricket, "raw_cricket_deliveries": cricket,
        "raw_nfl_games": schedule, "raw_nfl_plays": (f"manifest:sha256:{digest}", "CC-BY-4.0", digest),
    }
    actual = {s["table"]: (s["ref"], s["license"], s["upstream_sha256"]) for s in approved["sources"]}
    if actual != required or not any(
        s["table"] == "raw_nfl_plays" and s.get("assets") == modeled for s in approved["sources"]
    ):
        raise ValueError("Unapproved public source or attribution")


def package(state: Path, out: Path) -> None:
    approved = _active(state)
    if not approved:
        raise ValueError("No approved snapshot")
    db = state / "daily" / "sports.duckdb"
    summary = state / "daily" / "summary.json"
    payload = summary.read_bytes()
    data = json.loads(payload)
    with duckdb.connect(str(db), read_only=True) as con:
        [(source, conversion)] = con.execute(
            "select provenance, conversion from main.foundry_release"
        ).fetchall()
    report = json.loads(conversion)
    if json.loads(source) != approved or data != _summary(data["status"], approved, report, db):
        raise ValueError("Mismatched database, snapshot or summary")
    check_sources(approved, report)
    out.mkdir(exist_ok=False)
    archive = out / "sports-database.zip"
    with ZipFile(archive, "x", compression=ZIP_DEFLATED, compresslevel=6) as bundle:
        bundle.writestr(summary.name, payload)
        for path in (db, PROJECT / "DATA_LICENSES.md", PROJECT / "README.md"):
            bundle.write(path, path.name)
    if archive.stat().st_size >= MAX_ASSET_BYTES:
        raise ValueError("Release ZIP must be smaller than 2 GiB. Split the archive before publishing.")
    with ZipFile(archive) as bundle, bundle.open("sports.duckdb") as stream:
        checksum = hashlib.sha256()
        while block := stream.read(1024 * 1024):
            checksum.update(block)
        if checksum.hexdigest() != data["sha256"]:
            raise ValueError("Database checksum changed during packaging")
    (out / summary.name).write_bytes(payload)
    (out / "SHA256SUMS").write_text(
        f"{_sha(archive)}  {archive.name}\n{hashlib.sha256(payload).hexdigest()}  {summary.name}\n", encoding="ascii"
    )
    notes = [
        "Download **sports-database.zip** below for the complete available archive, "
        "model tables, coverage report and source credits.",
        "",
        "| Sport | Games | Events | Through |",
        "|---|---:|---:|---|",
    ]
    for sport, row in data["archive"].items():
        name = "NFL" if sport == "nfl" else "Cricket"
        notes.append(f"| {name} | {row['games']:,} | {row['events']:,} | {row['through']} |")
    notes.extend([
        "", "NFL game counts include completed games. See summary.json for upstream gaps "
        "and the smaller T20 and NFL feature subsets.", "",
        "Cite this dated release and credit both sources. Cricket data comes from "
        "[Cricsheet](https://cricsheet.org/) under [ODC-By 1.0](https://opendatacommons.org/licenses/by/1-0/). "
        "NFL data comes from [nflverse](https://github.com/nflverse/nflverse-data) "
        "under [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). "
        "We selected fields, normalized franchise codes and calculated scores and features.",
        "", f"Database SHA-256 `{data['sha256']}`", "",
    ])
    (out / "notes.md").write_text("\n".join(notes), encoding="utf-8")


if __name__ == "__main__":
    package(PROJECT / ".state-history", PROJECT / ".state-release")
