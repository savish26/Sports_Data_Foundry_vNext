"""Refresh a private, portable database from the full official source history."""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path
from zipfile import BadZipFile

import duckdb

from .cli import (
    PROJECT,
    _active,
    _build_locked,
    _check_counts,
    _json,
    _project_revision,
    _same_project,
)
from .history import convert, seasons
from .platform import _path, _root, writer_lock
from .portable import package
from .prepare_sources import CRICKET, NFL, _sha


def _get(url: str, destination: Path, limit: int) -> None:
    print(f"Downloading {destination.name}", file=sys.stderr, flush=True)
    curl = shutil.which("curl")
    if not curl:
        raise RuntimeError("Install curl for online refreshes")
    subprocess.run([
        curl, "--disable", "--fail", "--silent", "--show-error", "--location",
        "--proto", "=https", "--proto-redir", "=https", "--max-filesize", str(limit),
        "--retry", "3", "--retry-delay", "5", "--connect-timeout", "30", "--max-time", "300",
        url, "--output", str(destination),
    ], check=True, timeout=1300)
    if not 0 < destination.stat().st_size <= limit:
        raise ValueError(f"invalid download size for {destination.name}")


def download(folder: Path) -> None:
    folder.mkdir()
    games = folder / "games.parquet"
    _get(f"{NFL}/schedules/games.parquet", games, 5_000_000)
    for year in seasons(games):
        name = f"play_by_play_{year}.parquet"
        _get(f"{NFL}/pbp/{name}", folder / name, 100_000_000)
    _get(f"{CRICKET}/all_json.zip", folder / "all_json.zip", 500_000_000)


def _manifest(folder: Path) -> dict[str, str]:
    games = folder / "games.parquet"
    inputs = [games, folder / "all_json.zip"]
    inputs.extend(folder / f"play_by_play_{year}.parquet" for year in seasons(games))
    return {file.name: _sha(file) for file in inputs}


def _current(state: Path, target: Path, sources: dict) -> dict | None:
    approved = _active(state)
    if not approved or not target.exists():
        return None
    if approved["mode"] != "operator":
        raise ValueError("use a separate state for daily operator data")
    if not _same_project(state, approved["snapshot"], _project_revision()):
        return None
    with duckdb.connect(str(target), read_only=True) as db:
        provenance, conversion = db.execute(
            "select provenance, conversion from main.foundry_release"
        ).fetchall()[0]
        report = json.loads(conversion)
        if json.loads(provenance) != approved or report["source_files"] != sources:
            return None
        for table, count in approved["row_counts"].items():
            if db.execute(f"select count(*) from {table}").fetchall()[0][0] != count:
                raise ValueError("portable database row counts changed")
    _check_counts(state, approved)
    return _summary("unchanged", approved, report, target)


def _summary(status: str, release: dict, report: dict, target: Path) -> dict:
    return {
        "status": status, "snapshot": release["snapshot"], "database": target.name,
        "sha256": _sha(target), "passed_data_tests": release["passed_data_tests"],
        "row_counts": release["row_counts"], "archive": report["archive"],
        "feature_inputs": report["rows"], "cricket_formats": report["cricket_formats"],
        "cricket_innings": report["cricket_innings"],
        "cricket_withheld_by_source": report["cricket_withheld_by_source"],
        "excluded_cricket_matches": report["excluded_cricket_matches"],
        "nfl_unscored_schedule_rows": report["nfl_unscored_schedule_rows"],
        "excluded_nfl_administrative_rows": report["excluded_nfl_administrative_rows"],
        "nfl_completed_without_plays": report["nfl_completed_without_plays"],
        "nfl_archive_only_seasons": report["nfl_archive_only_seasons"],
        "attribution": report["attribution"], "scope": report["scope"],
    }


def refresh(state: Path, sources: Path | None, *, install: bool) -> dict:
    if state.resolve().is_relative_to(PROJECT / "site"):
        raise ValueError("daily state cannot be inside the viewer")
    if os.environ.get("FOUNDRY_STORAGE", "local") != "local":
        raise ValueError("daily refresh requires local storage")
    os.environ.setdefault("FOUNDRY_DUCKDB_MEMORY", "3GB")
    state = _root(state)
    daily = _path(state, "daily")
    target = _path(daily, "sports.duckdb")
    daily.mkdir(exist_ok=True)
    with writer_lock(state), tempfile.TemporaryDirectory(dir=daily) as tmp:
        work = Path(tmp)
        if sources is None:
            sources = work / "sources"
            download(sources)
        manifest = _manifest(sources)
        result = _current(state, target, manifest)
        if result is None:
            candidate, inputs = work / "candidate.duckdb", work / "input"
            print("Converting and reconciling source history", file=sys.stderr, flush=True)
            # All daily inputs are direct children of this one source directory.
            # Reuse their preflight hashes only until the independent recheck below.
            report = convert(sources, inputs, candidate, digest=lambda path: manifest[path.name])
            if manifest != _manifest(sources):
                raise ValueError("source files changed during conversion")
            report["source_files"] = manifest
            release = _build_locked(state, inputs, inputs / "registry.json", install=install,
                            rebuild=False, mode="operator")
            package(state, candidate, release, report)
            try:
                os.replace(candidate, target)
            except PermissionError as exc:
                raise PermissionError(f"Close the open database {target} and retry the refresh") from exc
            result = _summary("built", release, report, target)
        _json(_path(daily, "summary.json"), result)
        return result


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state", type=Path, default=Path(".state-history"))
    parser.add_argument("--sources", type=Path, help="reuse a directory of official source files")
    parser.add_argument("--install-extensions", action="store_true")
    args = parser.parse_args()
    try:
        result = refresh(args.state, args.sources, install=args.install_extensions)
    except (OSError, BadZipFile, duckdb.Error, KeyError, IndexError, TypeError, ValueError,
            AttributeError, RuntimeError, subprocess.SubprocessError) as err:
        print(f"Foundry stopped: {err}", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, allow_nan=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
