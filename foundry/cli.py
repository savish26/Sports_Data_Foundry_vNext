from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any

import duckdb

from .platform import bootstrap, connect_lake, extension_directory, ingest_fixtures, writer_lock
from .r2 import r2_config, storage_path
from .registry import load_registry

PROJECT = Path(__file__).resolve().parents[1]
VERSION = "0.2.0"
PUBLISHED = (
    "silver.games", "silver.events", "gold.game_team_features", "gold.events_ml",
    "gold.nfl_pregame_elo",
)
REQUIRED_SOURCES = {
    "raw_nfl_games", "raw_nfl_plays", "raw_cricket_matches", "raw_cricket_deliveries",
}


def _within(root: Path, *parts: str) -> Path:
    target = root.joinpath(*parts)
    if not target.resolve().is_relative_to(root) or target.resolve() != target:
        raise ValueError("managed output is not a real path inside its root")
    return target


def _atomic(path: Path, payload: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, name = tempfile.mkstemp(prefix=".staged-", dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as out:
            out.write(payload)
            out.flush()
            os.fsync(out.fileno())
        os.replace(name, path)
    finally:
        Path(name).unlink(missing_ok=True)


def _json(path: Path, result: dict[str, Any]) -> None:
    payload = json.dumps(result, sort_keys=True, indent=2, allow_nan=False) + "\n"
    _atomic(path, payload.encode())


def _read_json(path: Path, *, limit: int = 1024 * 1024) -> dict[str, Any]:
    if path.stat().st_size > limit:
        raise ValueError(f"oversized metadata: {path.name}")
    value = json.loads(path.read_bytes())
    if not isinstance(value, dict):
        raise ValueError(f"invalid metadata: {path.name}")
    return value


def _active(state: Path) -> dict[str, Any] | None:
    pointer = _within(state, "current.json")
    if not pointer.exists():
        return None
    active = _read_json(pointer)
    version = active.get("snapshot")
    if type(version) is not int or version < 1:
        raise ValueError("invalid release snapshot")
    recorded = _read_json(_within(state, "releases", f"{version}.json"))
    if recorded != active:
        raise ValueError("active pointer does not match the recorded release")
    counts = active.get("row_counts")
    tests = active.get("passed_data_tests")
    sources = active.get("sources")
    if (
        active.get("version") != 1
        or not isinstance(active.get("project_version"), str)
        or active.get("mode") not in ("fixture", "operator")
        or active.get("public_distribution") is not False
        or type(tests) is not int or tests < 1
        or not isinstance(counts, dict) or counts.keys() != set(PUBLISHED)
        or any(type(count) is not int or count < 1 for count in counts.values())
        or not isinstance(sources, list) or len(sources) != len(REQUIRED_SOURCES)
        or not all(isinstance(row, dict) and isinstance(row.get("table"), str)
                   and isinstance(row.get("ref"), str) and isinstance(row.get("sha256"), str)
                   for row in sources)
        or {row["table"] for row in sources} != REQUIRED_SOURCES
    ):
        raise ValueError("incomplete or invalid release metadata")
    return active


def _dbt(state: Path, *args: str) -> None:
    filename = "dbt.exe" if os.name == "nt" else "dbt"
    dbt = Path(sys.executable).with_name(filename)
    if not dbt.is_file():
        raise ValueError("dbt not installed in this Python environment")
    extensions = extension_directory(state)
    remote = r2_config()
    temp = _within(state, "duckdb_tmp")
    temp.mkdir(exist_ok=True)
    env = {
        key: value for key, value in os.environ.items()
        if not key.startswith("DBT_") and key not in {"R2_ACCESS_KEY_ID", "R2_SECRET_ACCESS_KEY"}
    }
    env.update({
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
        "FOUNDRY_EXTENSION_DIRECTORY": str(extensions.resolve()),
        "FOUNDRY_DUCKDB_TEMP": str(temp),
        "FOUNDRY_CATALOG": str(_within(state, "catalog.ducklake")),
        "FOUNDRY_DATA_PATH": storage_path(state),
    })
    if remote is not None:
        env.update({
            "FOUNDRY_R2_ACCOUNT_ID": remote.account_id,
            "DBT_ENV_SECRET_FOUNDRY_R2_KEY_ID": remote.key_id,
            "DBT_ENV_SECRET_FOUNDRY_R2_SECRET": remote.access_secret,
        })
    subprocess.run(
        [str(dbt), "--no-use-colors", "--no-partial-parse", "--log-path",
         str(_within(state, "logs")), *args, "--project-dir", str(PROJECT),
         "--profiles-dir", str(PROJECT), "--target", "r2" if remote else "local",
         "--target-path", str(_within(state, "dbt_target"))],
        cwd=PROJECT, env=env, check=True, stdout=sys.stderr, timeout=900,
    )


CORE_TESTS = {
    "test.sports_data_foundry." + name for name in (
        "event_keys", "cricket_innings", "cricket_innings_structure", "event_domain",
        "game_keys", "game_scores", "nfl_elo_coverage", "gold_feature_keys_and_coverage",
        "gold_no_future_history", "event_team_history", "events_ml_coverage",
    )
}


def _passed_tests(outcome: dict[str, Any], *, fixture: bool) -> int:
    """Require successful materialization and zero failed or skipped checks."""
    results = outcome.get("results")
    if not isinstance(results, list):
        raise ValueError("invalid dbt result list")
    nodes: set[str] = set()
    tests = 0
    for result in results:
        if not isinstance(result, dict) or not isinstance(result.get("unique_id"), str):
            raise ValueError("invalid dbt result")
        node = result["unique_id"]
        if node in nodes:
            raise ValueError(f"duplicate dbt result: {node}")
        nodes.add(node)
        is_test = node.startswith("test.")
        expected = "pass" if is_test else "success"
        failures = result.get("failures")
        if result.get("status") != expected or (
            failures is not None and (type(failures) is not int or failures != 0)
        ):
            raise ValueError(f"dbt validation failed for {node}: {result.get('status')}")
        tests += int(is_test)
    if not tests:
        raise ValueError("dbt reported no passing validation tests")
    required = {f"model.sports_data_foundry.{name.split('.')[1]}" for name in PUBLISHED}
    required.update(CORE_TESTS)
    if fixture:
        required.add("test.sports_data_foundry.fixture_gold_regression")
    if missing := required - nodes:
        raise ValueError(f"dbt results missing required nodes: {sorted(missing)}")
    return tests


def _collect(state: Path, snapshot: int) -> dict[str, int]:
    with connect_lake(state, read_only=True) as con:
        return {
            name: int(con.execute(
                f"SELECT count(*) FROM lake.{name} AT (VERSION => {snapshot})"
            ).fetchall()[0][0])
            for name in PUBLISHED
        }


def _check_counts(state: Path, metadata: dict[str, Any]) -> None:
    if _collect(state, metadata["snapshot"]) != metadata["row_counts"]:
        raise ValueError("approved snapshot counts changed")


def _project_revision() -> bytes:
    paths = [
        PROJECT / "dbt_project.yml", PROJECT / "profiles.yml", PROJECT / "requirements.lock",
        PROJECT / "foundry/registry.example.json",
        *(p for name in ("models", "macros", "tests_sql", "foundry")
          for p in (PROJECT / name).rglob("*") if p.suffix in {".sql", ".yml", ".py"}),
    ]
    if sum(path.stat().st_size for path in paths) > 4 * 1024 * 1024:
        raise ValueError("project validation inputs exceed the build identity limit")
    contents = {path.relative_to(PROJECT).as_posix(): path.read_text(encoding="utf-8")
                for path in sorted(paths)}
    return gzip.compress(json.dumps(contents, sort_keys=True).encode(), compresslevel=1, mtime=0)


def _same_project(state: Path, snapshot: int, revision: bytes) -> bool:
    record = _within(state, "releases", f"{snapshot}.source.gz")
    return record.is_file() and record.stat().st_size == len(revision) and record.read_bytes() == revision


def build(state: Path, inputs: Path, registry: Path | None,
          *, install: bool, rebuild: bool, mode: str) -> dict[str, Any]:
    state = Path(os.path.abspath(state))
    with writer_lock(state):
        return _build_locked(state, inputs, registry, install=install, rebuild=rebuild, mode=mode)


def _build_locked(state: Path, inputs: Path, registry: Path | None,
                  *, install: bool, rebuild: bool, mode: str) -> dict[str, Any]:
    previous = _active(state)
    if previous and previous.get("mode") != mode:
        raise ValueError("fixture and operator builds require separate state directories")
    if mode not in ("fixture", "operator") or (mode == "fixture") != (registry is None):
        raise ValueError("use the bundled registry for fixtures and an explicit one for operators")
    registered = {entry.table for entry in load_registry(registry)}
    if registered != REQUIRED_SOURCES:
        raise ValueError("bundled Cricket/NFL models require exactly their four declared sources")
    revision = _project_revision()
    bootstrap(state, install=install, lock=False)
    results = ingest_fixtures(state, inputs, registry, lock=False)
    sources = [{key: value for key, value in row.items() if key != "changed"} for row in results]
    with connect_lake(state, read_only=True) as con:
        before = int(con.execute("FROM ducklake_current_snapshot('lake')").fetchall()[0][0])
    if (previous and previous.get("project_version") == VERSION
            and previous.get("snapshot") == before
            and _same_project(state, before, revision)
            and not rebuild and all(not row["changed"] for row in results)):
        if previous["sources"] != sources:
            raise ValueError("approved snapshot sources changed")
        _check_counts(state, previous)
        return {"status": "unchanged", **previous}

    # A previous run's successful results must never approve this build.
    report = _within(state, "dbt_target", "run_results.json")
    report.unlink(missing_ok=True)
    variables = json.dumps({"bundled_fixture": mode == "fixture"})
    _dbt(state, "build", "--vars", variables, *(["--full-refresh"] if rebuild else []))
    tests = _passed_tests(_read_json(report, limit=16 * 1024 * 1024), fixture=mode == "fixture")
    with connect_lake(state, read_only=True) as con:
        validated = int(con.execute("FROM ducklake_current_snapshot('lake')").fetchall()[0][0])
    counts = _collect(state, validated)
    if any(not count for count in counts.values()):
        raise ValueError("refusing to approve an empty table")
    metadata = {
        "version": 1, "project_version": VERSION, "mode": mode, "snapshot": validated,
        "passed_data_tests": tests,
        "row_counts": counts, "sources": sources, "public_distribution": False,
    }
    _atomic(_within(state, "releases", f"{validated}.source.gz"), revision)
    _json(_within(state, "releases", f"{validated}.json"), metadata)
    _json(_within(state, "current.json"), metadata)
    return {"status": "built", **metadata}


def export_dashboard(state: Path, destination: Path) -> dict[str, Any]:
    state = Path(os.path.abspath(state))
    metadata = _active(state)
    if not metadata or metadata.get("mode") != "fixture":
        raise ValueError("public dashboard export is restricted to approved fixture builds")
    expected = {
        source.ref: hashlib.sha256((PROJECT / "seeds" / source.file).read_bytes()).hexdigest()
        for source in load_registry()
    }
    actual = {row.get("ref"): row.get("sha256") for row in metadata["sources"]}
    if actual != expected or len(metadata["sources"]) != len(expected):
        raise ValueError("dashboard sources do not match the bundled fixtures")
    _check_counts(state, metadata)
    snapshot = metadata["snapshot"]
    dest = destination.resolve()
    dest.mkdir(parents=True, exist_ok=True)
    target = _within(dest, "sports_summary.parquet")
    summary = _within(dest, "sports_summary.json")
    query = f"""
        SELECT sport, season, COUNT(*)::INTEGER AS games
        FROM lake.silver.games AT (VERSION => {snapshot})
        GROUP BY sport, season ORDER BY sport, season
    """
    with tempfile.TemporaryDirectory(dir=dest) as temporary:
        tmp = Path(temporary) / target.name
        preview = Path(temporary) / summary.name
        with connect_lake(state, read_only=True) as con:
            con.sql(query).write_parquet(str(tmp), compression="zstd")
            # Both viewer modes use the exact same fixture-only aggregate.
            rows = con.read_parquet(str(tmp)).fetchall()
        preview.write_text(json.dumps(rows, separators=(",", ":"), allow_nan=False), encoding="utf-8")
        if tmp.stat().st_size > 1_000_000 or preview.stat().st_size > 16_384:
            raise ValueError("fixture export exceeds the viewer size limit")
        os.replace(tmp, target)
        os.replace(preview, summary)
    return {"status": "exported", "snapshot": snapshot, "file": str(target)}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Build and read approved DuckLake versions.")
    sub = parser.add_subparsers(dest="command", required=True)
    for cmd in ("build", "status", "export-dashboard"):
        action = sub.add_parser(cmd)
        action.add_argument("--state", type=Path, required=True)
        action.add_argument("--storage", choices=["local", "r2"], default="local")
    b = sub.choices["build"]
    b.add_argument("--inputs", type=Path)
    b.add_argument("--registry", type=Path)
    b.add_argument("--install-extensions", action="store_true")
    b.add_argument("--rebuild", action="store_true")
    sub.choices["export-dashboard"].add_argument("--destination", type=Path, required=True)
    opts = parser.parse_args(argv)
    os.environ["FOUNDRY_STORAGE"] = opts.storage
    result: dict[str, Any] | None
    try:
        if opts.command == "build":
            if bool(opts.inputs) != bool(opts.registry):
                raise ValueError("supply inputs and provenance registry together, or omit both")
            if opts.storage == "r2" and not opts.inputs:
                raise ValueError("R2 builds require explicit operator inputs and a provenance registry")
            result = build(opts.state, opts.inputs or PROJECT / "seeds", opts.registry,
                           install=opts.install_extensions, rebuild=opts.rebuild,
                           mode="operator" if opts.inputs else "fixture")
        elif opts.command == "status":
            state = Path(os.path.abspath(opts.state))
            result = _active(state)
            if result is None:
                raise ValueError("no approved snapshot")
            _check_counts(state, result)
        else:
            result = export_dashboard(opts.state, opts.destination)
        print(json.dumps(result, sort_keys=True, allow_nan=False))
        return 0
    except (duckdb.Error, OSError, RuntimeError, TypeError, ValueError, subprocess.SubprocessError) as err:
        print(f"Foundry stopped: {err}", file=sys.stderr)
        return 1
