from __future__ import annotations

import json
import shutil
from pathlib import Path

import duckdb
import pytest

from foundry.platform import bootstrap, connect_lake, ingest_fixtures, writer_lock
from foundry.registry import load_registry

SEEDS = Path(__file__).resolve().parents[1] / "seeds"


@pytest.fixture
def files(tmp_path: Path) -> tuple[Path, Path]:
    return tmp_path / "state", shutil.copytree(SEEDS, tmp_path / "input")


def _source(sport: str, license_id: str = "CC0-1.0") -> dict[str, str]:
    table = f"raw_{sport}_games"
    return {"table": table, "file": f"{table}.csv", "ref": f"fixture://{sport}/{table}",
            "license": license_id}


def test_registry_rejects_eleven_active_and_restricted(tmp_path: Path) -> None:
    config = tmp_path / "registry.json"
    sports = [{"slug": f"s{i}", "active": True, "sources": [_source(f"s{i}")]} for i in range(11)]
    config.write_text(json.dumps({"sports": sports}), encoding="utf-8")
    with pytest.raises(ValueError, match="at most 10"):
        load_registry(config)
    sports[0]["sources"] = [_source("s0", "CC-BY-NC-4.0")]
    config.write_text(json.dumps({"sports": sports[:1]}), encoding="utf-8")
    with pytest.raises(ValueError, match="approved core"):
        load_registry(config)


def test_default_registry_unique_and_canonical() -> None:
    assert {source.table for source in load_registry()} == {
        "raw_nfl_games", "raw_nfl_plays", "raw_cricket_matches", "raw_cricket_deliveries",
    }


def test_native_ingestion_noop_and_provenance(files: tuple[Path, Path]) -> None:
    root, fixture = files
    bootstrap(root)
    first = ingest_fixtures(root, fixture)
    second = ingest_fixtures(root, fixture)
    assert all(row["changed"] for row in first)
    assert not any(row["changed"] for row in second)
    assert [row["sha256"] for row in first] == [row["sha256"] for row in second]
    with connect_lake(root, read_only=True) as con:
        latest = con.execute("SELECT max(snapshot_id) FROM ducklake_snapshots('lake')").fetchone()
        assert latest and latest[0] >= 1
        observed = con.execute("SELECT DISTINCT source_sha256, source_license "
                               "FROM lake.bronze.raw_nfl_games").fetchone()
        match = next(row for row in first if row["table"] == "raw_nfl_games")
        assert observed == (match["sha256"], "CC0-1.0")


def test_corrupt_raw_object_is_refused(files: tuple[Path, Path]) -> None:
    root, fixture = files
    first = ingest_fixtures(root, fixture)
    blob = root / "objects" / "sha256" / f"{first[0]['sha256']}.csv"
    original = blob.read_bytes()
    blob.write_bytes(b"x" + original[1:])
    with pytest.raises(ValueError, match="checksum mismatch"):
        ingest_fixtures(root, fixture)


def test_late_schema_drift_rolls_back_earlier_revision(files: tuple[Path, Path]) -> None:
    root, fixture = files
    ingest_fixtures(root, fixture)
    with connect_lake(root, read_only=True) as con:
        before = con.execute("SELECT * FROM lake.bronze.source_state ORDER BY table_name").fetchall()
    first = fixture / "raw_cricket_deliveries.csv"
    lines = first.read_text(encoding="utf-8").splitlines()
    first.write_text("\n".join([*lines, lines[-1]]) + "\n", encoding="utf-8")
    last = fixture / "raw_nfl_plays.csv"
    last.write_text("fake,header\na,b\n", encoding="utf-8")
    with pytest.raises(ValueError, match="schema drift"):
        ingest_fixtures(root, fixture)
    with connect_lake(root, read_only=True) as con:
        assert con.execute("SELECT * FROM lake.bronze.source_state ORDER BY table_name").fetchall() == before


def test_writer_lock_is_exclusive_and_released(tmp_path: Path) -> None:
    with (
        writer_lock(tmp_path), pytest.raises(RuntimeError, match="another writer"),
        writer_lock(tmp_path),
    ):
        pytest.fail("second writer acquired lock")
    with writer_lock(tmp_path):
        assert (tmp_path / ".writer.lock").is_file()
    assert not (tmp_path / ".writer.lock").exists()


def test_native_catalog_is_read_only_when_requested(files: tuple[Path, Path]) -> None:
    state, fixture = files
    ingest_fixtures(state, fixture)
    with connect_lake(state, read_only=True) as con, pytest.raises(duckdb.Error):
        con.execute("DELETE FROM lake.bronze.source_state")


def test_operator_provenance_allowlist_and_license(tmp_path: Path) -> None:
    path = tmp_path / "registry.json"
    valid = "https://github.com/nflverse/nflverse-data/releases/download/schedules/games.parquet"

    def register(ref: str, license_id: str) -> None:
        path.write_text(json.dumps({"sports": [{"slug": "nfl", "active": True, "sources": [
            {**_source("nfl", license_id), "ref": ref}
        ]}]}), encoding="utf-8")

    register(valid, "CC-BY-4.0")
    assert load_registry(path)[0].ref == valid
    for bogus, license_id in (
        (valid + "?download=1", "CC-BY-4.0"),
        (valid.replace("github.com", "github.com.evil.example"), "CC-BY-4.0"),
        (valid.replace("schedules/games.parquet", "pbp/play_by_play_2024.parquet"), "CC-BY-4.0"),
        (valid, "MIT"),
    ):
        register(bogus, license_id)
        with pytest.raises(ValueError, match="provenance"):
            load_registry(path)


def test_bootstrap_nested_lock_and_zstd_parquet(files: tuple[Path, Path]) -> None:
    root, fixture = files
    with writer_lock(root):
        bootstrap(root, lock=False)
        ingest_fixtures(root, fixture, lock=False)
    parquet_files = sorted((root / "lake_data").rglob("*.parquet"))
    assert parquet_files
    with connect_lake(root, read_only=True) as con:
        for path in parquet_files:
            assert con.execute(
                "SELECT DISTINCT compression FROM parquet_metadata(?)", [str(path)]
            ).fetchall() == [("ZSTD",)]


def test_operator_upstream_digest_is_recorded_separately(files: tuple[Path, Path]) -> None:
    state, fixture = files
    registry = fixture / "registry.json"
    origin = "a" * 64
    source = {
        **_source("nfl", "CC-BY-4.0"),
        "ref": "https://github.com/nflverse/nflverse-data/releases/download/schedules/games.parquet",
        "upstream_sha256": origin,
    }
    registry.write_text(json.dumps({"sports": [{"slug": "nfl", "active": True, "sources": [source]}]}),
                        encoding="utf-8")
    [result] = ingest_fixtures(state, fixture, registry)
    assert result["upstream_sha256"] == origin and result["sha256"] != origin
    with connect_lake(state, read_only=True) as con:
        assert con.execute("SELECT upstream_sha256 FROM lake.bronze.source_state").fetchone() == (origin,)


def test_fixture_cannot_replace_operator_table(files: tuple[Path, Path]) -> None:
    state, fixture = files
    registry = fixture / "registry.json"
    source = {**_source("nfl", "CC-BY-4.0"),
              "ref": "https://github.com/nflverse/nflverse-data/releases/download/schedules/games.parquet"}
    registry.write_text(json.dumps({"sports": [{"slug": "nfl", "active": True, "sources": [source]}]}),
                        encoding="utf-8")
    ingest_fixtures(state, fixture, registry)
    with pytest.raises(ValueError, match="separate state directories"):
        ingest_fixtures(state, fixture)
    with connect_lake(state, read_only=True) as con:
        assert con.execute("SELECT source_ref FROM lake.bronze.source_state").fetchall() == [(source["ref"],)]


def test_readonly_never_creates_state(tmp_path: Path) -> None:
    missing = tmp_path / "missing"
    with pytest.raises(ValueError, match="state directory"), connect_lake(missing, read_only=True):
        pytest.fail("connected to missing state")
    assert not missing.exists()
