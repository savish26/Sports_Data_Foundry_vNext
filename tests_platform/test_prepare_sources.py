from __future__ import annotations

import csv
import hashlib
import json
import sys
from datetime import UTC, date, datetime
from pathlib import Path
from zipfile import ZipFile

import duckdb
import pytest

from foundry import prepare_sources as adapter
from foundry.registry import load_registry


def test_missing_input_has_clean_cli_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture
) -> None:
    out = tmp_path / "out"
    monkeypatch.setattr(sys, "argv", [
        "prepare_sources", "--nfl-games", str(tmp_path / "absent.parquet"), "--nfl-plays", "p",
        "--nfl-year", "2024", "--cricket-zip", "c", "--cricket-series", "wpl", "--out", str(out),
    ])
    assert adapter.main() == 1
    output = capsys.readouterr()
    assert not output.out and output.err.startswith("Foundry stopped:")
    assert "Traceback" not in output.err and not out.exists()


@pytest.mark.parametrize(("year", "limit"), [
    (1998, 14), (datetime.now(UTC).date().year + 1, 14), (2024, 0), (2024, 401),
])
def test_canary_bounds_checked_before_reading(tmp_path: Path, year: int, limit: int) -> None:
    with pytest.raises(ValueError, match="out of range"):
        adapter.prepare(tmp_path / "out", tmp_path, tmp_path, year, tmp_path, "wpl", limit)


def _nfl_files(directory: Path) -> tuple[Path, Path]:
    games, plays = directory / "games.parquet", directory / "plays.parquet"
    with duckdb.connect() as db:
        db.sql("""
            SELECT * FROM (VALUES
                ('g2', 2024, '2024-09-02', 'STL', 'SD', 0, 3),
                ('g1', 2024, '2024-09-01', 'SD', 'OAK', 6, 0),
                ('g3', 2024, '2024-09-03', 'LA', 'OAK', NULL, NULL)
            ) AS games(game_id, season, gameday, home_team, away_team, home_score, away_score)
        """).write_parquet(str(games))
        db.sql("""
            SELECT * FROM (VALUES
                ('g1', 2024, 10, 1, NULL, NULL, 0, NULL, NULL, 0, NULL, NULL, 0, 0),
                ('g1', 2024, 20, 2, 'LAC', 'LV', 1, 1.0, 'pass', 0, 1, 1, 6, 0),
                ('g2', 2024, 50, 1, 'LAC', 'LA', 1, NULL, 'field_goal', 0, 4, 18, 0, 3)
            ) AS plays(game_id, season, play_id, order_sequence, posteam, defteam, sp, epa,
                       play_type, two_point_attempt, down, yardline_100,
                       total_home_score, total_away_score)
        """).write_parquet(str(plays))
    return games, plays


def _match() -> dict:
    wide = {"runs": {"total": 1, "batter": 0, "extras": 1}, "extras": {"wides": 1}}
    run = {"runs": {"total": 1, "batter": 1, "extras": 0}, "wickets": [{"kind": "retired hurt"}]}
    dot = {"runs": {"total": 0, "batter": 0, "extras": 0}, "wickets": [{"kind": "bowled"}]}
    return {
        "info": {
            "match_type": "T20", "teams": ["A", "B"], "dates": ["2024-01-01"],
            "outcome": {"winner": "B"}, "season": "2023/24", "overs": 1, "balls_per_over": 1,
        },
        "innings": [
            {"team": "B", "overs": [{"over": 0, "deliveries": [wide, run]}]},
            {"team": "A", "overs": [{"over": 0, "deliveries": [dot]}]},
        ],
    }


def test_nfl_validates_chronology_across_batches(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    games, plays = _nfl_files(tmp_path)
    expected = adapter._nfl(games, plays, 2024, 400)
    monkeypatch.setattr(adapter, "NFL_BATCH_SIZE", 1)
    assert adapter._nfl(games, plays, 2024, 400) == expected

    duplicate = tmp_path / "duplicate.parquet"
    with duckdb.connect() as db:
        db.sql("""
            with plays as (select * from read_parquet(?))
            select * from plays union all select * from plays where play_id = 10
        """, params=[str(plays)]).write_parquet(str(duplicate))
    with pytest.raises(ValueError, match="chronology"):
        adapter._nfl(games, duplicate, 2024, 400)


def test_cricket_sample_keeps_earliest_matches_and_counts_late_exclusions(tmp_path: Path) -> None:
    path = tmp_path / "wpl_json.zip"
    with ZipFile(path, "w") as archive:
        archive.writestr("README.txt", f"{adapter.CRICKET}/wpl_json.zip\n")
        for game, day in enumerate([3, 2, 1, 1, 1, 3], 1):
            match = _match()
            match["info"]["dates"] = [f"2024-01-{day:02d}"]
            if game == 6:
                match["info"]["match_type"] = "ODI"
            archive.writestr(f"{game}.json", json.dumps(match))
    games, balls, excluded = adapter._cricket(path, 2, "wpl")
    assert [game[0] for game in games] == ["3", "4"]
    assert [ball[0] for ball in balls] == ["3"] * 3 + ["4"] * 3
    assert excluded == {"other_format": 1}


def test_wicket_free_deliveries_handle_absent_and_empty_lists() -> None:
    innings = _match()["innings"]
    delivery = innings[0]["overs"][0]["deliveries"][0]
    first = next(adapter._deliveries(innings))
    assert first[5:7] == (False, 0) and first[-1] is None
    delivery["wickets"] = []
    assert next(adapter._deliveries(innings)) == first


def test_canary_binds_archive_normalizes_aliases_and_writes_provenance(tmp_path: Path) -> None:
    games, plays = _nfl_files(tmp_path)
    source, out = tmp_path / "input.zip", tmp_path / "converted"
    with ZipFile(source, "w") as archive:
        archive.writestr("README.txt", f"{adapter.CRICKET}/wpl_json.zip\n")
        archive.writestr("10.json", json.dumps(_match()))
    with pytest.raises(ValueError, match="series does not match"):
        adapter.prepare(out, games, plays, 2024, source, "ipl", 400)
    assert not out.exists()
    report = adapter.prepare(out, games, plays, 2024, source, "wpl", 400)
    assert report["rows"] == {
        "raw_nfl_games": 2, "raw_nfl_plays": 2,
        "raw_cricket_matches": 1, "raw_cricket_deliveries": 3,
    }
    assert report["excluded_nfl_administrative_rows"] == 1
    assert json.loads((out / "conversion.json").read_bytes()) == report
    with (out / "raw_nfl_games.csv").open(encoding="utf-8", newline="") as stream:
        assert [(g["home_team"], g["away_team"]) for g in csv.DictReader(stream)] == [
            ("LAC", "LV"), ("LA", "LAC"),
        ]
    sources = {item.table: item for item in load_registry(out / "registry.json")}
    assert sources["raw_cricket_matches"].ref == f"{adapter.CRICKET}/wpl_json.zip"
    cricket_sha = hashlib.sha256(source.read_bytes()).hexdigest()
    assert sources["raw_cricket_deliveries"].upstream_sha256 == cricket_sha
    assert sources["raw_nfl_plays"].upstream_sha256 == hashlib.sha256(plays.read_bytes()).hexdigest()
    with pytest.raises(FileExistsError):
        adapter.prepare(out, games, plays, 2024, source, "wpl", 1)


@pytest.mark.parametrize("listed", ["wi_123456", "123456"])
def test_history_checks_full_match_id_against_zip_index(tmp_path: Path, listed: str) -> None:
    path = tmp_path / "all_json.zip"
    with ZipFile(path, "w") as archive:
        archive.writestr("README.txt", (
            f"{adapter.CRICKET}/all_json.zip\n2024-01-01 - T20 - {listed} - A v B\n"
        ))
        archive.writestr("wi_123456.json", json.dumps(_match()))
    with ZipFile(path) as archive:
        if listed == "wi_123456":
            [entry] = adapter._entries(archive, "all", history=True)
            assert entry.filename == "wi_123456.json"
        else:
            with pytest.raises(ValueError, match="published match list"):
                adapter._entries(archive, "all", history=True)


@pytest.mark.parametrize(("info", "innings", "reason"), [
    ({"match_type": "ODI"}, [{}, {}], "other_format"),
    ({"outcome": {"method": "D/L"}}, [{}, {}], "method_tie_or_no_result"),
    ({"outcome": {"result": "tie"}}, [{}, {}], "method_tie_or_no_result"),
    ({}, [{}, {}, {"super_over": True}], "super_over"),
    ({}, [{}], "nonstandard_innings"),
    ({}, [{"penalty_runs": {"pre": 2}}, {}], "nonstandard_innings"),
])
def test_ineligible_cricket_is_counted(info: dict, innings: list, reason: str) -> None:
    assert adapter._project("10", _match()["info"] | info, innings, []) == (None, [], reason)


def test_cricket_legal_ball_boundary_and_nominal_team_order() -> None:
    raw = _match()
    innings, info = raw["innings"], raw["info"]
    deliveries = list(adapter._deliveries(innings))
    game, balls, reason = adapter._project("10", info, innings, deliveries)
    assert reason is None
    assert game == ("10", 2023, date(2024, 1, 1), "A", "B", 0, 2, 1)
    assert [(row[6], row[7]) for row in balls] == [("false", 0), ("true", 0), ("true", 1)]
    deliveries.append(deliveries[-1])
    assert adapter._project("10", info, innings, deliveries) == (None, [], "over_scheduled_balls")


def test_multi_season_manifest_is_canonical_and_validates_each_asset(tmp_path: Path) -> None:
    first, last = tmp_path / "first", tmp_path / "last"
    first.write_bytes(b"1999")
    last.write_bytes(b"2024")
    adapter.write_metadata(tmp_path, first, {2024: last, 1999: first}, last, "wpl", {})
    path = tmp_path / "registry.json"
    source = next(item for item in load_registry(path) if item.table == "raw_nfl_plays")
    expected = tuple((f"{adapter.NFL}/pbp/play_by_play_{year}.parquet",
                      hashlib.sha256(str(year).encode()).hexdigest()) for year in (1999, 2024))
    assert source.assets == expected
    digest = hashlib.sha256(json.dumps(expected, separators=(",", ":")).encode()).hexdigest()
    assert source.upstream_sha256 == digest and source.ref == f"manifest:sha256:{digest}"
    config = json.loads(path.read_bytes())
    table = next(
        s for sport in config["sports"] for s in sport["sources"] if s["table"] == source.table
    )
    a, b = table["ref"]
    table["ref"] = [b, a]
    path.write_text(json.dumps(config), encoding="utf-8")
    assert source in load_registry(path)
    for invalid in ([a], [a, a], [a, {**b, "sha256": "bad"}], [a, {**b, "url": "wrong"}]):
        table["ref"] = invalid
        path.write_text(json.dumps(config), encoding="utf-8")
        with pytest.raises(ValueError, match="provenance"):
            load_registry(path)
