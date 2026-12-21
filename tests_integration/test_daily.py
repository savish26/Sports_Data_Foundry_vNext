from __future__ import annotations

import json
from pathlib import Path
from zipfile import ZipFile

import duckdb
import pytest

from foundry import daily
from foundry.history import seasons
from foundry.prepare_sources import CRICKET, _deliveries, _sha


def _sources(folder: Path) -> None:
    folder.mkdir()
    with duckdb.connect() as con:
        con.sql("""
            select 'game' || season as game_id, season, make_date(season, 10, 1) as gameday,
                   'REG' as game_type, 1 as week, 'NYJ' as home_team, 'MIA' as away_team,
                   3 as home_score, 0 as away_score
            from range(1999, 2004) as t(season)
        """).write_parquet(str(folder / "games.parquet"))
        for year in range(1999, 2004):
            con.sql(f"""
                select 'game{year}' as game_id, {year} as season, 1 as play_id, 1 as order_sequence,
                       'NYJ' as home_team, 'MIA' as away_team, 'NYJ' as posteam, 'MIA' as defteam,
                       'field_goal' as play_type, 4 as down, 20 as yardline_100, 0.25 as epa, 1 as sp,
                       0 as two_point_attempt, 3 as total_home_score, 0 as total_away_score
            """).write_parquet(str(folder / f"play_by_play_{year}.parquet"))
    with ZipFile(folder / "all_json.zip", "w") as archive:
        archive.writestr("README.txt", (
            f"{CRICKET}/all_json.zip\nA further 5 matches have been withheld\n"
            "2020-03-02 - club - T20 - female - wi_1 - A vs B\n"
            "2020-03-01 - club - MDM - male - 2 - A vs B\n"
        ))
        innings = [
            {"team": team, "overs": [{"over": 0, "deliveries": [
                {"runs": {"total": runs, "batter": runs, "extras": 0}},
            ]}]}
            for team, runs in [("A", 4), ("B", 0)]
        ]
        innings[0]["overs"][0]["deliveries"][0]["wickets"] = [{"kind": "retired out"}] * 10
        info = {
            "match_type": "T20", "dates": ["2020-03-02"], "season": "2020",
            "teams": ["A", "B"], "overs": 20, "balls_per_over": 6, "outcome": {"winner": "A"},
        }
        archive.writestr("wi_1.json", json.dumps({"info": info, "innings": innings}))
        archive.writestr("2.json", json.dumps({
            "info": {**info, "match_type": "MDM", "dates": ["2020-03-01"]},
            "innings": [*innings, {"team": "A", "forfeited": True}],
        }))


@pytest.mark.integration
def test_daily_coverage_noop_and_recovery(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("FOUNDRY_DUCKDB_MEMORY", "1GB")
    state, source = tmp_path / "lake", tmp_path / "inputs"
    _sources(source)
    result = daily.refresh(state, source, install=False)
    assert result["status"] == "built"
    assert result["archive"]["nfl"]["games"] == 5
    assert result["archive"]["cricket"]["events"] == 4
    assert result["cricket_innings"] == 5
    assert result["feature_inputs"]["raw_cricket_matches"] == 1
    assert result["feature_inputs"]["raw_nfl_games"] == 2
    assert result["cricket_withheld_by_source"] == 5
    target = state / "daily" / "sports.duckdb"
    assert _sha(target) == result["sha256"]
    with duckdb.connect(str(target), read_only=True) as db:
        assert db.execute("select count(*) from archive.nfl_plays").fetchone() == (5,)
        assert db.execute("""
            select runs from archive.cricket_scores where game_id='2' order by inning
        """).fetchall() == [(4,), (0,), (None,)]
        assert db.execute("select count(*) from silver.events").fetchone() == (4,)
        assert db.execute("select count(*) from gold.nfl_pregame_elo").fetchone() == (2,)
        assert db.execute("select wickets from silver.events where game_id='wi_1' and play_id=1").fetchone() == (10,)
        assert db.execute("""
            select model_exclusion from archive.cricket_matches where game_id='2'
        """).fetchone() == ("other_format",)

    again = daily.refresh(state, source, install=False)
    assert again == {**result, "status": "unchanged"}
    approved = (state / "current.json").read_bytes()
    # The next upstream delivery is incomplete. Neither approved file may be replaced.
    with ZipFile(source / "all_json.zip", "w") as archive:
        archive.writestr("README.txt", f"{CRICKET}/incorrect_json.zip")
    with pytest.raises(ValueError, match="does not match"):
        daily.refresh(state, source, install=False)
    assert (state / "current.json").read_bytes() == approved
    assert _sha(target) == result["sha256"]
    assert json.loads((state / "daily" / "summary.json").read_bytes()) == again


def test_no_season_gap(tmp_path: Path) -> None:
    schedule = tmp_path / "schedules.parquet"
    with duckdb.connect() as con:
        con.sql("""
            select unnest([1999, 2000, 2002]) as season, 7 as home_score, 0 as away_score
        """).write_parquet(str(schedule))
    with pytest.raises(ValueError, match="season sequence"):
        seasons(schedule)


def test_grouped_retirements():
    ball = {
        "runs": {"total": 1, "batter": 1, "extras": 0},
        "wickets": [{"kind": "caught"}, {"kind": "retired not out"}],
    }
    innings = [{"team": "A", "overs": [{"over": 0, "deliveries": [ball]}]}]
    [row] = _deliveries(innings)
    assert row[6] == 1 and json.loads(row[-1]) == ["caught", "retired not out"]
    ball["wickets"] = [{"kind": "retired out"}] * 11
    with pytest.raises(ValueError, match="dismissals"):
        list(_deliveries(innings))


def test_daily_rejects_remote_storage_and_viewer(tmp_path, monkeypatch):
    with pytest.raises(ValueError, match="viewer"):
        daily.refresh(daily.PROJECT / "site" / "public", None, install=False)
    monkeypatch.setenv("FOUNDRY_STORAGE", "r2")
    with pytest.raises(ValueError, match="local storage"):
        daily.refresh(tmp_path / "lake", None, install=False)
    assert not (tmp_path / "lake").exists()
