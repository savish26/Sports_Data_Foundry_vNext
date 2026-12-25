"""Build the all-format archive and the four contract-compatible Bronze inputs."""

from __future__ import annotations

import csv
import json
import re
from collections import Counter
from collections.abc import Callable
from contextlib import ExitStack
from datetime import UTC, datetime
from functools import cache
from pathlib import Path
from zipfile import ZipFile

import duckdb

from .prepare_sources import (
    HEADERS,
    NFL,
    _deliveries,
    _entries,
    _member,
    _nfl,
    _project,
    _sha,
    write_metadata,
)

FIRST_SEASON = 1999
MODEL_START = 2002


def seasons(schedule: Path) -> list[int]:
    if not 0 < schedule.stat().st_size <= 5_000_000:
        raise ValueError("invalid schedule size")
    with duckdb.connect() as con:
        rows = con.execute("""
            select distinct season from read_parquet(?)
            where home_score is not null and away_score is not null and season >= ?
            order by season
        """, [str(schedule), FIRST_SEASON]).fetchall()
    years = [int(row[0]) for row in rows]
    if (not years or years[-1] > datetime.now(UTC).date().year or years[-1] < MODEL_START
            or years != list(range(FIRST_SEASON, years[-1] + 1))):
        raise ValueError("missing or invalid NFL season sequence")
    return years


def _archive_nfl(con, schedule, paths, writers, counts, report, digest):
    # The earliest three seasons are archive-only. Verify their identity too.
    for year, path in paths.items():
        if con.execute(
            "select min(season), max(season) from read_parquet(?)", [str(path)]
        ).fetchall()[0] != (year, year):
            raise ValueError(f"missing or inconsistent NFL season in {path.name}")
    con.execute("""
        create table archive.nfl_games as
        select game_id, season, cast(gameday as date) as event_date, game_type, week,
               home_team, away_team, home_score::integer as home_score, away_score::integer as away_score
        from read_parquet(?) where season >= ? order by season, gameday, game_id
    """, [str(schedule), FIRST_SEASON])
    con.execute("""
        create table archive.nfl_plays as
        select season, game_id, play_id::bigint as play_id, order_sequence,
               home_team, away_team, posteam, defteam, play_type, down, yardline_100,
               epa, sp, two_point_attempt, total_home_score, total_away_score
        from read_parquet(?, union_by_name=true) order by game_id, order_sequence, play_id
    """, [[str(p) for p in paths.values()]])
    if con.execute("""
        select count(*) from archive.nfl_games
        where (home_score is null) <> (away_score is null)
    """).fetchall()[0][0]:
        raise ValueError("incomplete score in NFL schedule")
    if con.execute("""
        select count(*) from archive.nfl_plays anti join archive.nfl_games using (season, game_id)
    """).fetchall()[0][0]:
        raise ValueError("NFL plays do not match the schedule")
    missing = con.execute("""
        select game_id, season from archive.nfl_games anti join archive.nfl_plays using(game_id)
        where home_score is not null order by game_id
    """).fetchall()
    if any(year >= MODEL_START for _, year in missing):
        raise ValueError(f"play-by-play has not caught up with the schedule: {missing[-5:]}")
    report["nfl_completed_without_plays"] = [game for game, _ in missing]
    report["nfl_unscored_schedule_rows"] = con.execute(
        "select count(*) from archive.nfl_games where home_score is null"
    ).fetchall()[0][0]
    report["nfl_archive_only_seasons"] = list(range(FIRST_SEASON, MODEL_START))
    report["nfl_sources"] = [
        {"url": f"{NFL}/pbp/{path.name}", "sha256": digest(path)} for path in paths.values()
    ]
    skipped = 0
    for year, path in paths.items():
        if year < MODEL_START:
            continue
        games, plays, omitted = _nfl(schedule, path, year, 400)
        skipped += omitted
        for table, rows in (("raw_nfl_games", games), ("raw_nfl_plays", plays)):
            writers[table].writerows(rows)
            counts[table] += len(rows)
    report["excluded_nfl_administrative_rows"] = skipped
    completed = con.execute("""
        select count(*) from archive.nfl_games where season >= ? and home_score is not null
        and away_score is not null
    """, [MODEL_START]).fetchall()[0][0]
    observed = con.execute("""
        select count(*) from archive.nfl_plays p join archive.nfl_games g using (game_id, season)
        where season >= ? and g.home_score is not null and g.away_score is not null
    """, [MODEL_START]).fetchall()[0][0]
    if counts["raw_nfl_games"] != completed or counts["raw_nfl_plays"] + skipped != observed:
        raise ValueError("incomplete NFL schedule conversion")


def _archive_cricket(con, path, out, writers, counts, report):
    # Never extract archive paths. Keep only a single parsed match in memory.
    matches, scores, events = out / "matches.csv", out / "innings.csv", out / "deliveries.csv"
    excluded = Counter()
    total_balls = 0
    with (ZipFile(path) as archive, matches.open("x", encoding="utf-8", newline="") as mf,
          scores.open("x", encoding="utf-8", newline="") as sf,
          events.open("x", encoding="utf-8", newline="") as ef):
        match_writer = csv.writer(mf)
        score_writer = csv.writer(sf)
        event_writer = csv.writer(ef)
        entries = _entries(archive, "all", history=True)
        description = _member(archive, archive.getinfo("README.txt")).decode("utf-8")
        withheld = re.search(r"([\d,]+) matches have been withheld", description)
        report["cricket_withheld_by_source"] = (
            int(withheld[1].replace(",", "")) if withheld else None
        )
        for entry in entries:
            game = entry.filename[:-5]
            data = json.loads(_member(archive, entry))
            info, innings = data["info"], data["innings"]
            deliveries = list(_deliveries(innings))
            match, balls, reason = _project(game, info, innings, deliveries)
            teams = info["teams"]
            match_writer.writerow((
                game, info["dates"][0], info["dates"][-1], info["season"], info["match_type"],
                info.get("gender"), info.get("event", {}).get("name"), teams[0], teams[1],
                info.get("venue"), info["outcome"].get("winner"), json.dumps(info["outcome"]),
                len(innings), len(deliveries), reason,
            ))
            for number, block in enumerate(innings, 1):
                penalty = block.get("penalty_runs", {})
                score_writer.writerow((
                    game, number, block["team"], block.get("super_over", False),
                    block.get("declared", False), block.get("forfeited", False),
                    penalty.get("pre", 0), penalty.get("post", 0),
                    json.dumps(block["target"]) if "target" in block else None,
                ))
            event_writer.writerows((game, *row) for row in deliveries)
            total_balls += len(deliveries)
            if reason:
                excluded[reason] += 1
                continue
            writers["raw_cricket_matches"].writerow(match)
            writers["raw_cricket_deliveries"].writerows(balls)
            counts["raw_cricket_matches"] += 1
            counts["raw_cricket_deliveries"] += len(balls)
    con.execute("""
        create table archive.cricket_matches (
            game_id varchar primary key, event_date date, end_date date, season varchar,
            match_type varchar, gender varchar, competition varchar, team_1 varchar,
            team_2 varchar, venue varchar, winner varchar, outcome json, innings integer,
            deliveries integer, model_exclusion varchar
        )
    """)
    con.execute("""
        create table archive.cricket_innings (
            game_id varchar, inning integer, batting_team varchar, super_over boolean,
            declared boolean, forfeited boolean, penalty_before integer, penalty_after integer,
            target json, primary key (game_id, inning)
        )
    """)
    con.execute("""
        create table archive.cricket_deliveries (
            game_id varchar, play_id integer, inning integer, batting_team varchar,
            over_number integer, runs integer, is_legal boolean, wickets integer,
            batter_runs integer, extras integer, super_over boolean, wicket_kinds json
        )
    """)
    for table, file in (("cricket_matches", matches), ("cricket_innings", scores),
                        ("cricket_deliveries", events)):
        con.execute(f"COPY archive.{table} FROM ? (FORMAT csv, HEADER false)", [str(file)])
        file.unlink()
    # Scores for all formats stay separate from standard T20 feature calculations.
    # Preserve a forfeited innings without assigning a fictitious score.
    con.execute("""
        create view archive.cricket_scores as
        with totals as (
            select game_id, inning, batting_team, sum(runs) as delivery_runs,
                   sum(is_legal::integer) as legal_balls, sum(wickets) as wickets
            from archive.cricket_deliveries group by all
        )
        select i.*, case when not forfeited then
                   coalesce(delivery_runs, 0) + penalty_before + penalty_after end as runs,
               coalesce(legal_balls, 0) as legal_balls, coalesce(wickets, 0) as wickets
        from archive.cricket_innings i left join totals using(game_id, inning, batting_team)
    """)
    report["cricket_innings"] = con.execute(
        "select count(*) from archive.cricket_innings"
    ).fetchall()[0][0]
    if report["cricket_innings"] != con.execute(
        "select sum(innings) from archive.cricket_matches"
    ).fetchall()[0][0]:
        raise ValueError("incomplete cricket innings archive")
    bad = con.execute("""
        with grouped as (
            select game_id, count(*) as n, min(play_id) as first_play, max(play_id) as last_play
            from archive.cricket_deliveries group by game_id
        )
        select count(*) from archive.cricket_matches full join grouped using (game_id)
        where deliveries is null or deliveries <> coalesce(n, 0) or first_play <> 1 or last_play <> n
    """).fetchall()[0][0]
    if bad or counts["raw_cricket_matches"] + sum(excluded.values()) != len(entries):
        raise ValueError("Cricsheet delivery or match reconciliation failed")
    report["excluded_cricket_matches"] = dict(excluded)
    report["cricket_formats"] = dict(con.execute(
        "select match_type, count(*) from archive.cricket_matches group by match_type"
    ).fetchall())
    if total_balls != con.execute("select count(*) from archive.cricket_deliveries").fetchall()[0][0]:
        raise ValueError("incomplete cricket delivery archive")


def convert(sources: Path, out: Path, database: Path, *,
            digest: Callable[[Path], str] = _sha) -> dict:
    """Write only to an empty candidate location. Callers own staging and promotion."""
    if database.exists():
        raise FileExistsError(database)
    out.mkdir()
    schedule, cricket = sources / "games.parquet", sources / "all_json.zip"
    paths = {year: sources / f"play_by_play_{year}.parquet" for year in seasons(schedule)}
    if any(not 0 < path.stat().st_size <= 100_000_000 for path in paths.values()):
        raise ValueError("invalid play-by-play file size")
    # The archive and the registry share NFL assets. Never cache across conversions.
    source_digest = cache(digest)
    counts: Counter[str] = Counter()
    report: dict = {
        "scope": "Cricsheet all formats and nflverse from 1999. Features for standard T20 and NFL from 2002.",
        "attribution": [
            "Cricsheet https://cricsheet.org/ ODC-By-1.0 https://opendatacommons.org/licenses/by/1-0/",
            "nflverse https://github.com/nflverse/nflverse-data CC-BY-4.0 https://creativecommons.org/licenses/by/4.0/",
        ],
        "transformations": "Selected fields, standardized NFL franchise codes, computed scores and derived features.",
    }
    settings: dict = {"threads": 2, "memory_limit": "2GB"}
    with duckdb.connect(str(database), config=settings) as con, ExitStack() as stack:
        con.execute("set enable_progress_bar = false")
        con.execute("create schema archive")
        writers = {}
        for table, header in HEADERS.items():
            stream = stack.enter_context((out / f"{table}.csv").open("x", encoding="utf-8", newline=""))
            writers[table] = csv.writer(stream, lineterminator="\n")
            writers[table].writerow(header.split())
        _archive_nfl(con, schedule, paths, writers, counts, report, source_digest)
        _archive_cricket(con, cricket, out, writers, counts, report)
        report["archive"] = {}
        for sport, table, child in (("nfl", "nfl_games", "nfl_plays"),
                                     ("cricket", "cricket_matches", "cricket_deliveries")):
            number, first, last = con.execute(
                f"select count(*), min(event_date), max(event_date) from archive.{table}"
                + (" where home_score is not null and away_score is not null" if sport == "nfl" else "")
            ).fetchall()[0]
            report["archive"][sport] = {
                "games": number, "from": first.isoformat(), "through": last.isoformat(),
                "events": con.execute(f"select count(*) from archive.{child}").fetchall()[0][0],
            }
    if set(counts) != set(HEADERS) or not all(counts.values()):
        raise ValueError("empty history conversion")
    report["rows"] = dict(counts)
    write_metadata(out, schedule, {y: p for y, p in paths.items() if y >= MODEL_START},
                   cricket, "all", report, digest=source_digest)
    return report
