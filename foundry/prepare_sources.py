from __future__ import annotations

import argparse
import csv
import hashlib
import heapq
import json
import math
import re
import sys
from collections.abc import Iterable
from datetime import UTC, date, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any
from zipfile import ZIP_DEFLATED, ZIP_STORED, BadZipFile, ZipFile, ZipInfo

import duckdb

from .registry import load_registry

NFL = "https://github.com/nflverse/nflverse-data/releases/download"
CRICKET = "https://cricsheet.org/downloads"
MAX_MEMBER = 3_000_000
NFL_BATCH_SIZE = 2048
HEADERS = {
    "raw_nfl_games": "game_id season event_date home_team away_team home_score away_score",
    "raw_nfl_plays": (
        "game_id play_id offense_team defense_team scoring_team points epa play_kind down "
        "yardline_100 source_play_id"
    ),
    "raw_cricket_matches": (
        "game_id season event_date home_team away_team home_score away_score "
        "scheduled_balls_per_innings"
    ),
    "raw_cricket_deliveries": (
        "game_id play_id inning offense_team defense_team runs is_legal wickets"
    ),
}
FRANCHISE = {"SD": "LAC", "STL": "LA", "OAK": "LV"}


def _sha(file: Path) -> str:
    with file.open("rb") as src:
        return hashlib.file_digest(src, "sha256").hexdigest()


def _nfl(games_path: Path, plays_path: Path, year: int, limit: int) -> tuple:
    games_path, plays_path = games_path.resolve(strict=True), plays_path.resolve(strict=True)
    if games_path.stat().st_size > 5_000_000 or plays_path.stat().st_size > 100_000_000:
        raise ValueError("NFL source exceeds the adapter budget")
    with duckdb.connect(config={"threads": 2}) as db:
        schedules = db.execute("""
            SELECT game_id, season, CAST(gameday AS DATE), home_team, away_team,
                   CAST(home_score AS INTEGER), CAST(away_score AS INTEGER)
            FROM read_parquet(?)
            WHERE season = ? AND home_score IS NOT NULL AND away_score IS NOT NULL
            ORDER BY gameday, game_id LIMIT ?
        """, [str(games_path), year, limit]).fetchall()
        # nflverse uses current abbreviations for relocated franchises in play-by-play.
        games = [(k, y, d, FRANCHISE.get(h, h), FRANCHISE.get(a, a), hs, aws)
                 for k, y, d, h, a, hs, aws in schedules]
        if not games:
            raise ValueError(f"no completed NFL schedule rows for {year}")
        db.execute("""
            WITH source AS (
                SELECT game_id, play_id, order_sequence, posteam, defteam, sp, epa,
                       play_type, two_point_attempt, down, yardline_100,
                       total_home_score, total_away_score
                FROM read_parquet(?)
                WHERE season = ? AND game_id IN (SELECT unnest(?))
            )
            SELECT game_id, play_id, order_sequence, posteam, defteam, sp, epa,
                   play_type, two_point_attempt, down, yardline_100,
                   total_home_score - coalesce(lag(total_home_score) OVER w, 0) AS home_delta,
                   total_away_score - coalesce(lag(total_away_score) OVER w, 0) AS away_delta
            FROM source
            WINDOW w AS (PARTITION BY game_id ORDER BY order_sequence, play_id)
            ORDER BY game_id, order_sequence, play_id
        """, [str(plays_path), year, [g[0] for g in games]])
        return _validate_plays(games, _play_rows(db))


def _play_rows(db: duckdb.DuckDBPyConnection):
    # Bound raw rows in Python while keeping one chronology across batch boundaries.
    while batch := db.fetchmany(NFL_BATCH_SIZE):
        yield from batch


def _validate_plays(games: list, rows: Iterable[tuple]) -> tuple:
    teams = {g[0]: (g[3], g[4]) for g in games}
    output: list[tuple] = []
    sequence: dict[str, int] = {}
    last_order: dict[str, tuple] = {}
    skipped = 0
    for game, raw_id, order, offense, defense, flag, epa, play, attempt, down, yard, h, a in rows:
        if (order is None or not math.isfinite(order) or raw_id is None or not math.isfinite(raw_id)
                or (game in last_order and (order, raw_id) <= last_order[game])):
            raise ValueError(f"NFL chronology missing or invalid for {game}")
        last_order[game] = order, raw_id
        if h is None or a is None:
            raise ValueError(f"NFL score missing for {game}")
        if (h, a) != (0, 0) and (
            not flag or bool(h) == bool(a) or (h + a) not in {1, 2, 3, 6}
        ):
            raise ValueError(f"NFL invalid score transition for {game}")
        home, away = teams[game]
        if offense not in (home, away) or defense not in (home, away) or offense == defense:
            if h or a or play in {"pass", "run"}:
                raise ValueError(f"NFL participants missing on a material play for {game}")
            skipped += 1
            continue
        kind = "try" if attempt else play if play in {"pass", "run"} else (
            "kick" if play in {"punt", "kickoff", "field_goal", "extra_point"} else "other"
        )
        pos = sequence.get(game, 0) + 1
        sequence[game] = pos
        output.append((game, pos, offense, defense, home if h else away if a else None,
                       int(h + a), epa, kind, down, yard, raw_id))
    missing = teams.keys() - sequence.keys()
    if missing:
        raise ValueError(f"missing NFL play-by-play for {sorted(missing)[:5]}")
    return games, output, skipped


def _member(archive: ZipFile, entry: ZipInfo) -> bytes:
    if entry.compress_type not in (ZIP_STORED, ZIP_DEFLATED):
        raise ValueError("unsupported Cricsheet compression")
    if not 0 < entry.file_size <= MAX_MEMBER:
        raise ValueError("invalid Cricsheet member size")
    data = bytearray()
    with archive.open(entry) as stream:
        while chunk := stream.read(65536):
            data.extend(chunk)
            if len(data) > entry.file_size:
                raise ValueError("Cricsheet member exceeds declared size")
    if len(data) != entry.file_size:
        raise ValueError("incomplete Cricsheet member")
    return bytes(data)


def _entries(archive: ZipFile, series: str, *, history: bool = False) -> list[ZipInfo]:
    if not re.fullmatch(r"[a-z0-9]+", series):
        raise ValueError("invalid Cricsheet competition slug")
    index = archive.getinfo("README.txt")
    if not 0 < index.file_size <= MAX_MEMBER:
        raise ValueError("invalid Cricsheet index")
    text = _member(archive, index).decode("utf-8")
    urls = re.findall(r"https://cricsheet\.org/downloads/[^\s]+_json\.zip", text)
    if urls != [f"{CRICKET}/{series}_json.zip"]:
        raise ValueError("Cricsheet series does not match the archive README")
    entries = [e for e in archive.infolist() if re.fullmatch(r"(?:wi_)?[0-9]+\.json", e.filename)]
    count, budget = (50_000, 8 * 1024**3) if history else (5_000, 256 * 1024**2)
    if not entries or len(entries) > count or len({e.filename for e in entries}) != len(entries):
        raise ValueError("invalid, duplicate, or oversized Cricsheet match index")
    if sum(e.file_size for e in entries) > budget or any(not 0 < e.file_size <= MAX_MEMBER for e in entries):
        raise ValueError("Cricsheet uncompressed match data exceeds the adapter budget")
    if history:
        # Refuse a new ID convention instead of silently dropping future matches.
        if sum(e.filename.endswith(".json") for e in archive.infolist()) != len(entries):
            raise ValueError("unrecognized match ID in the Cricsheet archive")
        listed = re.findall(r"^\d{4}-\d\d-\d\d - .*? - ((?:wi_)?\d+) - ", text, re.MULTILINE)
        if sorted(listed) != sorted(e.filename[:-5] for e in entries):
            raise ValueError("Cricsheet archive does not match its published match list")
    return sorted(entries, key=lambda e: e.filename)


def _reason(info: dict, innings: list) -> str | None:
    if info["match_type"] != "T20":
        return "other_format"
    if any(i.get("super_over") for i in innings):
        return "super_over"
    if "method" in info["outcome"] or "result" in info["outcome"]:
        return "method_tie_or_no_result"
    if len(innings) != 2 or any(i.get("penalty_runs") or i.get("forfeited") for i in innings):
        return "nonstandard_innings"
    return None


def _dismissals(records: list) -> tuple[int, str | None]:
    # A single entry can include multiple retirements. Preserve all source
    # kinds, but only count actual dismissals against the innings.
    kinds = [w["kind"] for w in records]
    wickets = sum(k not in {"retired hurt", "retired not out"} for k in kinds)
    ordinary = tuple(k for k in kinds if k not in {
        "retired out", "retired hurt", "retired not out",
    })
    grouped = {("caught", "timed out"), ("bowled", "timed out"), ("bowled", "run out")}
    if wickets > 10 or (len(ordinary) > 1 and ordinary not in grouped):
        raise ValueError("invalid grouped cricket dismissals")
    return wickets, json.dumps(kinds) if kinds else None


def _deliveries(innings: list):
    play = 0
    for number, block in enumerate(innings, 1):
        for over in block.get("overs", ()):
            for delivery in over["deliveries"]:
                play += 1
                extras = delivery.get("extras", ())
                legal = "wides" not in extras and "noballs" not in extras
                wickets, kinds = _dismissals(delivery["wickets"]) if "wickets" in delivery else (0, None)
                runs = delivery["runs"]
                yield (play, number, block["team"], over["over"], runs["total"],
                       legal, wickets, runs["batter"], runs["extras"],
                       bool(block.get("super_over")), kinds)


def _project(game: str, info: dict, innings: list, deliveries: list) -> tuple:
    if reason := _reason(info, innings):
        return None, [], reason
    home, away = info["teams"]
    if home == away or {block["team"] for block in innings} != {home, away}:
        raise ValueError(f"Cricket invalid teams for {game}")
    scheduled = int(info["overs"]) * int(info["balls_per_over"])
    runs = {home: 0, away: 0}
    legal_balls = {home: 0, away: 0}
    balls = []
    for play, inning, batting, _, value, legal, wickets, *_ in deliveries:
        bowling = away if batting == home else home
        runs[batting] += value
        legal_balls[batting] += legal
        balls.append((game, play, inning, batting, bowling, value, str(legal).lower(), wickets))
    if len({ball[2] for ball in balls}) != 2:
        return None, [], "nonstandard_innings"
    if max(legal_balls.values()) > scheduled:
        return None, [], "over_scheduled_balls"
    day = date.fromisoformat(info["dates"][0])
    match = (game, int(str(info["season"])[:4]), day, home, away, runs[home], runs[away], scheduled)
    return match, balls, None


def _eligible_cricket(archive: ZipFile, series: str, excluded: dict[str, int]):
    for entry in _entries(archive, series):
        raw = json.loads(_member(archive, entry))
        innings = raw["innings"]
        match, balls, reason = _project(entry.filename[:-5], raw["info"], innings,
                                        list(_deliveries(innings)))
        if reason:
            excluded[reason] = excluded.get(reason, 0) + 1
            continue
        yield match, balls


def _cricket(path: Path, limit: int, series: str) -> tuple:
    excluded: dict[str, int] = {}
    with ZipFile(path.resolve(strict=True)) as archive:
        # Validate the whole archive but only retain the earliest matches by date and ID.
        selected = heapq.nsmallest(limit, _eligible_cricket(archive, series, excluded),
                                   key=lambda item: (item[0][2], item[0][0]))
    if not selected:
        raise ValueError("no completed standard T20 matches in Cricsheet archive")
    return [item[0] for item in selected], [ball for _, balls in selected for ball in balls], excluded


def write_metadata(out: Path, games_path: Path, plays: dict[int, Path],
                   cricket_zip: Path, series: str, report: dict) -> None:
    config = []
    for sport in ("cricket", "nfl"):
        sources = []
        for table in HEADERS:
            if not table.startswith(f"raw_{sport}_"):
                continue
            item: dict[str, Any] = {"table": table, "file": f"{table}.csv"}
            if sport == "cricket":
                item.update(ref=f"{CRICKET}/{series}_json.zip", license="ODC-By-1.0",
                            upstream_sha256=_sha(cricket_zip))
            elif table == "raw_nfl_games":
                item.update(ref=f"{NFL}/schedules/games.parquet", license="CC-BY-4.0",
                            upstream_sha256=_sha(games_path))
            else:
                assets = [{"url": f"{NFL}/pbp/play_by_play_{year}.parquet", "sha256": _sha(path)}
                          for year, path in sorted(plays.items())]
                item.update(ref=assets, license="CC-BY-4.0")
                if len(assets) == 1:
                    item.update(ref=assets[0]["url"], upstream_sha256=assets[0]["sha256"])
            sources.append(item)
        config.append({"slug": sport, "active": True, "sources": sources})
    registry = out / "registry.json"
    registry.write_text(json.dumps({"sports": config}, indent=2) + "\n", encoding="utf-8")
    load_registry(registry)
    (out / "conversion.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")


def prepare(out: Path, games_path: Path, plays_path: Path, year: int,
            cricket_zip: Path, series: str, limit: int) -> dict[str, Any]:
    if not 2002 <= year <= datetime.now(UTC).date().year or not 1 <= limit <= 400:
        raise ValueError("year or match limit out of range")
    if out.exists():
        raise FileExistsError(f"destination already exists: {out}")
    nfl_games, nfl_plays, nfl_skips = _nfl(games_path, plays_path, year, limit)
    games, deliveries, exclusions = _cricket(cricket_zip, limit, series)
    outputs = dict(zip(HEADERS, [nfl_games, nfl_plays, games, deliveries], strict=True))
    if not all(outputs.values()):
        raise ValueError("empty source conversion")
    report = {
        "scope": "bounded chronological sample, not entire seasons",
        "rows": {key: len(value) for key, value in outputs.items()},
        "excluded_nfl_administrative_rows": nfl_skips,
        "excluded_cricket_matches": exclusions,
        "limitations": ["no DLS, ties, or super-over innings", "cricket team order is nominal"],
    }
    out.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=out.parent) as tmp:
        staged = Path(tmp) / "converted"
        staged.mkdir()
        for table, rows in outputs.items():
            with (staged / f"{table}.csv").open("x", encoding="utf-8", newline="") as fp:
                writer = csv.writer(fp)
                writer.writerow(HEADERS[table].split())
                writer.writerows(rows)
        write_metadata(staged, games_path, {year: plays_path}, cricket_zip, series, report)
        staged.rename(out)
    return report


def main() -> int:
    parser = argparse.ArgumentParser(description="Convert a bounded set of local official sports assets.")
    parser.add_argument("--nfl-games", type=Path, required=True)
    parser.add_argument("--nfl-plays", type=Path, required=True)
    parser.add_argument("--nfl-year", type=int, required=True)
    parser.add_argument("--cricket-zip", type=Path, required=True)
    parser.add_argument("--cricket-series", required=True)
    parser.add_argument("--max-games-per-sport", type=int, default=14)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    try:
        result = prepare(args.out, args.nfl_games, args.nfl_plays, args.nfl_year,
                         args.cricket_zip, args.cricket_series, args.max_games_per_sport)
    except (OSError, BadZipFile, duckdb.Error, KeyError, IndexError, TypeError, ValueError,
            AttributeError, RuntimeError) as err:
        print(f"Foundry stopped: {err}", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
