# Sports Data Foundry

[**Download the latest database (.zip)**](https://github.com/savish26/Sports_Data_Foundry_vNext/releases/latest/download/sports-database.zip) · [Coverage and dates](https://github.com/savish26/Sports_Data_Foundry_vNext/releases/latest/download/summary.json) · [Version history](https://github.com/savish26/Sports_Data_Foundry_vNext/releases) · [Daily build](https://github.com/savish26/Sports_Data_Foundry_vNext/actions/workflows/daily.yml)

One DuckDB file brings together cricket match and delivery records from [Cricsheet](https://cricsheet.org/) and NFL games and play-by-play from [nflverse](https://github.com/nflverse/nflverse-data). Anyone can download it without a GitHub account. The daily job is scheduled for 12:17 UTC. The latest link keeps serving the last successful release if an update fails.

## Start exploring

Unzip `sports-database.zip` and open `sports.duckdb` with DuckDB. The Python example uses `duckdb==2.0.1`. You do not need to install the build pipeline.

```python
import duckdb

with duckdb.connect("sports.duckdb", read_only=True) as db:
    print(db.execute("""
        SELECT match_type, count(*) AS matches, max(event_date) AS latest
        FROM archive.cricket_matches GROUP BY match_type ORDER BY matches DESC
    """).fetchall())
    print(db.execute("""
        SELECT season, count(*) AS games, avg(home_score + away_score) AS points_per_game
        FROM archive.nfl_games WHERE home_score IS NOT NULL
        GROUP BY season ORDER BY season DESC
    """).fetchall())
```

## Choose the right tables

| Tables | Coverage |
|---|---|
| `archive.cricket_matches`, `archive.cricket_innings`, `archive.cricket_scores`, `archive.cricket_deliveries` | All matches in the published Cricsheet JSON archive, including non-T20 formats. Join by `game_id` and, where applicable, `inning`. |
| `archive.nfl_games`, `archive.nfl_plays` | Schedules and available play-by-play since 1999. Games without scores can be future fixtures. Join by `game_id`. |
| `silver.games`, `silver.events` | Validated standard T20 matches and completed NFL games from 2002 onward. Join by `sport` and `game_id`. |
| `gold.game_team_features`, `gold.events_ml`, `gold.nfl_pregame_elo` | Prior-day team history, event state and NFL pregame ratings. Columns beginning with `label_` are outcomes. |
| `main.foundry_release` | Approved build record, upstream URLs, source hashes, transformations and coverage. |

For NFL, points_before is the combined score of both teams before the play. For cricket, it is the batting team’s score before the delivery in the current innings.

The archive includes selected fields for all available records. Coverage ends at each provider's latest published data. Some cricket matches are withheld by Cricsheet and some early NFL games have no published plays. See `summary.json` for those counts and IDs. `archive.cricket_matches.model_exclusion` identifies matches outside the T20 model rules. Cricket team order is nominal. Historical corrections can change earlier rows in later releases.

## Cite and reuse

For reproducible work, cite **savish26, Sports Data Foundry, Cricket and NFL database**, the exact [dated release](https://github.com/savish26/Sports_Data_Foundry_vNext/releases) and its URL. Record the database SHA-256 from the included `summary.json`. You can verify the ZIP with the release's [SHA256SUMS](https://github.com/savish26/Sports_Data_Foundry_vNext/releases/latest/download/SHA256SUMS).

Credit [Cricsheet](https://cricsheet.org/) under [ODC-By 1.0](https://opendatacommons.org/licenses/by/1-0/) and [nflverse](https://github.com/nflverse/nflverse-data) under [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). We selected fields, standardized NFL franchise codes, reconciled scores and calculated features. See [data licenses and attribution](DATA_LICENSES.md) for details.

## Code license

The [MIT license](LICENSE) covers the project code only. The [data licenses](DATA_LICENSES.md) apply to the databases and source records.

## Build it yourself

[Setup and operations](README.txt) covers Python 3.12, the local DuckLake pipeline, tests and the optional synthetic dashboard. GitHub's **Code → Download ZIP** contains the project source. Use the database link at the top for the data.
