{{ config(materialized='table', schema='silver', on_schema_change='fail') }}

select
    cast('nfl' as varchar) as sport,
    cast(game_id as varchar) as game_id,
    cast(season as integer) as season,
    cast(event_date as date) as event_date,
    cast(home_team as varchar) as home_team,
    cast(away_team as varchar) as away_team,
    cast(home_score as integer) as home_score,
    cast(away_score as integer) as away_score,
    cast(null as integer) as scheduled_balls_per_innings
from {{ foundry_input('raw_nfl_games') }}
union all
select
    cast('cricket' as varchar),
    cast(game_id as varchar),
    cast(season as integer),
    cast(event_date as date),
    cast(home_team as varchar),
    cast(away_team as varchar),
    cast(home_score as integer),
    cast(away_score as integer),
    cast(scheduled_balls_per_innings as integer)
from {{ foundry_input('raw_cricket_matches') }}
