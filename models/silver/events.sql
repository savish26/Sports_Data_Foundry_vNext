{{ config(materialized='table', schema='silver', on_schema_change='fail') }}

select
    cast('nfl' as varchar) as sport,
    cast(game_id as varchar) as game_id,
    cast(play_id as bigint) as play_id,
    cast(null as integer) as inning,
    cast(offense_team as varchar) as offense_team,
    cast(defense_team as varchar) as defense_team,
    nullif(cast(scoring_team as varchar), '') as scoring_team,
    cast(points as integer) as points,
    cast(epa as double) as epa,
    cast(play_kind as varchar) as play_kind,
    cast(null as boolean) as is_legal,
    cast(null as integer) as wickets,
    cast(down as integer) as down,
    cast(yardline_100 as double) as yardline_100
from {{ foundry_input('raw_nfl_plays') }}
union all
select
    cast('cricket' as varchar),
    cast(game_id as varchar),
    cast(play_id as bigint),
    cast(inning as integer),
    cast(offense_team as varchar),
    cast(defense_team as varchar),
    case when cast(runs as integer) > 0 then cast(offense_team as varchar) end,
    cast(runs as integer),
    cast(null as double),
    cast('delivery' as varchar),
    cast(is_legal as boolean),
    cast(wickets as integer),
    cast(null as integer),
    cast(null as double)
from {{ foundry_input('raw_cricket_deliveries') }}
