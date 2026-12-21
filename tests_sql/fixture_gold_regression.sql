{{ config(enabled=var('bundled_fixture', false) or var('input_mode', 'bronze') == 'fixture') }}

with same_date as (
    select count(*) as n
    from {{ ref('game_team_features') }}
    where sport = 'nfl' and team = 'AA' and game_id in ('n-02', 'n-03')
      and previous_games = 1 and history_through_date = date '2023-09-01'
),
window_value as (
    select count(*) as n
    from {{ ref('game_team_features') }}
    where sport = 'nfl' and team = 'AA' and game_id = 'n-04'
      and previous_games = 3 and abs(offense_pass_epa_3 - 2.5) < 0.00001
),
date_batched_elo as (
    select count(*) as n from {{ ref('nfl_pregame_elo') }}
    where (game_id = 'n-02' and home_elo = 1510.0)
       or (game_id = 'n-03' and away_elo = 1510.0)
),
early_cricket as (
    select count(*) as n
    from {{ ref('events_ml') }}
    where sport = 'cricket' and game_id = 'c-01' and play_id = 2
      and points_before = 1 and label_event_points = 6 and t20_phase = 'powerplay'
      and legal_balls_before = 0 and wickets_before = 0
      and run_rate_before is null and runs_to_win is null
),
chase as (
    select count(*) as n from {{ ref('events_ml') }}
    where sport = 'cricket' and game_id = 'c-01' and play_id = 4
      and points_before = 4 and runs_to_win = 8 and legal_balls_remaining_before = 119
      and wickets_before = 0 and label_wickets = 1 and run_rate_before = 24
      and abs(required_run_rate_before - 24.0 / 119) < 0.00001
)
select 'same-date history' as violation from same_date where n <> 2
union all select 'pooled EPA' from window_value where n <> 1
union all select 'daily Elo' from date_batched_elo where n <> 2
union all select 'illegal delivery' from early_cricket where n <> 1
union all select 'chase state' from chase where n <> 1
