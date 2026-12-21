{{ config(materialized='table', schema='gold', on_schema_change='fail') }}

-- Precompute each slate once so the recursive step never rescans all seasons.
-- Neutral ratings (no home advantage), updated only after all games that day.
with recursive by_day as materialized (
    select
        row_number() over (order by event_date) as day_number,
        event_date,
        list(struct_pack(
            game_id := game_id, season := season, home_team := home_team,
            away_team := away_team, home_score := home_score, away_score := away_score
        ) order by game_id) as fixtures
    from {{ ref('games') }}
    where sport = 'nfl'
    group by event_date
),
rating_walk(day_number, ratings, results) as (
    select cast(0 as bigint), map([]::varchar[], []::double[]),
           []::struct(game_id varchar, season integer, event_date date, home_team varchar,
                     away_team varchar, home_elo double, away_elo double, expected_home_result double)[]
    union all
    select d.day_number, map_concat(s.ratings, next_day.changed_ratings), next_day.results
    from rating_walk as s
    join by_day as d on d.day_number = s.day_number + 1
    cross join lateral (
        with pregame as (
            select
                f.game_id,
                f.season,
                d.event_date,
                f.home_team,
                f.away_team,
                f.home_score,
                f.away_score,
                coalesce(map_extract_value(s.ratings, f.home_team), 1500.0) as home_elo,
                coalesce(map_extract_value(s.ratings, f.away_team), 1500.0) as away_elo
            from unnest(d.fixtures) as u(f)
        ),
        predictions as (
            select *,
                1.0 / (1.0 + pow(10.0, (away_elo - home_elo) / 400.0)) as expected_home_result
            from pregame
        ),
        scored as (
            select *,
                20.0 * ((case when home_score > away_score then 1.0
                              when home_score = away_score then 0.5 else 0.0 end)
                         - expected_home_result) as home_delta
            from predictions where home_score is not null and away_score is not null
        ),
        movements as (
            select home_team as team, home_elo as previous_elo, home_delta as delta from scored
            union all
            select away_team, away_elo, -home_delta from scored
        ),
        next_rating as (
            select team, min(previous_elo) + sum(delta) as elo
            from movements group by team
        )
        select
            coalesce((select map(list(team), list(elo)) from next_rating),
                     map([]::varchar[], []::double[])) as changed_ratings,
            (select list(struct_pack(
                game_id := game_id, season := season, event_date := event_date,
                home_team := home_team, away_team := away_team, home_elo := home_elo,
                away_elo := away_elo, expected_home_result := expected_home_result
            ) order by game_id) from predictions) as results
    ) as next_day
)
select
    r.game_id, r.season, r.event_date, r.home_team, r.away_team,
    r.home_elo, r.away_elo, r.expected_home_result
from rating_walk as walk, unnest(walk.results) as outcome(r)
