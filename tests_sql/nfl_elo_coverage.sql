with actual as (
    select
        game_id,
        count(*) as n,
        bool_and(isfinite(home_elo) and isfinite(away_elo)
                 and expected_home_result between 0 and 1) as valid
    from {{ ref('nfl_pregame_elo') }}
    group by game_id
),
nfl_games as (select game_id from {{ ref('games') }} where sport = 'nfl')
select game_id
from nfl_games full outer join actual using (game_id)
where nfl_games.game_id is null or actual.game_id is null or n <> 1 or valid is distinct from true
