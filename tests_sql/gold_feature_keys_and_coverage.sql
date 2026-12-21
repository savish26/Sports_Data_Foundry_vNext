with expected as (
    select sport, game_id, home_team as team from {{ ref('games') }}
    union all
    select sport, game_id, away_team as team from {{ ref('games') }}
),
actual as (
    select sport, game_id, team, count(*) as n
    from {{ ref('game_team_features') }}
    group by all
)
select sport, game_id, team
from expected full outer join actual using (sport, game_id, team)
where expected.sport is null or actual.sport is null or n <> 1
