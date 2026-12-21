with actual as (
    select sport, game_id, play_id, offense_team, count(*) as n
    from {{ ref('events_ml') }}
    group by all
)
select sport, game_id, play_id
from {{ ref('events') }} as expected full outer join actual using (sport, game_id, play_id, offense_team)
where expected.sport is null or actual.sport is null or n <> 1
