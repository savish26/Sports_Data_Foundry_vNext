select
    game_id, inning
from {{ ref('events') }}
where sport = 'cricket'
group by game_id, inning
having sum(wickets) > 10 or count(distinct offense_team) <> 1
    or count(distinct defense_team) <> 1

union all
select e.game_id, e.inning
from {{ ref('events') }} as e
join {{ ref('games') }} as g using (sport, game_id)
where e.sport = 'cricket' and g.scheduled_balls_per_innings is not null
group by e.game_id, e.inning, g.scheduled_balls_per_innings
having sum(cast(e.is_legal as integer)) > g.scheduled_balls_per_innings
