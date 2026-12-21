select game_id
from {{ ref('events') }}
where sport = 'cricket'
group by game_id
having count(distinct inning) <> 2 or count(distinct offense_team) <> 2
union all
select game_id
from {{ ref('games') }}
where sport = 'cricket' and scheduled_balls_per_innings is not null and scheduled_balls_per_innings < 1
