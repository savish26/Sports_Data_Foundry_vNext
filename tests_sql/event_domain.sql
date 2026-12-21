select e.*
from {{ ref('events') }} as e
left join {{ ref('games') }} as g using (sport, game_id)
where
    g.game_id is null
    or g.home_score is null
    or e.play_id < 1
    or e.offense_team is null
    or e.defense_team is null
    or e.offense_team = e.defense_team
    or e.offense_team not in (g.home_team, g.away_team)
    or e.defense_team not in (g.home_team, g.away_team)
    or e.points is null
    or e.points < 0
    or (e.points = 0 and e.scoring_team is not null)
    or (e.points > 0 and (e.scoring_team is null or e.scoring_team not in (g.home_team, g.away_team)))
    or (e.sport = 'nfl' and (
        e.play_kind is null
        or e.play_kind not in ('pass', 'run', 'kick', 'try', 'other')
        or e.points not in (0, 1, 2, 3, 6)
        or (e.down is not null and e.down not between 1 and 4)
        or (e.play_kind in ('pass', 'run') and e.down is null)
        or (e.yardline_100 is not null and e.yardline_100 not between 0 and 100)
        or (e.epa is not null and not isfinite(e.epa))
    ))
    or (e.sport = 'cricket' and (
        e.inning is null or e.inning not between 1 and 2 or e.is_legal is null
        -- Cricsheet can group retirements on one ball. The innings total is also capped at ten.
        or e.wickets is null or e.wickets not between 0 and 10
        or (e.points > 0 and e.scoring_team <> e.offense_team)
    ))
