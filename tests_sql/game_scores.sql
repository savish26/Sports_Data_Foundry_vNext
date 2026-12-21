with totals as (
    select
        g.sport, g.game_id, g.home_team, g.away_team, g.home_score, g.away_score,
        count(e.play_id) as event_count,
        coalesce(sum(e.points) filter (where e.scoring_team = g.home_team), 0) as event_home,
        coalesce(sum(e.points) filter (where e.scoring_team = g.away_team), 0) as event_away
    from {{ ref('games') }} as g
    left join {{ ref('events') }} as e using (sport, game_id)
    group by all
)
select * from totals
where
    home_team = away_team or home_score < 0 or away_score < 0
    or ((home_score is null) <> (away_score is null))
    or (
        home_score is not null
        and (event_count = 0 or home_score <> event_home or away_score <> event_away)
    )
    or (home_score is null and event_count > 0)
