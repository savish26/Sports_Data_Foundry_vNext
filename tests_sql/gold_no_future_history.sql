-- Recompute the last date and count independently using a date range.
-- All games on the same date share the same history, including doubleheaders.
with teams as (
    select sport, game_id, event_date, home_team as team, home_score as score from {{ ref('games') }}
    union all
    select sport, game_id, event_date, away_team, away_score from {{ ref('games') }}
),
expected as (
    select sport, game_id, team, event_date,
           count(score) over prior_dates as games,
           max(event_date) filter (where score is not null) over prior_dates as last_date
    from teams
    window prior_dates as (
        partition by sport, team order by event_date
        range between unbounded preceding and interval '1 day' preceding
    )
)
select sport, game_id, team
from expected as e
join {{ ref('game_team_features') }} as f using (sport, game_id, team)
where f.event_date is distinct from e.event_date
   or previous_games is distinct from e.games
   or history_through_date is distinct from e.last_date
   or rest_days is distinct from date_diff('day', e.last_date, e.event_date)
   or split not in ('train', 'validation', 'test')
   {% for n in [3, 5, 10] %}
   or (previous_games = 0 and (
       team_score_avg_{{ n }} is not null or team_points_allowed_avg_{{ n }} is not null
       or offense_pass_epa_{{ n }} is not null or offense_run_epa_{{ n }} is not null
       or defense_pass_epa_{{ n }} is not null or defense_run_epa_{{ n }} is not null
   ))
   {% endfor %}
