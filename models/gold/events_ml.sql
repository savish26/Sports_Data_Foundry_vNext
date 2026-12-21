{{ config(materialized='table', schema='gold', on_schema_change='fail') }}

with event_states as (
    select
        e.*,
        g.event_date,
        g.season,
        g.scheduled_balls_per_innings,
        cast(coalesce(sum(e.points) over before_play, 0) as bigint) as points_before,
        case when e.sport = 'cricket' then
            cast(coalesce(sum(e.wickets) over before_play, 0) as integer)
        end as wickets_before,
        case when e.sport = 'cricket' then
            cast(coalesce(sum(cast(e.is_legal as integer)) over before_play, 0) as integer)
        end as legal_balls_before
    from {{ ref('events') }} as e
    join {{ ref('games') }} as g using (sport, game_id)
    window before_play as (
        partition by e.sport, e.game_id, e.inning
        order by e.play_id rows between unbounded preceding and 1 preceding
    )
),
chase_target as (
    select sport, game_id, cast(sum(points) + 1 as integer) as runs_to_win
    from {{ ref('events') }}
    where sport = 'cricket' and inning = 1
    group by sport, game_id
)
select
    s.sport,
    s.game_id,
    s.play_id,
    s.event_date,
    s.season,
    f.split,
    f.history_through_date,
    f.previous_games,
    f.rest_days,
    s.offense_team,
    s.defense_team,
    s.inning,
    case when s.sport = 'cricket' and s.scheduled_balls_per_innings = 120 then
        case
            when s.legal_balls_before < 36 then 'powerplay'
            when s.legal_balls_before < 90 then 'middle'
            else 'death'
        end
    end as t20_phase,
    s.points_before,
    s.wickets_before,
    s.legal_balls_before,
    s.scheduled_balls_per_innings - s.legal_balls_before as legal_balls_remaining_before,
    s.points_before * 6.0 / nullif(s.legal_balls_before, 0) as run_rate_before,
    case when c.runs_to_win is not null and s.scheduled_balls_per_innings is not null
             and s.legal_balls_before < s.scheduled_balls_per_innings then
         greatest(c.runs_to_win - s.points_before, 0) * 6.0
         / (s.scheduled_balls_per_innings - s.legal_balls_before)
    end as required_run_rate_before,
    c.runs_to_win,
    f.team_score_avg_3,
    f.team_points_allowed_avg_3,
    f.offense_pass_epa_3,
    f.offense_run_epa_3,
    f.defense_pass_epa_3,
    f.defense_run_epa_3,
    s.points as label_event_points,
    s.epa as label_epa,
    s.wickets as label_wickets
from event_states as s
left join {{ ref('game_team_features') }} as f
  on s.sport = f.sport and s.game_id = f.game_id and s.offense_team = f.team
left join chase_target as c on s.sport = c.sport and s.inning = 2 and s.game_id = c.game_id
