{{ config(materialized='ephemeral') }}

with teams as (
    select sport, game_id, season, event_date, home_team as team, away_team as opponent,
           true as is_home, home_score as label_score, away_score as label_points_allowed
    from {{ ref('games') }}
    union all
    select sport, game_id, season, event_date, away_team, home_team,
           false, away_score, home_score
    from {{ ref('games') }}
),
epa_by_role as (
    select sport, game_id, offense_team as team, true as on_offense, play_kind,
           sum(epa) as total_epa, count(epa) as n
    from {{ ref('events') }}
    where sport = 'nfl' and play_kind in ('pass', 'run')
    group by all
    union all
    select sport, game_id, defense_team, false, play_kind, sum(epa), count(epa)
    from {{ ref('events') }}
    where sport = 'nfl' and play_kind in ('pass', 'run')
    group by all
),
epa_wide as (
    select sport, game_id, team,
    {% for role, on_offense in [('offense', 'true'), ('defense', 'false')] %}
      {% for kind in ['pass', 'run'] %}
        sum(total_epa) filter (where on_offense = {{ on_offense }} and play_kind = '{{ kind }}')
            as {{ role }}_{{ kind }}_epa,
        sum(n) filter (where on_offense = {{ on_offense }} and play_kind = '{{ kind }}')
            as {{ role }}_{{ kind }}_n{% if not (loop.last and role == 'defense') %},{% endif %}
      {% endfor %}
    {% endfor %}
    from epa_by_role
    group by sport, game_id, team
),
completed as (
    select t.sport, t.game_id, t.team, t.event_date,
           cast(count(*) over all_history as bigint) as previous_games,
    {% for window in [3, 5, 10] %}
          avg(t.label_score) over last_{{ window }} as team_score_avg_{{ window }},
          avg(t.label_points_allowed) over last_{{ window }} as team_points_allowed_avg_{{ window }},
      {% for role in ['offense', 'defense'] %}
        {% for kind in ['pass', 'run'] %}
          sum(e.{{ role }}_{{ kind }}_epa) over last_{{ window }} /
              nullif(sum(e.{{ role }}_{{ kind }}_n) over last_{{ window }}, 0)
              as {{ role }}_{{ kind }}_epa_{{ window }},
        {% endfor %}
      {% endfor %}
    {% endfor %}
           row_number() over (partition by t.sport, t.team, t.event_date order by t.game_id desc)
              as last_for_date
    from teams as t
    left join epa_wide as e using (sport, game_id, team)
    where t.label_score is not null and t.label_points_allowed is not null
    window all_history as (
        partition by t.sport, t.team order by t.event_date, t.game_id
        rows between unbounded preceding and current row
    )
    {% for window in [3, 5, 10] %}
      , last_{{ window }} as (
          partition by t.sport, t.team order by t.event_date, t.game_id
          rows between {{ window - 1 }} preceding and current row
      )
    {% endfor %}
),
history as (
    select * exclude (last_for_date) from completed where last_for_date = 1
)
select
    t.sport,
    t.game_id,
    t.season,
    t.event_date,
    t.team,
    t.opponent,
    t.is_home,
    cast(case
        when t.season <= cast('{{ var("train_through", 2023) | int }}' as integer) then 'train'
        when t.season <= cast('{{ var("validation_through", 2024) | int }}' as integer) then 'validation'
        else 'test'
    end as varchar) as split,
    h.event_date as history_through_date,
    cast(coalesce(h.previous_games, 0) as bigint) as previous_games,
    cast(date_diff('day', h.event_date, t.event_date) as integer) as rest_days,
    {% for window in [3, 5, 10] %}
        h.team_score_avg_{{ window }},
        h.team_points_allowed_avg_{{ window }},
      {% for role in ['offense', 'defense'] %}
        {% for kind in ['pass', 'run'] %}
          h.{{ role }}_{{ kind }}_epa_{{ window }},
        {% endfor %}
      {% endfor %}
    {% endfor %}
    t.label_score,
    t.label_points_allowed
from teams as t
asof left join history as h
  on t.sport = h.sport and t.team = h.team and t.event_date > h.event_date
