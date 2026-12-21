select e.sport, e.game_id, e.play_id
from {{ ref('events_ml') }} as e
left join {{ ref('game_team_features') }} as f
  on e.sport = f.sport and e.game_id = f.game_id and e.offense_team = f.team
where f.team is null
   or e.event_date is distinct from f.event_date
   or e.history_through_date is distinct from f.history_through_date
   or e.previous_games is distinct from f.previous_games
   or e.rest_days is distinct from f.rest_days
   or e.split is distinct from f.split
   or e.team_score_avg_3 is distinct from f.team_score_avg_3
   or e.team_points_allowed_avg_3 is distinct from f.team_points_allowed_avg_3
   or e.offense_pass_epa_3 is distinct from f.offense_pass_epa_3
   or e.offense_run_epa_3 is distinct from f.offense_run_epa_3
   or e.defense_pass_epa_3 is distinct from f.defense_pass_epa_3
   or e.defense_run_epa_3 is distinct from f.defense_run_epa_3
