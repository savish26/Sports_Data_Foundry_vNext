-- depends_on: {{ ref('games') }}
{% set stale_rows %}{% raw %}
delete from {{ this }} as old
where not exists (
    select 1 from {{ ref('games') }} as g
    where g.sport = old.sport and g.game_id = old.game_id
      and old.team in (g.home_team, g.away_team)
)
{% endraw %}{% endset %}
{{ config(
    materialized='incremental',
    schema='gold',
    incremental_strategy='merge',
    unique_key=['sport', 'game_id', 'team'],
    on_schema_change='fail',
    post_hook=stale_rows
) }}

select * from {{ ref('team_features_expected') }}
{% if is_incremental() %}
except
select * from {{ this }}
{% endif %}
