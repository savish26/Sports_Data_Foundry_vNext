select sport, game_id, play_id from {{ ref('events') }}
group by sport, game_id, play_id
having count(*) <> 1
