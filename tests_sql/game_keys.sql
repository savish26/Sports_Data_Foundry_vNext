select sport, game_id from {{ ref('games') }}
group by sport, game_id
having count(*) <> 1
