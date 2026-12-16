SELECT
    raw_feed_response_id,
    feed_name,
    item_id,
    previous_rank_position,
    rank_position,
    rank_change

FROM {{ ref('mart_story_rank_movements') }}
WHERE rank_change IS DISTINCT FROM previous_rank_position - rank_position