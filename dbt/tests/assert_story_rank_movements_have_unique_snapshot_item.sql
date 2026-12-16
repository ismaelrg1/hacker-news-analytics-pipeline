SELECT
    raw_feed_response_id,
    item_id

FROM {{ ref('mart_story_rank_movements') }}
GROUP BY
    raw_feed_response_id,
    item_id
HAVING COUNT(*) > 1