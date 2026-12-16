SELECT
    raw_feed_response_id,
    feed_name,
    item_id,
    previous_observed_at,
    observed_at

FROM {{ ref('mart_story_rank_movements') }}
WHERE previous_observed_at > observed_at