SELECT
    raw_feed_response_id,
    feed_name,
    item_id,
    previous_observed_at,
    observed_at

FROM {{ ref('int_feed_rank_history') }}
WHERE previous_observed_at > observed_at