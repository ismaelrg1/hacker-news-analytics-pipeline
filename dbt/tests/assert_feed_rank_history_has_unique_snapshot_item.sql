SELECT
    raw_feed_response_id,
    item_id

FROM {{ ref('int_feed_rank_history') }}
GROUP BY
    raw_feed_response_id,
    item_id
HAVING COUNT(*) > 1