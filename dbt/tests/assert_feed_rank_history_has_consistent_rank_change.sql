SELECT
    raw_feed_response_id,
    feed_name,
    item_id,
    rank_position,
    previous_rank_position,
    rank_change

FROM {{ ref('int_feed_rank_history') }}
WHERE
    (
        previous_rank_position IS NULL
        AND rank_change IS NOT NULL
    )
    OR (
        previous_rank_position IS NOT NULL
        AND rank_change IS DISTINCT FROM previous_rank_position - rank_position
    )