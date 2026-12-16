SELECT
    h.raw_feed_response_id,
    h.feed_name,
    h.item_id,
    h.observed_at,
    h.previous_observed_at,
    c.item_type,
    c.title,
    c.author_username,
    c.url,
    c.score,
    h.previous_rank_position,
    h.rank_position,
    h.rank_change

FROM {{ ref('int_feed_rank_history') }} h
INNER JOIN {{ ref('int_current_item_versions') }} c
    ON h.item_id = c.item_id
WHERE
    c.item_type = 'story'
    AND h.previous_rank_position IS NOT NULL