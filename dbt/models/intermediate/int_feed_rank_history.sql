WITH feed_rank_history AS (
    SELECT
        raw_feed_response_id,
        feed_name,
        item_id,
        rank_position,
        observed_at,

        LAG(rank_position) OVER (
            PARTITION BY
                feed_name,
                item_id
            ORDER BY
                observed_at,
                raw_feed_response_id
        ) AS previous_rank_position,

        LAG(observed_at) OVER (
            PARTITION BY
                feed_name,
                item_id
            ORDER BY
                observed_at,
                raw_feed_response_id
        )AS previous_observed_at

    FROM {{ source('hacker_news_staging', 'feed_rank_snapshots') }}
)

SELECT
    raw_feed_response_id,
    feed_name,
    item_id,
    rank_position,
    observed_at,
    previous_rank_position,
    previous_observed_at,
    previous_rank_position - rank_position AS rank_change

FROM feed_rank_history