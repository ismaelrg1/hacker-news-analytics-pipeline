{{
    config(
        materialized="incremental",
        unique_key=["raw_feed_response_id", "item_id"],
    )
}}

WITH new_source_rows AS (
    SELECT
        raw_feed_response_id,
        feed_name,
        item_id,
        rank_position,
        observed_at

    FROM {{ source('hacker_news_staging', 'feed_rank_snapshots') }} AS source_snapshot

    {% if is_incremental() %}
    WHERE NOT EXISTS (
        SELECT 1
        FROM {{ this }} AS existing
        WHERE existing.raw_feed_response_id = source_snapshot.raw_feed_response_id
            AND existing.item_id = source_snapshot.item_id
    )
    {% endif %}
),

affected_feed_items AS (
    SELECT DISTINCT
        feed_name,
        item_id

    FROM new_source_rows
),

previous_context_rows AS (

    {% if is_incremental() %}

    SELECT
        raw_feed_response_id,
        feed_name,
        item_id,
        rank_position,
        observed_at

    FROM (

        SELECT
            existing.raw_feed_response_id,
            existing.feed_name,
            existing.item_id,
            existing.rank_position,
            existing.observed_at,

            ROW_NUMBER() OVER (
                PARTITION BY
                    existing.feed_name,
                    existing.item_id
                ORDER BY
                    existing.observed_at DESC,
                    existing.raw_feed_response_id DESC
            ) AS observation_recency

        FROM {{ this }} AS existing

        INNER JOIN affected_feed_items AS affected
            ON existing.feed_name = affected.feed_name
            AND existing.item_id = affected.item_id

    ) AS ranked_existing_rows

    WHERE observation_recency = 1

    {% else %}

    SELECT
        raw_feed_response_id,
        feed_name,
        item_id,
        rank_position,
        observed_at

    FROM new_source_rows
    WHERE FALSE

    {% endif %}

),

rows_for_window_calculation AS (

    SELECT
        raw_feed_response_id,
        feed_name,
        item_id,
        rank_position,
        observed_at,
        FALSE AS is_new_source_row

    FROM previous_context_rows

    UNION ALL

    SELECT
        raw_feed_response_id,
        feed_name,
        item_id,
        rank_position,
        observed_at,
        TRUE AS is_new_source_row

    FROM new_source_rows
),

rank_history AS (

    SELECT
        raw_feed_response_id,
        feed_name,
        item_id,
        rank_position,
        observed_at,
        is_new_source_row,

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
        ) AS previous_observed_at

    FROM rows_for_window_calculation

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

FROM rank_history
WHERE is_new_source_row
