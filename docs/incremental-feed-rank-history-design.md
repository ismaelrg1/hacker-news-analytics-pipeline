# Incremental Feed Rank History Design

## Objective

Before this implementation, `int_feed_rank_history` read the complete
`staging.feed_rank_snapshots` history on every dbt run. As the number of feed
snapshots grows, recalculating the complete ranking history becomes more
expensive.

The model will be changed to an incremental table so that regular runs process only newly ingested feed snapshots while preserving correct previous-rank context for affected stories.

## Target grain and unique key

The target model has one row per item within a raw feed response.

```text
(raw_feed_response_id, item_id)
```

This combination is the dbt incremental `unique_key`.

`raw_feed_response_id` identifies one specific feed observation. `item_id`
identifies one item within that observation. An item can appear in multiple
feeds and snapshots, so `item_id` alone is not unique.

## Full-refresh behavior

A full refresh rebuilds the complete history from `staging.feed_rank_snapshots`.

It calculates, for every `(feed_name, item_id)`, the previous rank position and previous observation timestamp using this deterministic ordering:

```text
observed_at ASC, raw_feed_response_id ASC
```

A full refresh is required when the model is first created and whenever the
incremental assumptions described below are not satisfied.

## Incremental behavior

An incremental run identifies source rows whose
`(raw_feed_response_id, item_id)` combination is not already present in the
target table.

For each affected `(feed_name, item_id)`, the model retrieves the most recent
previous observation from the existing target table. These rows provide the
context required to calculate `LAG()` for the first new observation of an item.

The model then:

1. Selects new source snapshots.
2. Selects one preceding target row for each affected `(feed_name, item_id)`.
3. Unions the context rows and new rows.
4. Calculates `previous_rank_position` and `previous_observed_at` with `LAG()`.
5. Inserts or merges only the new source rows into the target table.

If an item has no previous observation in the same feed, its `previous_rank_position`, `previous_observed_at`, and `rank_change` remain `NULL`.

## Ordering rule

Ranking history is ordered within each `(feed_name, item_id)` partition by:

```text
observed_at ASC, raw_feed_response_id ASC
```

`raw_feed_response_id` resolves ties deterministically if two observations share the same timestamp.

`rank_change` is calculated as:

```text
previous_rank_position - rank_position
```

A positive value means that the item moved up the ranking. A negative value means that it moved down.

## Late-arriving data policy

The incremental strategy assumes that newly ingested snapshots represent new observations and do not have an `observed_at` earlier than already materialized observations for the same feed and item.

If late-arriving or backfilled snapshots are inserted, they can change the previous-rank relationship of existing rows. In that case, the pipeline must run:

```bash
uv run dbt build \
    --select int_feed_rank_history \
    --full-refresh \
    --project-dir dbt \
    --profiles-dir dbt
```

This rebuilds the complete ranking history and restores correct window-function results.

## Validation plan

The implementation will be validated by:

1. Running an initial `--full-refresh`.
2. Ingesting one or more new feed snapshots.
3. Running the incremental model.
4. Verifying that only new `(raw_feed_response_id, item_id)` rows were added.
5. Verifying that the first new observation of an existing item uses the rank
   from the previously materialized observation.
6. Comparing the incremental result with a subsequent `--full-refresh`.
7. Keeping dbt tests for model grain, temporal ordering, and rank-change consistency.
