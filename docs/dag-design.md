# Airflow DAG Design

## Status

Implemented and validated in the local Docker Compose environment. Discovery
and changed-items synchronization have both completed scheduled executions;
the discovery DAG's source-freshness task has also completed successfully.

## Shared concurrency control

Both ingestion tasks use the one-slot `hacker_news_api` Airflow pool. This
serializes calls to the Hacker News API across DAGs. A dbt task does not use
the pool and may run after discovery ingestion releases it.

## Discovery DAG: `hn_discovery_analytics`

Orchestrate Hacker News discovery ingestion, source-freshness validation, and
the dbt analytical build as one reliable workflow.

```text
Python ingestion
    -> PostgreSQL raw and staging layers
    -> dbt source freshness
    -> dbt build
    -> PostgreSQL analytical models
```

## DAG definition

| Property | Value |
| --- | --- |
| DAG ID | `hn_discovery_analytics` |
| Schedule | Every 30 minutes (`*/30 * * * *`) |
| Catchup | Disabled (`catchup=False`) |
| Maximum active runs | `1` |
| API pool | `hacker_news_api` (one slot) |
| Intended owner | `data-engineering` |
| Data exchange | PostgreSQL, not XCom |

`max_active_runs=1` prevents a slow ingestion from overlapping with the next
scheduled interval. The chosen frequency leaves ample margin over the observed
2.5–3 minute execution duration.

## Task graph

```text
ingest_discovery_feeds
        |
        v
dbt_check_feed_freshness
        |
        v
dbt_build_analytics
```

The default Airflow dependency requires upstream success. Therefore, dbt is not
executed if ingestion or source freshness fails.

## Task: `ingest_discovery_feeds`

**Responsibility:** execute the existing Python CLI with all discovery feeds in
one invocation:

```text
topstories
newstories
beststories
```

The ingestion remains one task rather than one task per feed because the Python
workflow deduplicates item IDs across feeds while preserving their first-seen
order. Splitting feeds into separate Airflow tasks would make the same item
eligible for multiple detail requests in one DAG run.

**Outputs:**

- Immutable records in `raw.hn_feed_responses` and `raw.hn_item_responses`.
- Feed positions in `staging.feed_rank_snapshots`.
- Normalized item versions in `staging.item_versions`.

**Retry policy:**

| Setting | Value | Effect |
| --- | --- | --- |
| `retries` | `5` | Five retries after the initial attempt; six attempts at most. |
| `retry_delay` | 5 seconds | Initial wait after a failure. |
| `retry_exponential_backoff` | `True` | Applies exponential retry backoff. |
| `max_retry_delay` | 1 minute | Caps the fifth calculated delay at 60 seconds. |

The resulting retry waits are approximately 5, 10, 20, 40, and 60 seconds.
These retries happen within one DAG run. They are distinct from a future DAG
schedule, which creates independent runs.

The existing raw/staging design makes retries safe: repeated observations are
retained in raw, identical item payload versions update `last_seen_at`, and
rank snapshots are idempotent for one raw feed response.

A `200` response with JSON `null` for an item is not treated as a task failure.
The pipeline records the raw observation, emits a warning, skips staging for
that unavailable item, and continues processing the remaining item IDs.

## Task: `dbt_check_feed_freshness`

**Responsibility:** execute `dbt source freshness` for
`hacker_news_staging.feed_rank_snapshots` after discovery ingestion.

The source uses `observed_at` as its loaded-at field. A snapshot age of more
than 45 minutes emits a dbt warning; an age of more than 90 minutes produces a
dbt error and fails the task. The task has a two-minute execution timeout and
does not retry automatically: a stale source indicates a condition that should
be investigated instead of hidden through repeated checks.

When this task fails, `dbt_build_analytics` is not scheduled. Raw and staging
data from the completed ingestion remain available for diagnosis.

## Task: `dbt_build_analytics`

**Responsibility:** execute `dbt build` after successful ingestion and a
successful source-freshness check.

The command will build the dbt intermediate models and marts, then run all dbt
data tests. It reads Python-managed data from `staging` and publishes views in
the configured dbt target schema (`dbt_dev` in local development).

The task does not retry automatically. A dbt failure is commonly a SQL or data
quality failure that requires investigation rather than another identical run.
dbt writes its transient target and file-log artifacts to `/tmp` inside the
worker so that the application image remains read-only at runtime.

**Inputs:**

- `staging.item_versions`
- `staging.feed_rank_snapshots`

**Outputs:**

- Current item and feed-snapshot intermediate models, including the
  incremental ranking-history table.
- Current stories and current story-ranking marts.
- Historical story engagement-change and ranking-movement marts.
- dbt test results recorded in the Airflow task logs.

If this task fails, raw and staging records from the completed ingestion remain
available. Airflow reports dbt separately as failed, allowing the
transformation or quality issue to be diagnosed without losing source data.

## Data exchange and XCom policy

No feed IDs, item payloads, or dbt result sets are passed through XCom.

```text
ingest_discovery_feeds -> PostgreSQL -> dbt_check_feed_freshness -> dbt_build_analytics
```

PostgreSQL is the durable interface between tasks. XCom may later carry small
metadata such as record counts or a run identifier, but never the API payloads
or ranking lists.

## Future evolution

Likely additions are:

- Separate alerting or notification behavior for ingestion and dbt failures.
- Execution timeouts, concurrency limits, and task-level metrics.
- Alerting or notification behavior for source-freshness warnings and errors.
