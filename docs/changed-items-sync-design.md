# Changed Items Synchronization Design

## Objective

Reduce unnecessary item-detail requests between full discovery runs.

The existing discovery workflow fetches the complete `topstories`, `newstories` and `beststories` feeds, the retrieves each unique item. This is appropiate for capturing ranking snapshots, but it repeatedly requests many unchanged item details.

This synchronization workflow uses the Hacker News `updates` endpoint to refresh only items reported as changed by the API.

## API Input

The workflow requests:

```text
GET /v0/updates.json
```

The response contains two lists:

```text
{
    "items": [8423305, 8420805],
    "profiles": ["example_user"]
}
```

The first implementation processes only `items`. Profile synchronization is explicitly out of scope until a user data model exists.

The `items` list is treated as an API-provided work list, not as complete history or a durable cursor. The workflow must remain safe if an item ID is returned mora than once across multiple executions.

## Data Flow

```text
/v0/updates.json
        |
        v
raw.hn_updates_responses
        |
        v
changed item IDs
        |
        v
/v0/item/{item_id}.json
        |
        +--> raw.hn_item_responses
        |
        +--> staging.item_versions
```

The workflow does not fetch discovery feeds and does not write `staging.feed_rank_snapshots`, because `updates` does not provide ranking positions.

## Data Written

A new raw table, `raw.hn_updates_responses`, should preserve each complete response from `/v0/updates.json`.

Suggested columns:

| **Column** | **Purpose** |
| -- | -- |
| `raw_updates_response_id` | Immutable primary key for the observed response. |
| `source_name` | Source identifier, such as `hacker_news`. |
| `response_payload` | Complete JSON response, including `items` and `profiles`. |
| `payload_hash` | Deterministic SHA-256 hash of the response payload. |
| `fetched_at` | UTC time at which the response was received. |

For every ID from `items`, the workflow reuses the existing `ingest_item()` function. Therfore, changed items continue to use the established raw and staging behavior:
-   every API response is preserved in `raw.hn_item_responses`;
- identical payloads update `last_seen_at`;
- changed payloads create a new `staging.item_versions` row;
- a JSON `null` response is preserved in raw, logged as a warning, and does not create a staging version.

## Database Constraints

`raw.hn_updates_responses` should use:

- `response_payload JSONB NOT NULL`
- `payload_hash VARCHAR(64) NOT NULL`
- the existing SHA-256 lowercase-hex format check
- `fetched_at TIMESTAMPTZ NOT NULL`

## Idempotency

The workflow is safe to rerun.
- Every `/v0/updates.json` response is stored as a separate raw observation.
- Item IDs are deduplicated within one synchronization run before requesting item details.
- Repeated item-detail requests are safe because raw observations are append-only.
- `StagingItemVersionRespository` uses `(item_id, payload_hash)` as its idempotency key.
- Re-reading an identical item payload does not create another staging version; it only advances `last_seen_at`.

The workflow does not rely on storing a checkpont because the API response is not a durable incremental offset. Idempotent persistence protects the system when the API returns already-seen IDs.

## Validation and Tests

- Validate that `updates.json` contains an `items` list of positive integer IDs.
- Ignore `profiles` during the first implementation, while preserving them in
  the raw response payload.
- Test valid updates responses, invalid payloads, duplicate item IDs, empty
  item lists, HTTP failures, and item-level `null` responses.
- Verify that repeated synchronization runs remain idempotent.

## Failure Handling

HTTP errors, network failures, invalid non-nul payloads, and database errors cause the task to fail so that Airflow can retry it.

A single item response with JSON `null` is not a task failure. It is presisted in raw and skipped from staigng so that the remaining changed items continue to be processed.

The full synchronization runs in one CLI invocation. A failure after some items have been persisted is safe to retry because raw persistence is append-only and staging upserts are idempotent.

## Operational Metrics

Each run should log:

- Number of changed item IDs received.
- Number of unique IDs processed.
- Number of item versions created or updated.
- Number of unavailable (`null`) item responses.
- Total execution duration.

## Relationship with dbt

The dbt models are views over the Python-managed staging tables. Therefore, when this workflow writes a newer item version, analytical queries against the existing dbt views reflect that version immediately.

This workflow does not need to execute `dbt build` after every run.

The scheduled discovery DAG continues to execute `dbt build` every 30 minutes to validate and publish the dbt models after a full discovery run. A future dedicated dbt-quality DAG could run those tests independently.

## Proposed DAG

```text
hn_changed_items_sync

fetch_changed_item_ids
        |
        v
ingest_changed_items
```

The initial implementation may keep these actions inside one task, similarly to `hn_discovery_analytics`, because the existing Python CLI already manafes transactions, persistence, logging, and item-level idempotency.

Recommended initial Airflow configurations:

| **Property** | **Value** |
| -- | -- |
| Schedule | Every 10 minutes, offset from the discovery schedule |
| Catchup | `False` |
| Maximum active runs | `1` |
| Retries | Exponential backoff for transient failures |
| Data exchange |  PostgresSQL, not XCom|

Before enablint both DAGs concurrently, their ingestion tasks shouls share an Aorflow pool with one slot. This prevents the full discovery workflow and the changed-items workflow from calling the Hacker News API at the same time.
