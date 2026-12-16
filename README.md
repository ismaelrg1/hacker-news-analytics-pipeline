# Hacker News Analytics Pipeline

Local pipeline that ingests public Hacker News discovery feeds into PostgreSQL,
preserves their history, and publishes tested analytical models with dbt.

The current implementation combines a Python ingestion pipeline, dbt
intermediate models and marts, and two scheduled Apache Airflow DAGs.

> **Version status:** v1 is complete and validated locally. The items in
> [Current scope and next steps](#current-scope-and-next-steps) are optional
> future extensions, not v1 requirements.

## Current architecture

```text
Apache Airflow scheduler
        |
        v
Redis broker -> Celery worker
        |
        v
Python CLI + httpx + Pydantic validation
        |
        +--> discovery feeds
        |      -> raw.hn_feed_responses
        |      -> staging.feed_rank_snapshots
        |      -> item responses -> raw.hn_item_responses
        |                         -> staging.item_versions
        |
        +--> changed-items updates
               -> raw.hn_updates_responses
               -> item responses -> raw.hn_item_responses
                                 -> staging.item_versions
        |
        v
dbt sources, intermediate models, and marts
        |
        +--> dbt_dev.mart_current_stories
        |
        +--> dbt_dev.mart_current_story_rankings
        |
        +--> dbt_dev.mart_story_engagement_changes
        |
        +--> dbt_dev.mart_story_rank_movements
```

`hn_discovery_analytics` orchestrates discovery, source-freshness validation,
and dbt validation:

```text
ingest_discovery_feeds -> dbt_check_feed_freshness -> dbt_build_analytics
```

`dbt_check_feed_freshness` measures `MAX(observed_at)` in
`staging.feed_rank_snapshots`. It warns after 45 minutes and fails after 90
minutes without a feed snapshot. A freshness error blocks the downstream dbt
build, preventing analytical models from being rebuilt from stale feed data.

`hn_changed_items_sync` requests `/v0/updates.json`, persists the response,
and refreshes only the item IDs reported as changed. It does not create ranking
snapshots or run dbt.

PostgreSQL is the durable interface between tasks; no API payloads or item
lists are passed through XCom.

The discovery DAG runs every 30 minutes. The changed-items DAG runs every ten
minutes at minutes `:05`, `:15`, `:25`, `:35`, `:45`, and `:55`. Both DAGs use
`max_active_runs=1`, `catchup=False`, and the one-slot `hacker_news_api` pool.
The shared pool prevents concurrent API ingestion tasks.

`ingest_discovery_feeds` coordinates the workflow:

1. Fetch each requested feed (`newstories`, `topstories`, or `beststories`).
2. Persist its complete response as a raw observation.
3. Expand its ordered item IDs into rank snapshots.
4. Deduplicate item IDs across the requested feeds while preserving their first
   appearance.
5. Fetch each unique item once, persist the raw response, and upsert its
   normalized version when the API returns an item object.

For example, if an item is present in both `topstories` and `newstories`, both
rank observations are retained, but the item detail endpoint is fetched once
during that run.

## Data model and history

| Table | Purpose |
| --- | --- |
| `raw.hn_feed_responses` | Immutable observations of feed payloads, including their payload hash and fetch time. |
| `raw.hn_updates_responses` | Immutable observations of `/v0/updates.json`, including changed item IDs and changed profile IDs. |
| `raw.hn_item_responses` | Immutable observations of individual Hacker News item payloads. Repeated reads and API `null` responses are retained. |
| `staging.feed_rank_snapshots` | One row per item and position in a specific feed response. This preserves ranking history. |
| `staging.item_versions` | One normalized version per `(item_id, payload_hash)`. Re-observing the same payload updates `last_seen_at`; a changed payload creates a new version. |

This means two staging versions for the same story can be correct. For example,
when its `score` changes, its API payload hash changes too, so the project
stores a new historical version instead of overwriting the old one.

## dbt analytical layer

dbt treats the Python-managed `staging` tables as sources and builds analytical
models in the target schema (`dbt_dev` for the local development profile).

| Layer | Model | Grain | Purpose |
| --- | --- | --- | --- |
| Intermediate | `int_current_item_versions` | One row per `item_id` | Most recently observed version of each Hacker News item. |
| Intermediate | `int_latest_feed_snapshots` | One row per `feed_name` and `rank_position` | All positions from the most recently observed snapshot of each feed. |
| Intermediate | `int_feed_rank_history` | One row per `raw_feed_response_id` and `item_id` | Historical feed positions with the preceding observation and calculated rank change. |
| Intermediate | `int_story_version_history` | One row per `item_id` and `payload_hash` | Historical story versions with values from the preceding observed version. |
| Mart | `mart_current_stories` | One row per visible story | Latest known attributes of visible stories. |
| Mart | `mart_current_story_rankings` | One row per `feed_name` and `rank_position` | Visible stories in the latest observed ranking of each feed. |
| Mart | `mart_story_engagement_changes` | One row per `item_id` and `payload_hash` | Absolute score and comment-count changes between observed story versions. |
| Mart | `mart_story_rank_movements` | One row per `raw_feed_response_id` and `item_id` with a previous observation | Historical movements of stories within discovery-feed rankings. |

All listed models are views except `int_feed_rank_history`, which is an
incremental table. It processes new `(raw_feed_response_id, item_id)` rows and
uses the latest persisted observation of each affected `(feed_name, item_id)`
as context for its window functions. If late-arriving or backfilled snapshots
are loaded, rebuild it with `--full-refresh`; see the
[incremental ranking-history design](docs/incremental-feed-rank-history-design.md)
for the complete contract.

See [analytics questions](docs/analytics-questions.md) for the questions,
semantics, limitations, and exploration queries supported by the marts.

## Project structure

```text
.
├── airflow/
│   ├── dags/                        # Airflow DAG definitions
│   └── Dockerfile                   # Airflow image with the application and dbt
├── alembic/                         # PostgreSQL schema migrations
├── dbt/                             # dbt project, models, tests, and profile
├── docs/                            # Analytical dataset documentation
├── src/hacker_news_pipeline/
│   ├── api/                         # HN client and Pydantic API schemas
│   ├── db/                          # SQLAlchemy ORM, sessions, repositories
│   ├── pipeline/                    # Hashing and ingestion workflows
│   ├── config.py                    # Environment-based settings
│   ├── logging_config.py
│   └── main.py                      # CLI entry point
├── tests/
│   ├── unit/
│   └── integration/
├── compose.yaml                     # Local PostgreSQL, Airflow, Redis, and Celery
└── pyproject.toml
```

## Prerequisites

- Python 3.12
- [uv](https://docs.astral.sh/uv/)
- Docker and Docker Compose

## Local setup

Create the local configuration file and adjust values if necessary:

```bash
cp .env.example .env
```

The `.env` file is local-only and must not be committed. It contains the
development and test database URLs used by the project.

Install the host development dependencies:

```bash
uv sync
```

## Airflow local environment

The Compose environment contains two PostgreSQL databases: the application
database (`hacker_news`) for raw, staging, and dbt data; and an internal
Airflow metadata database. Redis is the Celery broker between the scheduler
and worker.

Generate local-only values for the two Airflow secrets in `.env`:

```bash
docker run --rm apache/airflow:3.3.1 \
  python -c 'from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())'

python -c 'import secrets; print(secrets.token_urlsafe(32))'
```

Set their output as `AIRFLOW_FERNET_KEY` and
`AIRFLOW_API_AUTH_JWT_SECRET`, respectively. Never commit `.env`.

Build and initialize the local environment:

```bash
docker compose config --quiet
docker compose build
docker compose up airflow-init
docker compose up -d
docker compose ps
```

`airflow-init` applies only Airflow's metadata migrations. Apply this
project's Alembic migrations to the application database from the worker
image:

```bash
docker compose run --rm --no-deps airflow-worker \
  bash -c 'cd /opt/news-pipeline && alembic upgrade head'
```

Open the local UI at <http://localhost:8080>. This development environment
uses Airflow's simple auth manager with local administrator access; do not use
that setting in production.

The Compose initialization creates the one-slot `hacker_news_api` Airflow pool
used by both ingestion tasks. You can manually trigger either DAG from the UI.
View task logs from the DAG Grid; for Airflow service diagnostics, use for
example:

```bash
docker compose logs -f airflow-worker
docker compose logs -f airflow-scheduler
```

To stop the environment without deleting databases or volumes:

```bash
docker compose stop
```

Load the local environment variables before running dbt. The dbt profile uses
environment variables rather than storing database credentials in YAML:

```bash
set -a
source .env
set +a
```

The integration suite requires a separate `hacker_news_test` database. Create
it once, then apply the same migrations with the test URL:

```bash
docker compose exec postgres psql \
  -U analytics_user \
  -d postgres \
  -c "CREATE DATABASE hacker_news_test;"

HN_PIPELINE_DATABASE_URL="postgresql+psycopg://analytics_user:change_me_for_local_development@localhost:5433/hacker_news_test" \
  uv run alembic upgrade head
```

If the database already exists, PostgreSQL will report that fact; it is safe to
skip the creation command and run the migration command.

## Run an ingestion

Use the `discover` command with one or more `--feed` flags. Each selected feed
can contain hundreds of item IDs, so the command makes one detail request per
unique ID.

```bash
uv run python -m hacker_news_pipeline.main discover --feed topstories

uv run python -m hacker_news_pipeline.main \
  discover \
  --feed topstories \
  --feed newstories \
  --feed beststories
```

Synchronize changed items without fetching rankings:

```bash
uv run python -m hacker_news_pipeline.main sync-updates
```

Supported discovery feeds are `newstories`, `topstories`, and `beststories`.
Each command returns exit code `0` on success and `1` if the pipeline fails;
details are written through Python logging.

## Verify the stored data

For a quick local inspection:

```bash
docker compose exec postgres psql \
  -U analytics_user \
  -d hacker_news \
  -P pager=off \
  -c 'SELECT COUNT(*) AS raw_feed_responses FROM raw.hn_feed_responses;
      SELECT COUNT(*) AS raw_updates_responses FROM raw.hn_updates_responses;
      SELECT COUNT(*) AS rank_snapshots FROM staging.feed_rank_snapshots;
      SELECT COUNT(*) AS raw_item_responses FROM raw.hn_item_responses;
      SELECT COUNT(*) AS item_versions FROM staging.item_versions;'
```

## Build the analytical models

dbt reads the existing `staging` schema and creates models in `dbt_dev`:

```bash
uv run dbt debug --project-dir dbt --profiles-dir dbt

uv run dbt source freshness \
  --select source:hacker_news_analytics.hacker_news_staging.feed_rank_snapshots \
  --project-dir dbt \
  --profiles-dir dbt

uv run dbt build \
  --project-dir dbt \
  --profiles-dir dbt

uv run dbt docs generate \
  --project-dir dbt \
  --profiles-dir dbt
```

Use `dbt show` to preview a model without materializing it:

```bash
uv run dbt show \
  --select mart_current_story_rankings \
  --limit 20 \
  --project-dir dbt \
  --profiles-dir dbt
```

## Tests and quality checks

Unit tests isolate API, schema, hashing, CLI, and coordination behavior.
Integration tests use the dedicated PostgreSQL test database and verify ORM
constraints, repositories, transactions, and ingestion persistence.

```bash
uv run ruff format --check .
uv run ruff check .
uv run pyright
uv run pytest
uv run alembic check

set -a && source .env && set +a
uv run dbt build --project-dir dbt --profiles-dir dbt
```

## Design decisions

- Raw tables preserve every API observation for traceability and possible
  reprocessing. A `200` response with JSON `null` is stored in raw, logged as
  an unavailable item, and intentionally does not create a staging version.
- Payload hashes provide deterministic change detection. JSON object-key order
  does not affect a hash; list order does, because ranking order is meaningful.
- Feed rank snapshots are insert-only and idempotent per raw feed response.
- Item versions use PostgreSQL upsert logic. Repeated identical payloads move
  `last_seen_at` forward without creating a duplicate version.
- Feed and item ingestion each run in their own transaction. The discovery
  and changed-items workflows coordinate them, while failures are propagated
  to the CLI instead of being silently ignored.
- The Airflow ingestion tasks share a one-slot pool, preventing concurrent API
  calls while permitting dbt to run after discovery ingestion has released the
  pool.
- The discovery DAG checks the freshness of feed snapshots before running dbt.
  The freshness threshold is 45 minutes for warnings and 90 minutes for
  errors; an error prevents the downstream analytical build.
- dbt models use `source()` only for the Python-managed `staging` tables and
  `ref()` for dependencies between dbt models. This keeps lineage explicit.
- The dbt marts and non-historical intermediate models are views because the
  local data volume and transformations are currently small. The expanding
  ranking history is an incremental table with a persisted predecessor context
  for `LAG()` calculations.

## Current scope and next steps

Implemented:

- Hacker News API client and Pydantic response validation.
- PostgreSQL raw and staging schemas managed by Alembic.
- Raw and staging repositories with database constraints and idempotent writes.
- Feed, item, discovery, and changed-items synchronization workflows.
- Command-line entry point, structured logging, unit tests, and PostgreSQL
  integration tests.
- dbt source definitions, four intermediate models, four analytical marts, an
  incremental ranking-history table, and data tests for required fields,
  accepted values, model grain, temporal ordering, and calculated business
  metrics.
- dbt source freshness validation for discovery-feed snapshots, executed in
  the discovery DAG before the analytical build.
- A Docker Compose Airflow environment with CeleryExecutor, Redis, separate
  Airflow metadata storage, a custom application image, and the scheduled
  `hn_discovery_analytics` and `hn_changed_items_sync` DAGs, coordinated by a
  shared API pool.
- End-to-end manual and scheduled validation of discovery ingestion, changed
  item synchronization, dbt build, dbt tests, and the
  `dbt_dev.mart_current_story_rankings` mart through Airflow.
- dbt-generated documentation and analytical dataset documentation.

Planned next:

- User-profile synchronization and a user data model.
- More complete comment handling.

## Source

Data is obtained from the [official Hacker News API](https://github.com/HackerNews/API).
