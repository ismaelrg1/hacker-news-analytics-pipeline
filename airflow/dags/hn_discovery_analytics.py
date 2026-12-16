import logging
import subprocess
from datetime import timedelta

from airflow.sdk import dag, task
from pendulum import datetime

logger = logging.getLogger(__name__)


@dag(
    dag_id="hn_discovery_analytics",
    start_date=datetime(2026, 9, 1, tz="UTC"),
    schedule="*/30 * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["hacker-news", "analytics"],
)
def build_hn_discovery_analytics() -> None:

    @task(
        pool="hacker_news_api",
        retries=5,
        retry_delay=timedelta(seconds=5),
        retry_exponential_backoff=True,
        max_retry_delay=timedelta(minutes=1),
        execution_timeout=timedelta(minutes=10),
    )
    def ingest_discovery_feeds() -> None:

        command = [
            "/opt/news-pipeline/.venv/bin/python",
            "-m",
            "hacker_news_pipeline.main",
            "discover",
            "--feed",
            "topstories",
            "--feed",
            "newstories",
            "--feed",
            "beststories",
        ]

        logger.info(
            "Starting Hacker News discovery ingestion | feeds=%s",
            ["topstories", "newstories", "beststories"],
        )

        subprocess.run(
            command,
            check=True,
            cwd="/opt/news-pipeline",
        )

    @task(execution_timeout=timedelta(minutes=5), retries=0)
    def dbt_build_analytics() -> None:
        command = [
            "/opt/news-pipeline/.venv/bin/dbt",
            "build",
            "--project-dir",
            "/opt/news-pipeline/dbt",
            "--profiles-dir",
            "/opt/news-pipeline/dbt",
            "--target-path",
            "/tmp/dbt-target",
            "--log-path",
            "/tmp/dbt-logs",
        ]

        logger.info("Starting Hacker News dbt build")

        subprocess.run(
            command,
            check=True,
            cwd="/opt/news-pipeline",
        )

    @task(execution_timeout=timedelta(minutes=2), retries=0)
    def dbt_check_feed_freshness() -> None:
        command = [
            "/opt/news-pipeline/.venv/bin/dbt",
            "source",
            "freshness",
            "--select",
            "source:hacker_news_analytics.hacker_news_staging.feed_rank_snapshots",
            "--project-dir",
            "/opt/news-pipeline/dbt",
            "--profiles-dir",
            "/opt/news-pipeline/dbt",
            "--target-path",
            "/tmp/dbt-freshness-target",
            "--log-path",
            "/tmp/dbt-freshness-logs",
        ]

        logger.info("Checking Hacker News feed snapshot freshness")

        subprocess.run(
            command,
            check=True,
            cwd="/opt/news-pipeline",
        )

    ingest_task = ingest_discovery_feeds()
    freshness_task = dbt_check_feed_freshness()
    dbt_task = dbt_build_analytics()

    ingest_task >> freshness_task >> dbt_task


hn_discovery_analytics = build_hn_discovery_analytics()
