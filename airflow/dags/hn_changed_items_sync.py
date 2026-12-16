import logging
import subprocess
from datetime import timedelta

from airflow.sdk import dag, task
from pendulum import datetime

logger = logging.getLogger(__name__)


@dag(
    dag_id="hn_changed_items_sync",
    start_date=datetime(2026, 9, 1, tz="UTC"),
    schedule="5,15,25,35,45,55 * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["hacker-news", "ingestion", "updates"],
)
def build_hn_changed_items_sync() -> None:
    @task(
        pool="hacker_news_api",
        retries=5,
        retry_delay=timedelta(seconds=5),
        retry_exponential_backoff=True,
        max_retry_delay=timedelta(minutes=1),
        execution_timeout=timedelta(minutes=10),
    )
    def ingest_changed_items() -> None:
        command = [
            "/opt/news-pipeline/.venv/bin/python",
            "-m",
            "hacker_news_pipeline.main",
            "sync-updates",
        ]

        logger.info("Starting Hacker News changed-items synchronization")

        subprocess.run(
            command,
            check=True,
            cwd="/opt/news-pipeline",
        )

    ingest_changed_items()


hn_changed_items_sync = build_hn_changed_items_sync()
