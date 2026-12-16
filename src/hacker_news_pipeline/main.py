import argparse
import logging
from collections.abc import Sequence

import httpx
from sqlalchemy.engine import Engine

from hacker_news_pipeline.api.hacker_news_client import HackerNewsClient
from hacker_news_pipeline.config import Settings
from hacker_news_pipeline.db.session import (
    create_database_engine,
    create_session_factory,
)
from hacker_news_pipeline.logging_config import configure_logging
from hacker_news_pipeline.pipeline.discovery_ingestion import ingest_discovery_feeds
from hacker_news_pipeline.pipeline.updates_ingestion import ingest_updates

logger = logging.getLogger(__name__)


def build_argument_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Hacker News data pipeline.")

    subparsers = parser.add_subparsers(
        dest="command",
        required=True,
    )

    discovery_parser = subparsers.add_parser(
        "discover",
        help="Ingest Hacker News discovery feeds."
    )

    discovery_parser.add_argument(
        "--feed",
        type=str,
        action="append",
        required=True,
        choices=("newstories", "topstories", "beststories"),
        help="One or more feed names.",
    )

    subparsers.add_parser(
        "sync-updates",
        help="Ingest items reported as changed by Hacker News."
    )

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_argument_parser()

    arguments = parser.parse_args(argv)

    engine: Engine | None = None

    try:
        settings = Settings()

        configure_logging(settings.log_level)

        engine = create_database_engine(settings.database_url)

        session_factory = create_session_factory(engine)

        with httpx.Client(timeout=settings.http_timeout_seconds) as http_client:
            client = HackerNewsClient(
                http_client=http_client,
                settings=settings,
            )

            if arguments.command == "discover":
                result = ingest_discovery_feeds(
                    client=client,
                    session_factory=session_factory,
                    feed_names=arguments.feed,
                )

                logger.info(
                    "Discovery pipeline completed | feed_count=%s "
                    "ingested_item_count=%s unique_item_count=%s",
                    len(result.feed_results),
                    len(result.item_results),
                    result.unique_item_count,
                )

            elif arguments.command == "sync-updates":
                result = ingest_updates(
                    client=client,
                    session_factory=session_factory,
                )

                logger.info(
                    "Updates synchronization completed | "
                    "received_item_count=%s unique_item_count=%s "
                    "profile_count=%s unavailable_item_count=%s",
                    result.received_item_count,
                    result.unique_item_count,
                    result.profile_count,
                    result.unavailable_item_count,
                )

        return 0
    except Exception:
        logger.exception("Pipeline failed")
        return 1
    finally:
        if engine is not None:
            engine.dispose()


if __name__ == "__main__":
    raise SystemExit(main())
