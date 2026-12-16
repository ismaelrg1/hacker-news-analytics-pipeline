import logging
from dataclasses import dataclass
from datetime import UTC, datetime

from sqlalchemy.orm import Session, sessionmaker

from hacker_news_pipeline.api.hacker_news_client import HackerNewsClient
from hacker_news_pipeline.db.raw_repositories import RawUpdatesResponseRepository
from hacker_news_pipeline.pipeline.hashing import calculate_payload_hash
from hacker_news_pipeline.pipeline.item_ingestion import (
    HACKER_NEWS_SOURCE_NAME,
    ItemIngestionResult,
    ingest_item,
)

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class UpdatesIngestionResult:
    raw_updates_response_id: int
    received_item_count: int
    unique_item_count: int
    profile_count: int
    unavailable_item_count: int
    item_results: tuple[ItemIngestionResult, ...]


def ingest_updates(
    *,
    client: HackerNewsClient,
    session_factory: sessionmaker[Session],
) -> UpdatesIngestionResult:
    fetched_updates = client.get_updates()

    fetched_at = datetime.now(UTC)
    payload_hash = calculate_payload_hash(fetched_updates.raw_payload)

    with session_factory.begin() as session:
        raw_repository = RawUpdatesResponseRepository(session=session)

        raw_updates_response = raw_repository.create_updates_response(
            source_name=HACKER_NEWS_SOURCE_NAME,
            response_payload=fetched_updates.raw_payload,
            payload_hash=payload_hash,
            fetched_at=fetched_at,
        )

        raw_updates_response_id = raw_updates_response.raw_updates_response_id

    unique_item_ids: list[int] = []
    seen_item_ids: set[int] = set()

    for item_id in fetched_updates.updates.item_ids:
        if item_id not in seen_item_ids:
            unique_item_ids.append(item_id)
            seen_item_ids.add(item_id)

    item_results: list[ItemIngestionResult] = []

    for item_id in unique_item_ids:
        item_result = ingest_item(
            client=client,
            session_factory=session_factory,
            item_id=item_id,
        )
        item_results.append(item_result)

    unavailable_item_count = sum(
        item_result.hn_item_version_id is None for item_result in item_results
    )

    logger.info(
        "Synchronized Hacker News updates | "
        "raw_updates_response_id=%s received_item_count=%s "
        "unique_item_count=%s profile_count=%s unavailable_item_count=%s",
        raw_updates_response_id,
        len(fetched_updates.updates.item_ids),
        len(unique_item_ids),
        len(fetched_updates.updates.profile_ids),
        unavailable_item_count,
    )

    return UpdatesIngestionResult(
        raw_updates_response_id=raw_updates_response_id,
        received_item_count=len(fetched_updates.updates.item_ids),
        unique_item_count=len(unique_item_ids),
        profile_count=len(fetched_updates.updates.profile_ids),
        unavailable_item_count=unavailable_item_count,
        item_results=tuple(item_results),
    )
