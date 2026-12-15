from datetime import UTC, datetime

import pytest
from sqlalchemy.orm import Session

from hacker_news_pipeline.db.orm_models import RawUpdatesResponse
from hacker_news_pipeline.db.raw_repositories import RawUpdatesResponseRepository

pytestmark = pytest.mark.integration


def test_create_updates_response_persists_raw_response(
    db_session: Session,
) -> None:
    repository = RawUpdatesResponseRepository(db_session)

    response_payload = {
        "items": [101, 202],
        "profiles": ["alice"],
    }

    payload_hash = "a" * 64

    fetched_at = datetime(2026, 1, 15, tzinfo=UTC)

    updates_response = repository.create_updates_response(
        source_name="hacker_news",
        response_payload=response_payload,
        payload_hash=payload_hash,
        fetched_at=fetched_at,
    )

    # 1. Verify the returned object.
    assert updates_response.raw_updates_response_id is not None

    assert updates_response.source_name == "hacker_news"
    assert updates_response.response_payload == response_payload
    assert updates_response.payload_hash == payload_hash

    raw_updates_response_id = updates_response.raw_updates_response_id

    # 2. Expire the session cache.
    db_session.expire_all()

    # 3. Retrieve the record from PostgreSQL.
    persisted_updates_response = db_session.get(
        RawUpdatesResponse,
        raw_updates_response_id,
    )

    # 4. Verify that the record actually exists.
    assert persisted_updates_response is not None
    assert persisted_updates_response.raw_updates_response_id == raw_updates_response_id
    assert persisted_updates_response.source_name == "hacker_news"
    assert persisted_updates_response.payload_hash == payload_hash
    assert persisted_updates_response.fetched_at == fetched_at
    assert persisted_updates_response.response_payload == response_payload
