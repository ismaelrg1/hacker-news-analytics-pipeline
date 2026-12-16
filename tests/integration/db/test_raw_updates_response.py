from datetime import UTC, datetime

import pytest
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from hacker_news_pipeline.db.orm_models import RawUpdatesResponse

pytestmark = pytest.mark.integration


def test_raw_updates_response_presists_and_can_be_retrieved(
    db_session: Session,
) -> None:
    response_payload: dict[str, object] = {
        "items": [101, 202],
        "profiles": ["alice"],
    }
    fetched_at = datetime(2026, 1, 15, tzinfo=UTC)

    raw_updates_response = RawUpdatesResponse(
        source_name="hacker_news",
        response_payload=response_payload,
        payload_hash="a" * 64,
        fetched_at=fetched_at,
    )

    db_session.add(raw_updates_response)
    db_session.flush()

    assert raw_updates_response.raw_updates_response_id is not None

    raw_updates_response_id = raw_updates_response.raw_updates_response_id

    db_session.expire_all()

    result = db_session.get(
        RawUpdatesResponse,
        raw_updates_response_id,
    )

    assert result is not None
    assert result.raw_updates_response_id == raw_updates_response_id
    assert result.source_name == "hacker_news"
    assert result.response_payload == response_payload
    assert result.payload_hash == "a" * 64
    assert result.fetched_at == fetched_at


@pytest.mark.parametrize(
    "invalid_payload_hash",
    [
        "abc",
        "g" * 64,
        "A" * 64,
        "a" * 63,
    ],
)
def test_raw_updates_response_rejects_invalid_payload_hash(
    db_session: Session,
    invalid_payload_hash: str,
) -> None:
    raw_updates_response = RawUpdatesResponse(
        source_name="hacker_news",
        response_payload={
            "items": [101],
            "profiles": [],
        },
        payload_hash=invalid_payload_hash,
        fetched_at=datetime(2026, 1, 15, tzinfo=UTC),
    )

    db_session.add(raw_updates_response)

    with pytest.raises(
        IntegrityError,
        match="chk_hn_updates_responses_payload_hash_format",
    ):
        db_session.flush()

    db_session.rollback()


def test_raw_updates_response_allows_repeated_observations(
    db_session: Session,
) -> None:
    response_payload: dict[str, object] = {
        "items": [101, 202],
        "profiles": [
            "alice",
        ],
    }

    first_fetched_at = datetime(2026, 1, 15, tzinfo=UTC)
    second_fetched_at = datetime(2026, 1, 16, tzinfo=UTC)

    first_response = RawUpdatesResponse(
        source_name="hacker_news",
        response_payload=response_payload,
        payload_hash="a" * 64,
        fetched_at=first_fetched_at,
    )

    second_response = RawUpdatesResponse(
        source_name="hacker_news",
        response_payload=response_payload,
        payload_hash="a" * 64,
        fetched_at=second_fetched_at,
    )

    db_session.add_all([first_response, second_response])
    db_session.flush()

    assert first_response.raw_updates_response_id is not None
    assert second_response.raw_updates_response_id is not None
    assert (
        first_response.raw_updates_response_id
        != second_response.raw_updates_response_id
    )

    db_session.expire_all()

    statement = (
        select(RawUpdatesResponse)
        .where(
            RawUpdatesResponse.payload_hash == "a" * 64,
        )
        .order_by(RawUpdatesResponse.fetched_at)
    )

    persisted_responses = db_session.scalars(statement).all()

    assert len(persisted_responses) == 2
    assert persisted_responses[0].response_payload == response_payload
    assert persisted_responses[1].response_payload == response_payload
    assert persisted_responses[0].payload_hash == persisted_responses[1].payload_hash
    assert persisted_responses[0].fetched_at == first_fetched_at
    assert persisted_responses[1].fetched_at == second_fetched_at
