from unittest.mock import Mock, call

import pytest
from sqlalchemy import delete, select
from sqlalchemy.engine import Engine

from hacker_news_pipeline.api.hacker_news_client import (
    HackerNewsClient,
    HackerNewsItemFetch,
    HackerNewsUpdatesFetch,
)
from hacker_news_pipeline.api.schemas import (
    HackerNewsItemResponse,
    HackerNewsUpdatesResponse,
)
from hacker_news_pipeline.db.orm_models import (
    RawItemResponse,
    RawUpdatesResponse,
    StagingItemVersion,
)
from hacker_news_pipeline.db.session import create_session_factory
from hacker_news_pipeline.pipeline.hashing import calculate_payload_hash
from hacker_news_pipeline.pipeline.updates_ingestion import ingest_updates

pytestmark = pytest.mark.integration


def test_ingest_updates_persists_raw_response_and_ingests_unique_items(
    engine: Engine,
) -> None:
    updates_payload: dict[str, object] = {
        "items": [101, 202, 101],
        "profiles": ["alice"],
    }

    first_item_payload: dict[str, object] = {
        "id": 101,
        "type": "story",
        "by": "alice",
        "time": 1768435200,
        "title": "First test story",
        "score": 10,
        "descendants": 2,
    }

    second_item_payload: dict[str, object] = {
        "id": 202,
        "type": "story",
        "by": "bob",
        "time": 1768435300,
        "title": "Second test story",
        "score": 20,
        "descendants": 4,
    }

    client = Mock(spec=HackerNewsClient)
    client.get_updates.return_value = HackerNewsUpdatesFetch(
        raw_payload=updates_payload,
        updates=HackerNewsUpdatesResponse.model_validate(updates_payload),
    )
    client.get_item.side_effect = [
        HackerNewsItemFetch(
            raw_payload=first_item_payload,
            item=HackerNewsItemResponse.model_validate(first_item_payload),
        ),
        HackerNewsItemFetch(
            raw_payload=second_item_payload,
            item=HackerNewsItemResponse.model_validate(second_item_payload),
        ),
    ]

    session_factory = create_session_factory(engine)

    raw_updates_response_id: int | None = None
    raw_item_response_ids: list[int] = []

    try:
        result = ingest_updates(
            client=client,
            session_factory=session_factory,
        )

        raw_updates_response_id = result.raw_updates_response_id
        raw_item_response_ids = [
            item_result.raw_item_response_id
            for item_result in result.item_results
        ]

        assert result.raw_updates_response_id is not None
        assert result.received_item_count == 3
        assert result.unique_item_count == 2
        assert result.profile_count == 1
        assert result.unavailable_item_count == 0
        assert [item_result.item_id for item_result in result.item_results] == [
            101,
            202,
        ]

        client.get_updates.assert_called_once_with()
        assert client.get_item.call_args_list == [
            call(item_id=101),
            call(item_id=202),
        ]

        with session_factory() as session:
            raw_updates_response = session.get(
                RawUpdatesResponse,
                raw_updates_response_id,
            )

            assert raw_updates_response is not None
            assert raw_updates_response.response_payload == updates_payload
            assert (
                raw_updates_response.payload_hash
                == calculate_payload_hash(updates_payload)
            )

            raw_items_statement = select(RawItemResponse).where(
                RawItemResponse.raw_item_response_id.in_(raw_item_response_ids)
            )

            raw_item_responses = session.scalars(raw_items_statement).all()

            assert len(raw_item_responses) == 2
            assert {response.item_id for response in raw_item_responses} == {
                101,
                202,
            }

            staging_statement = select(StagingItemVersion).where(
                StagingItemVersion.first_raw_response_id.in_(raw_item_response_ids)
            )

            staging_item_versions = session.scalars(staging_statement).all()

            assert len(staging_item_versions) == 2
            assert {version.item_id for version in staging_item_versions} == {
                101,
                202,
            }

    finally:
        with session_factory.begin() as session:
            if raw_item_response_ids:
                session.execute(
                    delete(StagingItemVersion).where(
                        StagingItemVersion.first_raw_response_id.in_(
                            raw_item_response_ids
                        )
                    )
                )

                session.execute(
                    delete(RawItemResponse).where(
                        RawItemResponse.raw_item_response_id.in_(
                            raw_item_response_ids
                        )
                    )
                )

            if raw_updates_response_id is not None:
                session.execute(
                    delete(RawUpdatesResponse).where(
                        RawUpdatesResponse.raw_updates_response_id
                        == raw_updates_response_id
                    )
                )


def test_ingest_updates_counts_unavailable_items_and_continues(
    engine: Engine,
) -> None:
    updates_payload: dict[str, object] = {
        "items": [101, 202],
        "profiles": [],
    }

    available_item_payload: dict[str, object] = {
        "id": 101,
        "type": "story",
        "by": "alice",
        "time": 1768435200,
        "title": "Available story",
        "score": 10,
        "descendants": 2,
    }

    client = Mock(spec=HackerNewsClient)
    client.get_updates.return_value = HackerNewsUpdatesFetch(
        raw_payload=updates_payload,
        updates=HackerNewsUpdatesResponse.model_validate(updates_payload),
    )
    client.get_item.side_effect = [
        HackerNewsItemFetch(
            raw_payload=available_item_payload,
            item=HackerNewsItemResponse.model_validate(available_item_payload),
        ),
        HackerNewsItemFetch(
            raw_payload=None,
            item=None,
        ),
    ]

    session_factory = create_session_factory(engine)

    raw_updates_response_id: int | None = None
    raw_item_response_ids: list[int] = []

    try:
        result = ingest_updates(
            client=client,
            session_factory=session_factory,
        )

        raw_updates_response_id = result.raw_updates_response_id
        raw_item_response_ids = [
            item_result.raw_item_response_id
            for item_result in result.item_results
        ]

        assert result.received_item_count == 2
        assert result.unique_item_count == 2
        assert result.profile_count == 0
        assert result.unavailable_item_count == 1
        assert [item_result.item_id for item_result in result.item_results] == [
            101,
            202,
        ]

        client.get_updates.assert_called_once_with()
        assert client.get_item.call_args_list == [
            call(item_id=101),
            call(item_id=202),
        ]

        with session_factory() as session:
            raw_items_statement = select(RawItemResponse).where(
                RawItemResponse.raw_item_response_id.in_(raw_item_response_ids)
            )

            raw_item_responses = session.scalars(raw_items_statement).all()

            assert len(raw_item_responses) == 2
            assert {response.item_id for response in raw_item_responses} == {
                101,
                202,
            }

            staging_statement = select(StagingItemVersion).where(
                StagingItemVersion.first_raw_response_id.in_(raw_item_response_ids)
            )

            staging_item_versions = session.scalars(staging_statement).all()

            assert len(staging_item_versions) == 1
            assert staging_item_versions[0].item_id == 101

    finally:
        with session_factory.begin() as session:
            if raw_item_response_ids:
                session.execute(
                    delete(StagingItemVersion).where(
                        StagingItemVersion.first_raw_response_id.in_(
                            raw_item_response_ids
                        )
                    )
                )

                session.execute(
                    delete(RawItemResponse).where(
                        RawItemResponse.raw_item_response_id.in_(
                            raw_item_response_ids
                        )
                    )
                )

            if raw_updates_response_id is not None:
                session.execute(
                    delete(RawUpdatesResponse).where(
                        RawUpdatesResponse.raw_updates_response_id
                        == raw_updates_response_id
                    )
                )


def test_ingest_updates_persists_empty_response_without_fetching_items(
    engine: Engine,
) -> None:
    updates_payload: dict[str, object] = {
        "items": [],
        "profiles": [],
    }

    client = Mock(spec=HackerNewsClient)
    client.get_updates.return_value = HackerNewsUpdatesFetch(
        raw_payload=updates_payload,
        updates=HackerNewsUpdatesResponse.model_validate(updates_payload),
    )

    session_factory = create_session_factory(engine)

    raw_updates_response_id: int | None = None

    try:
        result = ingest_updates(
            client=client,
            session_factory=session_factory,
        )

        raw_updates_response_id = result.raw_updates_response_id

        assert result.received_item_count == 0
        assert result.unique_item_count == 0
        assert result.profile_count == 0
        assert result.unavailable_item_count == 0
        assert result.item_results == ()

        client.get_updates.assert_called_once_with()
        client.get_item.assert_not_called()

        with session_factory() as session:
            raw_updates_response = session.get(
                RawUpdatesResponse,
                raw_updates_response_id,
            )

            assert raw_updates_response is not None
            assert raw_updates_response.response_payload == updates_payload
            assert (
                raw_updates_response.payload_hash
                == calculate_payload_hash(updates_payload)
            )

    finally:
        if raw_updates_response_id is not None:
            with session_factory.begin() as session:
                session.execute(
                    delete(RawUpdatesResponse).where(
                        RawUpdatesResponse.raw_updates_response_id
                        == raw_updates_response_id
                    )
                )