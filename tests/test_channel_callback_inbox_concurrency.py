from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path
from threading import Barrier
from uuid import uuid4

from sqlalchemy import create_engine, event
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import sessionmaker

from backend.services.channel_callback_inbox_service import (
    ChannelCallbackInboxService,
)
from backend.storage.models import (
    Base,
    ChannelCallbackInboxMessage,
    ChannelConnector,
)
from backend.storage.models.base import utc_now


NOW = datetime(2026, 12, 22, 8, 0, tzinfo=UTC)


def _file_factory(tmp_path: Path):
    engine = create_engine(
        f"sqlite:///{(tmp_path / 'callback-concurrency.db').as_posix()}"
    )

    @event.listens_for(engine, "connect")
    def configure(connection, _record):
        connection.execute("PRAGMA foreign_keys=ON")
        connection.execute("PRAGMA busy_timeout=5000")

    Base.metadata.create_all(engine)
    return engine, sessionmaker(bind=engine, expire_on_commit=False)


def _connector(db):
    connector = ChannelConnector(
        channel_type="wecom_app",
        enabled=True,
        bot_id=None,
        secret_target=None,
        corp_id=f"corp-{uuid4().hex}",
        agent_id=1,
        callback_key=f"key-{uuid4().hex}-" + "x" * 24,
        credential_provisioning_status="configured",
        credential_provisioning_operation_id=uuid4(),
        credential_provisioning_started_at=utc_now(),
    )
    db.add(connector)
    db.commit()
    return connector


def test_two_sessions_concurrently_claim_only_one(tmp_path):
    engine, factory = _file_factory(tmp_path)
    try:
        with factory() as seed:
            connector = _connector(seed)
            ChannelCallbackInboxService(
                seed,
                clock=lambda: NOW,
            ).record_callback(
                connector.id,
                "4001",
                "alice",
                "text",
            )
            connector_id = connector.id

        barrier = Barrier(2)

        def claim(owner):
            with factory() as db:
                barrier.wait(timeout=5)
                return ChannelCallbackInboxService(
                    db,
                    clock=lambda: NOW,
                ).claim_next(connector_id, owner=owner)

        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(claim, ["a", "b"]))
        claimed = [item for item in results if item is not None]
        assert len(claimed) == 1
        assert claimed[0].attempt_count == 1
        with factory() as verify:
            stored = verify.query(ChannelCallbackInboxMessage).one()
            assert stored.attempt_count == 1
            assert stored.status == "processing"
    finally:
        engine.dispose()


def test_two_sessions_concurrently_insert_same_message_id(tmp_path):
    engine, factory = _file_factory(tmp_path)
    try:
        with factory() as seed:
            connector_id = _connector(seed).id

        barrier = Barrier(2)

        def insert():
            with factory() as db:
                barrier.wait(timeout=5)
                return ChannelCallbackInboxService(
                    db,
                    clock=lambda: NOW,
                ).record_callback(
                    connector_id,
                    "5001",
                    "alice",
                    "same",
                ).outcome

        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = list(pool.map(lambda _: insert(), range(2)))
        assert sorted(outcomes) == ["created", "duplicate"]
        with factory() as verify:
            assert verify.query(ChannelCallbackInboxMessage).count() == 1
    finally:
        engine.dispose()


def test_expired_claim_takeover_rejects_old_token_from_new_session(tmp_path):
    engine, factory = _file_factory(tmp_path)
    try:
        with factory() as seed:
            connector = _connector(seed)
            ChannelCallbackInboxService(
                seed,
                clock=lambda: NOW,
                lease_seconds=10,
            ).record_callback(
                connector.id,
                "5101",
                "alice",
                "text",
            )
            connector_id = connector.id

        with factory() as first_db:
            first = ChannelCallbackInboxService(
                first_db,
                clock=lambda: NOW,
                lease_seconds=10,
            ).claim_next(connector_id, owner="worker-a")
            assert first is not None

        with factory() as second_db:
            second = ChannelCallbackInboxService(
                second_db,
                clock=lambda: NOW + timedelta(seconds=10),
                lease_seconds=10,
            ).claim_next(connector_id, owner="worker-b")
            assert second is not None
            assert second.attempt_count == 2
            assert second.claim_token != first.claim_token

        with factory() as old_db:
            stale = ChannelCallbackInboxService(
                old_db,
                clock=lambda: NOW + timedelta(seconds=9),
                lease_seconds=10,
            )
            assert stale.mark_completed(
                first.callback_id,
                owner=first.claim_owner,
                claim_token=first.claim_token,
            ) is False

        with factory() as verify:
            stored = verify.get(
                ChannelCallbackInboxMessage,
                first.callback_id,
            )
            assert stored.status == "processing"
            assert stored.claim_owner == "worker-b"
            assert stored.claim_token == second.claim_token
            assert stored.attempt_count == 2
    finally:
        engine.dispose()
