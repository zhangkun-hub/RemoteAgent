from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path
import threading
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, event, select
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import sessionmaker

from backend.services.channel_outbox_service import ChannelOutboxService
from backend.services.errors import DomainError
from backend.storage.models import (
    Base,
    ChannelConnector,
    ChannelIdentity,
    ChannelInboundMessage,
    ChannelOutboxMessage,
    User,
)


NOW = datetime(2026, 12, 20, 10, 0, tzinfo=UTC)


class Clock:
    def __init__(self):
        self.value = NOW

    def __call__(self):
        return self.value


def _sqlite_engine(path: Path, *, busy_timeout_ms: int = 5000):
    engine = create_engine(
        f"sqlite:///{path.as_posix()}",
        connect_args={"check_same_thread": False},
    )

    @event.listens_for(engine, "connect")
    def configure(connection, _record):
        cursor = connection.cursor()
        cursor.execute("PRAGMA foreign_keys=ON")
        cursor.execute(f"PRAGMA busy_timeout={busy_timeout_ms}")
        cursor.close()

    return engine


def _setup(tmp_path):
    path = tmp_path / "channel-outbox-concurrency.db"
    engine = _sqlite_engine(path)
    Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    with factory() as db:
        user = User(
            username=f"outbox-concurrency-{uuid4().hex[:8]}",
            display_name="Outbox Concurrency",
            status="active",
        )
        connector = ChannelConnector(
            channel_type="wecom",
            enabled=True,
            bot_id=f"outbox-concurrency-bot-{uuid4()}",
            secret_target=f"RemoteAgent/Channels/WeCom/{uuid4()}",
        )
        db.add_all([user, connector])
        db.flush()
        identity = ChannelIdentity(
            connector_id=connector.id,
            platform_user_id=f"outbox-platform-{uuid4().hex[:8]}",
            user_id=user.id,
        )
        db.add(identity)
        db.flush()
        inbound = ChannelInboundMessage(
            connector_id=connector.id,
            identity_id=identity.id,
            platform_message_id=f"outbox-message-{uuid4()}",
            command_status="rejected",
            result_code="invalid_command",
        )
        db.add(inbound)
        db.flush()
        outbox = ChannelOutboxMessage(
            connector_id=connector.id,
            identity_id=identity.id,
            message_kind="inbound_command_rejected",
            dedupe_key=f"inbound-response:{inbound.id}",
            source_inbound_message_id=inbound.id,
            payload_summary="fixed response",
        )
        db.add(outbox)
        db.commit()
        ids = {
            "connector_id": connector.id,
            "outbox_id": outbox.id,
        }
    return path, engine, factory, ids


def test_two_independent_sessions_claim_one_outbox(tmp_path):
    path, engine, factory, ids = _setup(tmp_path)
    try:
        barrier = threading.Barrier(2)

        def claim_once(owner):
            thread_engine = _sqlite_engine(path)
            thread_factory = sessionmaker(
                bind=thread_engine,
                expire_on_commit=False,
            )
            try:
                with thread_factory() as db:
                    barrier.wait(timeout=5)
                    try:
                        claim = ChannelOutboxService(
                            db,
                            clock=lambda: NOW,
                            lease_seconds=30,
                        ).claim_next(ids["connector_id"], owner=owner)
                        return claim
                    except DomainError as exc:
                        if exc.status_code == 409:
                            return "retryable_busy"
                        raise
            finally:
                thread_engine.dispose()

        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(claim_once, ["consumer-a", "consumer-b"]))
        claims = [item for item in results if item not in {None, "retryable_busy"}]
        assert len(claims) == 1
        with factory() as db:
            outbox = db.get(ChannelOutboxMessage, ids["outbox_id"])
            assert outbox.status == "sending"
            assert outbox.claim_token == claims[0].claim_token
            assert outbox.attempt_count == 1
            assert outbox.claim_owner in {"consumer-a", "consumer-b"}
    finally:
        engine.dispose()


def test_expired_lease_becomes_delivery_unknown_until_manual_retry(tmp_path):
    _path, engine, factory, ids = _setup(tmp_path)
    clock = Clock()
    try:
        with factory() as db:
            first = ChannelOutboxService(
                db,
                clock=clock,
                lease_seconds=30,
            ).claim_next(ids["connector_id"], owner="same-owner")
        assert first is not None

        clock.value = NOW + timedelta(seconds=31)
        with factory() as db:
            second = ChannelOutboxService(
                db,
                clock=clock,
                lease_seconds=30,
            ).claim_next(ids["connector_id"], owner="same-owner")
        assert second is None
        with factory() as db:
            unknown = db.get(ChannelOutboxMessage, ids["outbox_id"])
            assert unknown.status == "failed"
            assert unknown.last_error_code == "delivery_unknown"
            assert unknown.claim_owner is None
            assert unknown.claim_token is None
            assert unknown.attempt_count == 1

        with factory() as db:
            stale = ChannelOutboxService(db, clock=clock).mark_sent(
                first.outbox_id,
                owner=first.claim_owner,
                claim_token=first.claim_token,
                platform_request_id="stale-request",
            )
        assert stale is False

        with factory() as db:
            retry_service = ChannelOutboxService(
                db,
                clock=clock,
                lease_seconds=30,
            )
            assert retry_service.retry_delivery_unknown(ids["outbox_id"]) is True
            second = retry_service.claim_next(
                ids["connector_id"],
                owner="manual-owner",
            )
        assert second is not None
        assert second.claim_token != first.claim_token
        assert second.attempt_count == 1

        with factory() as db:
            assert ChannelOutboxService(db, clock=clock).mark_sent(
                second.outbox_id,
                owner=second.claim_owner,
                claim_token=second.claim_token,
                platform_request_id="manual-request",
            ) is True
        with factory() as db:
            stored = db.get(ChannelOutboxMessage, ids["outbox_id"])
            assert stored.status == "sent"
            assert stored.claim_owner is None
            assert stored.claim_token is None
            assert stored.platform_request_id == "manual-request"
    finally:
        engine.dispose()


def test_busy_claim_does_not_increment_attempt_or_change_status(tmp_path):
    path, engine, factory, ids = _setup(tmp_path)
    blocker = _sqlite_engine(path)
    worker = _sqlite_engine(path, busy_timeout_ms=50)
    try:
        with blocker.connect() as connection:
            connection.exec_driver_sql("BEGIN IMMEDIATE")
            try:
                with sessionmaker(bind=worker, expire_on_commit=False)() as db:
                    with pytest.raises(DomainError) as error:
                        ChannelOutboxService(db, clock=lambda: NOW).claim_next(
                            ids["connector_id"],
                            owner="busy-worker",
                        )
                    assert error.value.status_code == 409
                    cause = error.value.__cause__
                    causes = []
                    while cause is not None:
                        causes.append(cause)
                        cause = cause.__cause__
                    assert any(isinstance(item, OperationalError) for item in causes)
            finally:
                connection.rollback()

        with factory() as db:
            stored = db.get(ChannelOutboxMessage, ids["outbox_id"])
            assert stored.status == "pending"
            assert stored.attempt_count == 0
            assert stored.claim_token is None

        with factory() as db:
            claim = ChannelOutboxService(db, clock=lambda: NOW).claim_next(
                ids["connector_id"],
                owner="busy-worker",
            )
            assert claim is not None
            assert claim.attempt_count == 1
    finally:
        worker.dispose()
        blocker.dispose()
        engine.dispose()
