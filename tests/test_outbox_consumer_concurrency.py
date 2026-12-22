import asyncio
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, event
from sqlalchemy.orm import sessionmaker

from backend.channels.outbox_consumer import ChannelOutboxConsumer
from backend.channels.transport import SendReceipt
from backend.storage.models import (
    Base,
    ChannelConnector,
    ChannelIdentity,
    ChannelInboundMessage,
    ChannelOutboxMessage,
    User,
)


NOW = datetime(2026, 12, 20, 14, 0, tzinfo=UTC)


class Clock:
    def __init__(self):
        self.value = NOW

    def __call__(self):
        return self.value


class GatedSender:
    def __init__(self, request_id, entered=None, release=None):
        self.request_id = request_id
        self.entered = entered
        self.release = release
        self.calls = []

    @property
    def is_connected(self):
        return True

    @property
    def requires_reset(self):
        return False

    async def send_markdown(self, userid, safe_text):
        self.calls.append((userid, safe_text))
        if self.entered is not None:
            self.entered.set()
        if self.release is not None:
            await self.release.wait()
        return SendReceipt(success=True, platform_request_id=self.request_id)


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
    path = tmp_path / "consumer-concurrency.db"
    engine = _sqlite_engine(path)
    Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    with factory() as db:
        user = User(
            username=f"consumer-concurrency-{uuid4().hex[:8]}",
            display_name="Consumer Concurrency",
            status="active",
        )
        connector = ChannelConnector(
            channel_type="wecom",
            enabled=True,
            bot_id=f"consumer-concurrency-bot-{uuid4()}",
            secret_target=f"RemoteAgent/Channels/WeCom/{uuid4()}",
        )
        db.add_all([user, connector])
        db.flush()
        identity = ChannelIdentity(
            connector_id=connector.id,
            platform_user_id=f"consumer-platform-{uuid4().hex[:8]}",
            user_id=user.id,
        )
        db.add(identity)
        db.flush()
        inbound = ChannelInboundMessage(
            connector_id=connector.id,
            identity_id=identity.id,
            platform_message_id=f"consumer-message-{uuid4()}",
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
            payload_summary="无法处理该命令。",
        )
        db.add(outbox)
        db.commit()
        ids = {
            "connector_id": connector.id,
            "outbox_id": outbox.id,
            "platform_user_id": identity.platform_user_id,
        }
    return path, engine, factory, ids


def test_two_consumers_compete_and_only_one_sends(tmp_path):
    _path, engine, factory, ids = _setup(tmp_path)
    try:
        entered = asyncio.Event()
        release = asyncio.Event()
        first_sender = GatedSender("first", entered, release)
        second_sender = GatedSender("second")
        first = ChannelOutboxConsumer(
            factory,
            first_sender,
            connector_id=ids["connector_id"],
            claim_owner="consumer-a",
            clock=lambda: NOW,
        )
        second = ChannelOutboxConsumer(
            factory,
            second_sender,
            connector_id=ids["connector_id"],
            claim_owner="consumer-b",
            clock=lambda: NOW,
        )

        async def scenario():
            first_task = asyncio.create_task(first.run_once())
            await entered.wait()
            second_result = await second.run_once()
            release.set()
            first_result = await first_task
            return first_result, second_result

        first_result, second_result = asyncio.run(scenario())
        assert first_result.outcome == "sent"
        assert second_result.outcome == "idle"
        assert len(first_sender.calls) == 1
        assert second_sender.calls == []
        with factory() as db:
            outbox = db.get(ChannelOutboxMessage, ids["outbox_id"])
            assert outbox.status == "sent"
            assert outbox.platform_request_id == "first"
            assert outbox.attempt_count == 1
    finally:
        engine.dispose()


def test_expired_lease_marks_delivery_unknown_without_automatic_takeover(
    tmp_path,
):
    _path, engine, factory, ids = _setup(tmp_path)
    clock = Clock()
    try:
        entered = asyncio.Event()
        release = asyncio.Event()
        old_sender = GatedSender("old-request", entered, release)
        new_sender = GatedSender("new-request")
        old_consumer = ChannelOutboxConsumer(
            factory,
            old_sender,
            connector_id=ids["connector_id"],
            claim_owner="same-owner",
            clock=clock,
            lease_seconds=30,
        )
        new_consumer = ChannelOutboxConsumer(
            factory,
            new_sender,
            connector_id=ids["connector_id"],
            claim_owner="same-owner",
            clock=clock,
            lease_seconds=30,
        )

        async def scenario():
            old_task = asyncio.create_task(old_consumer.run_once())
            await entered.wait()
            clock.value = NOW + timedelta(seconds=31)
            new_result = await new_consumer.run_once()
            release.set()
            old_result = await old_task
            return old_result, new_result

        old_result, new_result = asyncio.run(scenario())
        assert new_result.outcome == "idle"
        assert old_result.outcome == "stale_claim"
        assert len(old_sender.calls) == 1
        assert new_sender.calls == []
        with factory() as db:
            outbox = db.get(ChannelOutboxMessage, ids["outbox_id"])
            assert outbox.status == "failed"
            assert outbox.last_error_code == "delivery_unknown"
            assert outbox.platform_request_id is None
            assert outbox.attempt_count == 1
            assert outbox.claim_owner is None
            assert outbox.claim_token is None
    finally:
        engine.dispose()


def test_database_write_succeeds_while_network_send_is_waiting(tmp_path):
    path, engine, factory, ids = _setup(tmp_path)
    sender_engine = _sqlite_engine(path, busy_timeout_ms=50)
    try:
        entered = asyncio.Event()
        release = asyncio.Event()
        sender = GatedSender("request", entered, release)
        consumer = ChannelOutboxConsumer(
            factory,
            sender,
            connector_id=ids["connector_id"],
            claim_owner="network-wait",
            clock=lambda: NOW,
        )

        async def scenario():
            task = asyncio.create_task(consumer.run_once())
            await entered.wait()
            with sessionmaker(
                bind=sender_engine,
                expire_on_commit=False,
            )() as db:
                db.add(
                    User(
                        username=f"concurrent-write-{uuid4().hex}",
                        display_name="Concurrent Write",
                        status="active",
                    )
                )
                db.commit()
            release.set()
            return await task

        result = asyncio.run(scenario())
        assert result.outcome == "sent"
        assert len(sender.calls) == 1
        with factory() as db:
            assert db.get(ChannelOutboxMessage, ids["outbox_id"]).status == "sent"
            assert (
                db.query(User)
                .filter(User.username.like("concurrent-write-%"))
                .count()
                == 1
            )
    finally:
        sender_engine.dispose()
        engine.dispose()
