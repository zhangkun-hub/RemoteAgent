from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from backend.services.channel_callback_inbox_service import (
    ChannelCallbackInboxService,
)
from backend.services.errors import DomainError
from backend.storage.models import (
    ChannelCallbackInboxMessage,
    ChannelConnector,
    ChannelInboundMessage,
)
from backend.storage.models.base import utc_now


NOW = datetime(2026, 12, 22, 8, 0, tzinfo=UTC)


class MutableClock:
    def __init__(self):
        self.value = NOW

    def __call__(self):
        return self.value


def _connector(
    db,
    *,
    enabled=True,
    suffix=None,
):
    value = suffix or uuid4().hex[:12]
    connector = ChannelConnector(
        channel_type="wecom_app",
        enabled=enabled,
        bot_id=None,
        secret_target=None,
        corp_id=f"corp-{value}",
        agent_id=int(value[:6], 16) + 1,
        callback_key=f"key-{value}-" + "x" * 32,
        credential_provisioning_status="configured",
        credential_provisioning_operation_id=uuid4(),
        credential_provisioning_started_at=utc_now(),
    )
    db.add(connector)
    db.commit()
    return connector


@pytest.mark.parametrize(
    ("message_id", "accepted"),
    [
        ("1", True),
        (str((1 << 63) - 1), True),
        ("0", False),
        ("-1", False),
        ("+1", False),
        ("01", False),
        (" 1", False),
        ("1 ", False),
        ("abc", False),
        (str(1 << 63), False),
    ],
)
def test_callback_message_id_contract(db, message_id, accepted):
    connector = _connector(db)
    service = ChannelCallbackInboxService(db, clock=lambda: NOW)
    if accepted:
        result = service.record_callback(
            connector.id,
            message_id,
            "wecom-user",
            "ordinary text",
        )
        assert result.outcome == "created"
    else:
        with pytest.raises(DomainError) as error:
            service.record_callback(
                connector.id,
                message_id,
                "wecom-user",
                "ordinary text",
            )
        assert error.value.detail == "invalid_platform_message_id"
        assert db.scalar(select(ChannelCallbackInboxMessage)) is None


def test_callback_inbox_duplicate_conflict_and_connector_scope(db):
    first = _connector(db)
    second = _connector(db)
    service = ChannelCallbackInboxService(db, clock=lambda: NOW)
    created = service.record_callback(
        first.id,
        "1001",
        "alice",
        "hello",
    )
    duplicate = service.record_callback(
        first.id,
        "1001",
        "alice",
        "hello",
    )
    assert created.outcome == "created"
    assert duplicate.outcome == "duplicate"
    assert duplicate.callback_id == created.callback_id

    with pytest.raises(DomainError) as conflict:
        service.record_callback(
            first.id,
            "1001",
            "alice",
            "different content",
        )
    assert conflict.value.status_code == 409
    assert conflict.value.detail == "callback_message_conflict"

    other_connector = service.record_callback(
        second.id,
        "1001",
        "alice",
        "hello",
    )
    assert other_connector.outcome == "created"
    assert db.scalar(
        select(ChannelCallbackInboxMessage).where(
            ChannelCallbackInboxMessage.connector_id == first.id
        )
    ).text_content == "hello"


def test_callback_inbox_does_not_create_command_or_task_models(db):
    connector = _connector(db)
    service = ChannelCallbackInboxService(db, clock=lambda: NOW)
    result = service.record_callback(
        connector.id,
        "1101",
        "alice",
        "ordinary chat text",
    )
    assert result.status == "received"
    assert db.scalar(select(ChannelInboundMessage)) is None


def test_callback_inbox_claim_attempt_lease_cas_and_terminals(db):
    connector = _connector(db)
    service = ChannelCallbackInboxService(
        db,
        clock=lambda: NOW,
        lease_seconds=10,
        max_attempts=2,
        retry_base_seconds=5,
        retry_max_seconds=30,
    )
    service.record_callback(
        connector.id,
        "2001",
        "alice",
        "/run not-a-task",
    )
    first = service.claim_next(connector.id, owner="worker-a")
    assert first is not None
    assert first.attempt_count == 1
    assert first.lease_expires_at == NOW + timedelta(seconds=10)
    assert service.claim_next(connector.id, owner="worker-b") is None

    clock = MutableClock()
    reclaiming = ChannelCallbackInboxService(
        db,
        clock=clock,
        lease_seconds=10,
        max_attempts=2,
    )
    clock.value = NOW + timedelta(seconds=11)
    second = reclaiming.claim_next(connector.id, owner="worker-b")
    assert second is not None
    assert second.attempt_count == 2
    assert second.claim_token != first.claim_token
    assert reclaiming.mark_completed(
        first.callback_id,
        owner=first.claim_owner,
        claim_token=first.claim_token,
    ) is False
    assert reclaiming.mark_rejected(
        second.callback_id,
        owner=second.claim_owner,
        claim_token=second.claim_token,
        result_code="unsupported_command",
    ) is True
    assert reclaiming.claim_next(connector.id, owner="worker-c") is None
    db.expire_all()
    stored = db.get(ChannelCallbackInboxMessage, first.callback_id)
    assert stored.status == "rejected"
    assert stored.attempt_count == 2
    assert stored.completed_at == clock.value


def test_callback_inbox_retry_exhaustion_and_fk_restrict(db):
    connector = _connector(db)
    connector_id = connector.id
    clock = MutableClock()
    service = ChannelCallbackInboxService(
        db,
        clock=clock,
        max_attempts=1,
        retry_base_seconds=5,
        retry_max_seconds=30,
    )
    recorded = service.record_callback(
        connector.id,
        "3001",
        "alice",
        "not a command",
    )
    claim = service.claim_next(connector.id, owner="worker")
    assert claim is not None
    assert service.mark_failed(
        claim.callback_id,
        owner=claim.claim_owner,
        claim_token=claim.claim_token,
        error_code="temporary_processing_error",
        retryable=True,
    ) is True
    db.expire_all()
    stored = db.get(
        ChannelCallbackInboxMessage,
        recorded.callback_id,
    )
    assert stored.status == "failed"
    assert stored.result_code == "retry_attempts_exhausted"
    db.rollback()
    assert service.claim_next(connector_id, owner="worker-2") is None
    connector = db.get(ChannelConnector, connector_id)

    with pytest.raises(IntegrityError):
        db.delete(connector)
        db.commit()
    db.rollback()


@pytest.mark.parametrize(
    ("final_time", "expected"),
    [
        (NOW + timedelta(seconds=10), False),
        (NOW + timedelta(seconds=10, microseconds=1), False),
        (NOW + timedelta(seconds=9, microseconds=999999), True),
    ],
)
def test_callback_mark_lease_boundary_is_stale_without_runtime_error(
    db,
    final_time,
    expected,
):
    connector = _connector(db)
    recording = ChannelCallbackInboxService(
        db,
        clock=lambda: NOW,
        lease_seconds=10,
    )
    recording.record_callback(
        connector.id,
        "3101",
        "alice",
        "text",
    )
    claim = recording.claim_next(connector.id, owner="worker")
    assert claim is not None
    times = iter(
        [
            claim.lease_expires_at - timedelta(microseconds=1),
            final_time,
        ]
    )
    marking = ChannelCallbackInboxService(
        db,
        clock=lambda: next(times),
        lease_seconds=10,
    )

    assert marking.mark_completed(
        claim.callback_id,
        owner=claim.claim_owner,
        claim_token=claim.claim_token,
    ) is expected
    db.expire_all()
    stored = db.get(ChannelCallbackInboxMessage, claim.callback_id)
    assert stored.status == ("completed" if expected else "processing")
    assert stored.attempt_count == 1
