"""Durable callback inbox and lease-based processing contract."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta
import math
import re
from typing import Literal
from uuid import UUID, uuid4

from sqlalchemy import and_, or_, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from backend.services.db import transaction
from backend.services.errors import DomainError
from backend.storage.models import (
    ChannelCallbackInboxMessage,
    ChannelConnector,
)
from backend.storage.models.base import utc_now


_PLATFORM_MESSAGE_ID = re.compile(r"[1-9][0-9]{0,18}\Z")
_PLATFORM_USER_ID = re.compile(r"[A-Za-z0-9_.@-]{1,255}\Z")
_OWNER = re.compile(r"[^\x00-\x1f]{1,128}\Z")
_RESULT_CODE = re.compile(r"[a-z0-9_]{1,80}\Z")
_MAX_PLATFORM_MESSAGE_ID = (1 << 63) - 1
_MAX_TEXT_BYTES = 64 * 1024

RETRYABLE_CALLBACK_ERROR_CODES = frozenset(
    {
        "database_busy",
        "temporary_processing_error",
        "worker_unavailable",
    }
)
PERMANENT_CALLBACK_ERROR_CODES = frozenset(
    {
        "identity_unavailable",
        "invalid_callback_payload",
        "invalid_command",
        "task_creation_failed",
        "unsupported_command",
    }
)
CALLBACK_COMPLETED_RESULT_CODES = frozenset(
    {
        "already_linked",
        "task_created",
    }
)
CALLBACK_REJECTED_RESULT_CODES = frozenset(
    {
        "identity_unavailable",
        "invalid_command",
        "unsupported_command",
    }
)


@dataclass(frozen=True)
class CallbackInboxRecordResult:
    outcome: Literal["created", "duplicate"]
    callback_id: UUID
    status: str
    result_code: str | None = None


@dataclass(frozen=True)
class CallbackInboxClaim:
    callback_id: UUID
    connector_id: UUID
    platform_message_id: str
    platform_user_id: str
    text_content: str
    claim_owner: str
    claim_token: UUID
    attempt_count: int
    lease_expires_at: datetime


@dataclass(frozen=True)
class WeComAppCallbackTarget:
    connector_id: UUID
    enabled: bool
    credential_provisioning_status: str
    corp_id: str
    agent_id: int


def _validate_platform_message_id(value: object) -> str:
    if (
        not isinstance(value, str)
        or _PLATFORM_MESSAGE_ID.fullmatch(value) is None
        or int(value) > _MAX_PLATFORM_MESSAGE_ID
    ):
        raise DomainError(422, "invalid_platform_message_id")
    return value


def _validate_platform_user_id(value: object) -> str:
    if (
        not isinstance(value, str)
        or _PLATFORM_USER_ID.fullmatch(value) is None
    ):
        raise DomainError(422, "invalid_platform_user_id")
    return value


def _validate_text(value: object) -> str:
    if (
        not isinstance(value, str)
        or not value
        or "\x00" in value
    ):
        raise DomainError(422, "invalid_callback_text")
    try:
        encoded = value.encode("utf-8")
    except UnicodeEncodeError:
        raise DomainError(422, "invalid_callback_text") from None
    if len(encoded) > _MAX_TEXT_BYTES:
        raise DomainError(422, "callback_text_too_large")
    return value


def _validate_owner(owner: str) -> str:
    if not isinstance(owner, str) or _OWNER.fullmatch(owner) is None:
        raise ValueError("Invalid callback claim owner")
    return owner


def _validate_result_code(value: str | None) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str) or _RESULT_CODE.fullmatch(value) is None:
        raise ValueError("Invalid callback result code")
    return value


def _validate_completed_result_code(
    value: str | None,
) -> str | None:
    value = _validate_result_code(value)
    if value is not None and value not in CALLBACK_COMPLETED_RESULT_CODES:
        raise ValueError("Invalid completed callback result code")
    return value


def _validate_positive_parameters(
    *,
    lease_seconds: int,
    max_attempts: int,
    retry_base_seconds: int,
    retry_max_seconds: int,
) -> None:
    if (
        isinstance(lease_seconds, bool)
        or not isinstance(lease_seconds, int)
        or not 1 <= lease_seconds <= 3600
        or isinstance(max_attempts, bool)
        or not isinstance(max_attempts, int)
        or not 1 <= max_attempts <= 100
    ):
        raise ValueError("Invalid callback inbox lease or attempt bound")
    if (
        isinstance(retry_base_seconds, bool)
        or isinstance(retry_max_seconds, bool)
        or not isinstance(retry_base_seconds, int)
        or not isinstance(retry_max_seconds, int)
        or retry_base_seconds <= 0
        or retry_max_seconds < retry_base_seconds
        or retry_max_seconds > 86_400
    ):
        raise ValueError("Invalid callback inbox retry delays")


class ChannelCallbackInboxService:
    def __init__(
        self,
        db: Session,
        *,
        clock: Callable[[], datetime] = utc_now,
        lease_seconds: int = 30,
        max_attempts: int = 5,
        retry_base_seconds: int = 30,
        retry_max_seconds: int = 3600,
    ) -> None:
        _validate_positive_parameters(
            lease_seconds=lease_seconds,
            max_attempts=max_attempts,
            retry_base_seconds=retry_base_seconds,
            retry_max_seconds=retry_max_seconds,
        )
        self.db = db
        self._clock = clock
        self.lease_seconds = lease_seconds
        self.max_attempts = max_attempts
        self.retry_base_seconds = retry_base_seconds
        self.retry_max_seconds = retry_max_seconds

    def _now(self) -> datetime:
        value = self._clock()
        if not isinstance(value, datetime) or value.tzinfo is None:
            raise ValueError("Callback inbox clock must return a timezone-aware datetime")
        return value

    @staticmethod
    def _authorize_connector(
        db: Session,
        connector_id: UUID,
    ) -> ChannelConnector:
        if not isinstance(connector_id, UUID):
            raise DomainError(422, "invalid_connector_id")
        connector = db.get(ChannelConnector, connector_id)
        if connector is None or connector.channel_type != "wecom_app":
            raise DomainError(404, "wecom_app_connector_not_found")
        if not connector.enabled:
            raise DomainError(403, "wecom_app_connector_disabled")
        return connector

    @staticmethod
    def _matches_existing(
        existing: ChannelCallbackInboxMessage,
        *,
        platform_user_id: str,
        platform_conversation_id: str | None,
        conversation_type: str,
        message_type: str,
        text_content: str,
    ) -> bool:
        return (
            existing.platform_user_id == platform_user_id
            and existing.platform_conversation_id
            == platform_conversation_id
            and existing.conversation_type == conversation_type
            and existing.message_type == message_type
            and existing.text_content == text_content
        )

    def record_callback(
        self,
        connector_id: UUID,
        platform_message_id: str,
        platform_user_id: str,
        text_content: str,
        *,
        platform_conversation_id: str | None = None,
        conversation_type: str = "direct",
        message_type: str = "text",
    ) -> CallbackInboxRecordResult:
        platform_message_id = _validate_platform_message_id(
            platform_message_id
        )
        platform_user_id = _validate_platform_user_id(platform_user_id)
        text_content = _validate_text(text_content)
        if platform_conversation_id is not None:
            raise DomainError(422, "unsupported_platform_conversation")
        if conversation_type != "direct" or message_type != "text":
            raise DomainError(422, "unsupported_callback_message_type")
        try:
            with transaction(self.db):
                connector = self._authorize_connector(
                    self.db,
                    connector_id,
                )
                record = ChannelCallbackInboxMessage(
                    connector_id=connector.id,
                    platform_message_id=platform_message_id,
                    platform_user_id=platform_user_id,
                    platform_conversation_id=None,
                    conversation_type="direct",
                    message_type="text",
                    text_content=text_content,
                    received_at=self._now(),
                    status="received",
                    attempt_count=0,
                )
                self.db.add(record)
                self.db.flush()
        except IntegrityError:
            existing = self.db.scalar(
                select(ChannelCallbackInboxMessage)
                .where(
                    ChannelCallbackInboxMessage.connector_id
                    == connector_id,
                    ChannelCallbackInboxMessage.platform_message_id
                    == platform_message_id,
                )
                .execution_options(populate_existing=True)
            )
            if existing is None:
                raise
            if not self._matches_existing(
                existing,
                platform_user_id=platform_user_id,
                platform_conversation_id=None,
                conversation_type="direct",
                message_type="text",
                text_content=text_content,
            ):
                raise DomainError(
                    409,
                    "callback_message_conflict",
                ) from None
            return CallbackInboxRecordResult(
                outcome="duplicate",
                callback_id=existing.id,
                status=existing.status,
                result_code=existing.result_code,
            )
        return CallbackInboxRecordResult(
            outcome="created",
            callback_id=record.id,
            status=record.status,
        )

    def resolve_callback_key(
        self,
        callback_key: str,
    ) -> WeComAppCallbackTarget | None:
        if not isinstance(callback_key, str) or not callback_key:
            return None
        connector = self.db.scalar(
            select(ChannelConnector).where(
                ChannelConnector.channel_type == "wecom_app",
                ChannelConnector.callback_key == callback_key,
            )
        )
        if (
            connector is None
            or connector.corp_id is None
            or connector.agent_id is None
            or connector.credential_provisioning_status is None
        ):
            return None
        return WeComAppCallbackTarget(
            connector_id=connector.id,
            enabled=connector.enabled,
            credential_provisioning_status=(
                connector.credential_provisioning_status
            ),
            corp_id=connector.corp_id,
            agent_id=connector.agent_id,
        )

    def _claimable(
        self,
        now: datetime,
    ):
        return or_(
            ChannelCallbackInboxMessage.status == "received",
            and_(
                ChannelCallbackInboxMessage.status == "retryable_failed",
                ChannelCallbackInboxMessage.next_attempt_at <= now,
            ),
            and_(
                ChannelCallbackInboxMessage.status == "processing",
                ChannelCallbackInboxMessage.lease_expires_at <= now,
            ),
        )

    def claim_next(
        self,
        connector_id: UUID,
        *,
        owner: str,
    ) -> CallbackInboxClaim | None:
        if not isinstance(connector_id, UUID):
            raise ValueError("connector_id must be a UUID")
        owner = _validate_owner(owner)
        if self.db.in_transaction():
            raise RuntimeError(
                "callback claim requires a Session without an active transaction"
            )
        with transaction(self.db):
            now = self._now()
            self.db.execute(
                update(ChannelCallbackInboxMessage)
                .where(
                    ChannelCallbackInboxMessage.connector_id == connector_id,
                    ChannelCallbackInboxMessage.status == "processing",
                    ChannelCallbackInboxMessage.lease_expires_at.is_not(None),
                    ChannelCallbackInboxMessage.lease_expires_at <= now,
                    ChannelCallbackInboxMessage.attempt_count
                    >= self.max_attempts,
                )
                .values(
                    status="failed",
                    claim_owner=None,
                    claim_token=None,
                    lease_expires_at=None,
                    next_attempt_at=None,
                    result_code="lease_expired_attempts_exhausted",
                    completed_at=now,
                    updated_at=now,
                )
            )
            self.db.execute(
                update(ChannelCallbackInboxMessage)
                .where(
                    ChannelCallbackInboxMessage.connector_id == connector_id,
                    ChannelCallbackInboxMessage.status == "retryable_failed",
                    ChannelCallbackInboxMessage.attempt_count
                    >= self.max_attempts,
                )
                .values(
                    status="failed",
                    claim_owner=None,
                    claim_token=None,
                    lease_expires_at=None,
                    next_attempt_at=None,
                    result_code="retry_attempts_exhausted",
                    completed_at=now,
                    updated_at=now,
                )
            )

            claim_token = uuid4()
            lease = now + timedelta(seconds=self.lease_seconds)
            due = self._claimable(now)
            candidate_id = (
                select(ChannelCallbackInboxMessage.id)
                .where(
                    ChannelCallbackInboxMessage.connector_id == connector_id,
                    ChannelCallbackInboxMessage.attempt_count
                    < self.max_attempts,
                    due,
                )
                .order_by(
                    ChannelCallbackInboxMessage.next_attempt_at.is_not(None),
                    ChannelCallbackInboxMessage.next_attempt_at,
                    ChannelCallbackInboxMessage.created_at,
                    ChannelCallbackInboxMessage.id,
                )
                .limit(1)
                .scalar_subquery()
            )
            changed = self.db.execute(
                update(ChannelCallbackInboxMessage)
                .where(ChannelCallbackInboxMessage.id == candidate_id)
                .values(
                    status="processing",
                    attempt_count=(
                        ChannelCallbackInboxMessage.attempt_count + 1
                    ),
                    claim_owner=owner,
                    claim_token=claim_token,
                    lease_expires_at=lease,
                    next_attempt_at=None,
                    completed_at=None,
                    result_code=None,
                    updated_at=now,
                )
            )
            if changed.rowcount != 1:
                return None
            stored = self.db.scalar(
                select(ChannelCallbackInboxMessage)
                .where(
                    ChannelCallbackInboxMessage.connector_id
                    == connector_id,
                    ChannelCallbackInboxMessage.claim_token == claim_token,
                )
                .execution_options(populate_existing=True)
            )
            if stored is None:
                raise RuntimeError("Claimed callback inbox message disappeared")
            return CallbackInboxClaim(
                callback_id=stored.id,
                connector_id=stored.connector_id,
                platform_message_id=stored.platform_message_id,
                platform_user_id=stored.platform_user_id,
                text_content=stored.text_content,
                claim_owner=owner,
                claim_token=claim_token,
                attempt_count=stored.attempt_count,
                lease_expires_at=lease,
            )

    def _lock_claim(
        self,
        callback_id: UUID,
        *,
        owner: str,
        claim_token: UUID,
    ) -> ChannelCallbackInboxMessage | None:
        owner = _validate_owner(owner)
        if not isinstance(claim_token, UUID):
            raise ValueError("claim_token must be a UUID")
        now = self._now()
        changed = self.db.execute(
            update(ChannelCallbackInboxMessage)
            .where(
                ChannelCallbackInboxMessage.id == callback_id,
                ChannelCallbackInboxMessage.status == "processing",
                ChannelCallbackInboxMessage.claim_owner == owner,
                ChannelCallbackInboxMessage.claim_token == claim_token,
                ChannelCallbackInboxMessage.lease_expires_at > now,
            )
            .values(updated_at=ChannelCallbackInboxMessage.updated_at)
            .execution_options(synchronize_session=False)
        )
        if changed.rowcount != 1:
            return None
        record = self.db.scalar(
            select(ChannelCallbackInboxMessage)
            .where(ChannelCallbackInboxMessage.id == callback_id)
            .execution_options(populate_existing=True)
        )
        if (
            record is None
            or record.status != "processing"
            or record.claim_owner != owner
            or record.claim_token != claim_token
            or record.lease_expires_at is None
            or record.lease_expires_at <= now
        ):
            return None
        return record

    def mark_completed(
        self,
        callback_id: UUID,
        *,
        owner: str,
        claim_token: UUID,
        result_code: str | None = None,
    ) -> bool:
        result_code = _validate_completed_result_code(result_code)
        with transaction(self.db):
            record = self._lock_claim(
                callback_id,
                owner=owner,
                claim_token=claim_token,
            )
            if record is None:
                return False
            now = self._now()
            changed = self.db.execute(
                update(ChannelCallbackInboxMessage)
                .where(
                    ChannelCallbackInboxMessage.id == callback_id,
                    ChannelCallbackInboxMessage.status == "processing",
                    ChannelCallbackInboxMessage.claim_owner == owner,
                    ChannelCallbackInboxMessage.claim_token == claim_token,
                    ChannelCallbackInboxMessage.lease_expires_at > now,
                )
                .values(
                    status="completed",
                    claim_owner=None,
                    claim_token=None,
                    lease_expires_at=None,
                    next_attempt_at=None,
                    result_code=result_code,
                    completed_at=now,
                    updated_at=now,
                )
            )
            if changed.rowcount != 1:
                return False
            return True

    def mark_rejected(
        self,
        callback_id: UUID,
        *,
        owner: str,
        claim_token: UUID,
        result_code: str,
    ) -> bool:
        result_code = _validate_result_code(result_code)
        if result_code not in CALLBACK_REJECTED_RESULT_CODES:
            raise ValueError("Invalid rejected callback result code")
        with transaction(self.db):
            record = self._lock_claim(
                callback_id,
                owner=owner,
                claim_token=claim_token,
            )
            if record is None:
                return False
            now = self._now()
            changed = self.db.execute(
                update(ChannelCallbackInboxMessage)
                .where(
                    ChannelCallbackInboxMessage.id == callback_id,
                    ChannelCallbackInboxMessage.status == "processing",
                    ChannelCallbackInboxMessage.claim_owner == owner,
                    ChannelCallbackInboxMessage.claim_token == claim_token,
                    ChannelCallbackInboxMessage.lease_expires_at > now,
                )
                .values(
                    status="rejected",
                    claim_owner=None,
                    claim_token=None,
                    lease_expires_at=None,
                    next_attempt_at=None,
                    result_code=result_code,
                    completed_at=now,
                    updated_at=now,
                )
            )
            if changed.rowcount != 1:
                return False
            return True

    def mark_failed(
        self,
        callback_id: UUID,
        *,
        owner: str,
        claim_token: UUID,
        error_code: str,
        retryable: bool,
    ) -> bool:
        allowed = (
            RETRYABLE_CALLBACK_ERROR_CODES
            if retryable
            else PERMANENT_CALLBACK_ERROR_CODES
        )
        if error_code not in allowed:
            raise ValueError("Invalid callback inbox error code")
        with transaction(self.db):
            record = self._lock_claim(
                callback_id,
                owner=owner,
                claim_token=claim_token,
            )
            if record is None:
                return False
            now = self._now()
            exhausted = record.attempt_count >= self.max_attempts
            if retryable and not exhausted:
                delay = min(
                    self.retry_max_seconds,
                    self.retry_base_seconds
                    * (2 ** max(0, record.attempt_count - 1)),
                )
                values = {
                    "status": "retryable_failed",
                    "claim_owner": None,
                    "claim_token": None,
                    "lease_expires_at": None,
                    "next_attempt_at": now + timedelta(seconds=delay),
                    "result_code": error_code,
                    "completed_at": None,
                    "updated_at": now,
                }
            else:
                values = {
                    "status": "failed",
                    "claim_owner": None,
                    "claim_token": None,
                    "lease_expires_at": None,
                    "next_attempt_at": None,
                    "result_code": (
                        "retry_attempts_exhausted"
                        if retryable
                        else error_code
                    ),
                    "completed_at": now,
                    "updated_at": now,
                }
            changed = self.db.execute(
                update(ChannelCallbackInboxMessage)
                .where(
                    ChannelCallbackInboxMessage.id == callback_id,
                    ChannelCallbackInboxMessage.status == "processing",
                    ChannelCallbackInboxMessage.claim_owner == owner,
                    ChannelCallbackInboxMessage.claim_token == claim_token,
                    ChannelCallbackInboxMessage.lease_expires_at > now,
                )
                .values(**values)
            )
            if changed.rowcount != 1:
                return False
            return True
