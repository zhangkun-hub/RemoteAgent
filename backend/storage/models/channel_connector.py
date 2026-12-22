"""Channel connector configuration without platform credentials."""

from datetime import datetime
from uuid import UUID

from sqlalchemy import (
    Boolean,
    CheckConstraint,
    Integer,
    String,
    UniqueConstraint,
    Uuid,
    text,
)
from sqlalchemy.orm import Mapped, mapped_column

from backend.storage.models.base import (
    Base,
    TimestampMixin,
    UTCDateTime,
    UUIDPrimaryKeyMixin,
)


class ChannelConnector(UUIDPrimaryKeyMixin, TimestampMixin, Base):
    __tablename__ = "channel_connectors"
    __table_args__ = (
        CheckConstraint(
            "channel_type IN ('wecom', 'wecom_app')",
            name="ck_channel_connectors_type",
        ),
        CheckConstraint(
            "("
            "channel_type = 'wecom' "
            "AND bot_id IS NOT NULL "
            "AND secret_target IS NOT NULL "
            "AND corp_id IS NULL AND agent_id IS NULL "
            "AND callback_key IS NULL "
            "AND credential_provisioning_status IS NULL "
            "AND credential_provisioning_operation_id IS NULL "
            "AND credential_provisioning_started_at IS NULL "
            "AND credential_provisioning_error_code IS NULL"
            ") OR ("
            "channel_type = 'wecom_app' "
            "AND bot_id IS NULL AND secret_target IS NULL "
            "AND corp_id IS NOT NULL AND length(trim(corp_id)) > 0 "
            "AND agent_id IS NOT NULL AND agent_id > 0 "
            "AND callback_key IS NOT NULL "
            "AND length(trim(callback_key)) > 0"
            ")",
            name="ck_channel_connectors_mode_fields",
        ),
        CheckConstraint(
            "channel_type != 'wecom_app' OR ("
            "credential_provisioning_status IS NOT NULL "
            "AND credential_provisioning_status IN ("
            "'not_configured', 'configuring', 'partial_failure', 'configured'"
            ") AND ("
            "(credential_provisioning_status = 'not_configured' "
            "AND credential_provisioning_error_code IS NULL) OR "
            "(credential_provisioning_status = 'configuring' "
            "AND credential_provisioning_operation_id IS NOT NULL "
            "AND credential_provisioning_started_at IS NOT NULL "
            "AND credential_provisioning_error_code IS NULL) OR "
            "(credential_provisioning_status = 'configured' "
            "AND credential_provisioning_operation_id IS NOT NULL "
            "AND credential_provisioning_error_code IS NULL) OR "
            "(credential_provisioning_status = 'partial_failure' "
            "AND credential_provisioning_operation_id IS NOT NULL "
            "AND credential_provisioning_error_code IS NOT NULL "
            "AND length(trim(credential_provisioning_error_code)) > 0)"
            ")"
            ")",
            name="ck_channel_connectors_credential_status",
        ),
        UniqueConstraint(
            "channel_type",
            "bot_id",
            name="uq_channel_connectors_type_bot",
        ),
        UniqueConstraint(
            "corp_id",
            "agent_id",
            name="uq_channel_connectors_corp_agent",
        ),
        UniqueConstraint(
            "callback_key",
            name="uq_channel_connectors_callback_key",
        ),
    )

    channel_type: Mapped[str] = mapped_column(String(30), nullable=False)
    enabled: Mapped[bool] = mapped_column(
        Boolean,
        default=False,
        server_default=text("0"),
        nullable=False,
    )
    bot_id: Mapped[str | None] = mapped_column(String(255), nullable=True)
    secret_target: Mapped[str | None] = mapped_column(
        String(255),
        nullable=True,
    )
    corp_id: Mapped[str | None] = mapped_column(String(128), nullable=True)
    agent_id: Mapped[int | None] = mapped_column(Integer, nullable=True)
    callback_key: Mapped[str | None] = mapped_column(String(64), nullable=True)
    credential_provisioning_status: Mapped[str | None] = mapped_column(
        String(30),
        nullable=True,
    )
    credential_provisioning_operation_id: Mapped[UUID | None] = mapped_column(
        Uuid(as_uuid=True, native_uuid=False),
        nullable=True,
    )
    credential_provisioning_started_at: Mapped[datetime | None] = mapped_column(
        UTCDateTime(),
        nullable=True,
    )
    credential_provisioning_error_code: Mapped[str | None] = mapped_column(
        String(80),
        nullable=True,
    )
