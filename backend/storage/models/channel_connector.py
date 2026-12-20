"""Channel connector configuration without platform credentials."""

from sqlalchemy import Boolean, CheckConstraint, String, UniqueConstraint, text
from sqlalchemy.orm import Mapped, mapped_column

from backend.storage.models.base import Base, TimestampMixin, UUIDPrimaryKeyMixin


class ChannelConnector(UUIDPrimaryKeyMixin, TimestampMixin, Base):
    __tablename__ = "channel_connectors"
    __table_args__ = (
        CheckConstraint(
            "channel_type = 'wecom'",
            name="ck_channel_connectors_type_wecom",
        ),
        UniqueConstraint(
            "channel_type",
            "bot_id",
            name="uq_channel_connectors_type_bot",
        ),
    )

    channel_type: Mapped[str] = mapped_column(String(30), nullable=False)
    enabled: Mapped[bool] = mapped_column(
        Boolean,
        default=False,
        server_default=text("0"),
        nullable=False,
    )
    bot_id: Mapped[str] = mapped_column(String(255), nullable=False)
    secret_target: Mapped[str] = mapped_column(String(255), nullable=False)
