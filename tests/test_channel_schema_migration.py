from pathlib import Path
from uuid import uuid4

import pytest
from alembic import command
from alembic.autogenerate import compare_metadata
from alembic.config import Config
from alembic.migration import MigrationContext
from sqlalchemy import create_engine, event, inspect, select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from backend.storage.models import (
    Approval,
    Base,
    ChannelCallbackInboxMessage,
    ChannelConnector,
    ChannelIdentity,
    ChannelInboundMessage,
    ChannelOutboxMessage,
    ChannelTaskLink,
    Project,
    SessionRecord,
    Task,
    TaskEvent,
    User,
)
from backend.storage.models.base import utc_now


PREVIOUS_REVISION = "a8f3c2d9e4b1"
CHANNEL_REVISION = "c1a7e6d4b902"
WECOM_APP_REVISION = "4b2f8c7d9e1a"
HEAD_REVISION = "c4f2b8d9a1e7"


def _migrate(engine, revision: str, *, downgrade: bool = False) -> None:
    config = Config("alembic.ini")
    config.set_main_option("path_separator", "os")
    with engine.connect() as connection:
        config.attributes["connection"] = connection
        if downgrade:
            command.downgrade(config, revision)
        else:
            command.upgrade(config, revision)


def _expect_integrity_error(db: Session, operation) -> None:
    with pytest.raises(IntegrityError):
        operation()
        db.flush()
    db.rollback()


def test_channel_schema_migration_and_constraints(tmp_path: Path):
    database_path = tmp_path / "channel-schema.db"
    engine = create_engine(f"sqlite:///{database_path.as_posix()}")

    @event.listens_for(engine, "connect")
    def enable_foreign_keys(connection, _record):
        connection.execute("PRAGMA foreign_keys=ON")
        connection.execute("PRAGMA busy_timeout=5000")

    try:
        _migrate(engine, PREVIOUS_REVISION)
        with Session(engine, expire_on_commit=False) as db:
            user = User(
                username="schema-user",
                display_name="Schema User",
                status="active",
                role="user",
            )
            project = Project(
                owner=user,
                name="schema-project",
                root_path=str(tmp_path / "schema-project"),
                project_type="managed",
                status="active",
            )
            db.add_all([user, project])
            db.flush()
            session_id = uuid4()
            db.execute(
                text(
                    "INSERT INTO sessions "
                    "(id, user_id, project_id, title, status, created_at, "
                    "updated_at) "
                    "VALUES (:id, :user_id, :project_id, 'schema-session', "
                    "'active', :now, :now)"
                ),
                {
                    "id": session_id.hex,
                    "user_id": user.id.hex,
                    "project_id": project.id.hex,
                    "now": utc_now().replace(tzinfo=None),
                },
            )
            task_id = uuid4()
            db.execute(
                text(
                    "INSERT INTO tasks "
                    "(id, session_id, project_id, user_id, agent_type, task_type, "
                    "description, status, priority, created_at, updated_at) "
                    "VALUES (:id, :session_id, :project_id, :user_id, 'codex', "
                    "'agent_task', 'existing schema task', 'pending_approval', 5, "
                    ":now, :now)"
                ),
                {
                    "id": task_id.hex,
                    "session_id": session_id.hex,
                    "project_id": project.id.hex,
                    "user_id": user.id.hex,
                    "now": utc_now().replace(tzinfo=None),
                },
            )
            approval = Approval(
                task_id=task_id,
                approval_type="task_execution",
                status="pending",
                requested_by=user.id,
                request_details={"task_id": str(task_id)},
            )
            task_event = TaskEvent(
                task_id=task_id,
                sequence=1,
                event_type="task.created",
                content="Existing event",
                created_at=utc_now(),
            )
            db.add_all([approval, task_event])
            db.commit()
            user_id = user.id
            project_id = project.id
            approval_id = approval.id
            task_event_id = task_event.id

        _migrate(engine, "head")
        inspector = inspect(engine)
        assert set(inspector.get_table_names()) == {
            "users",
            "user_identities",
            "projects",
            "sessions",
            "agent_sessions",
            "tasks",
            "task_events",
            "approvals",
            "workers",
            "auth_sessions",
            "auth_events",
            "channel_connectors",
            "channel_identities",
            "channel_inbound_messages",
            "channel_task_links",
            "channel_outbox_messages",
            "channel_callback_inbox",
            "conversations",
            "conversation_messages",
            "conversation_channel_bindings",
            "hpc_jobs",
            "alembic_version",
        }

        expected_columns = {
            "channel_connectors": {
                "id",
                "channel_type",
                "enabled",
                "bot_id",
                "secret_target",
                "corp_id",
                "agent_id",
                "callback_key",
                "credential_provisioning_status",
                "credential_provisioning_operation_id",
                "credential_provisioning_started_at",
                "credential_provisioning_error_code",
                "created_at",
                "updated_at",
            },
            "channel_identities": {
                "id",
                "connector_id",
                "platform_user_id",
                "user_id",
                "enabled",
                "created_at",
                "updated_at",
                "revoked_at",
                "last_verified_at",
            },
            "channel_inbound_messages": {
                "id",
                "connector_id",
                "identity_id",
                "platform_message_id",
                "command_status",
                "normalized_command",
                "result_code",
                "created_at",
                "processing_started_at",
                "completed_at",
            },
            "channel_task_links": {
                "id",
                "task_id",
                "connector_id",
                "identity_id",
                "origin_inbound_message_id",
                "created_at",
            },
            "channel_outbox_messages": {
                "id",
                "connector_id",
                "identity_id",
                "message_kind",
                "message_type",
                "dedupe_key",
                "source_inbound_message_id",
                "source_task_event_id",
                "task_id",
                "payload_summary",
                "status",
                "attempt_count",
                "next_attempt_at",
                "claim_owner",
                "claim_token",
                "lease_expires_at",
                "platform_request_id",
                "last_error_code",
                "created_at",
                "updated_at",
                "sent_at",
            },
            "channel_callback_inbox": {
                "id",
                "connector_id",
                "platform_message_id",
                "platform_user_id",
                "platform_conversation_id",
                "conversation_type",
                "message_type",
                "text_content",
                "received_at",
                "status",
                "attempt_count",
                "next_attempt_at",
                "claim_owner",
                "claim_token",
                "lease_expires_at",
                "result_code",
                "completed_at",
                "created_at",
                "updated_at",
            },
        }
        nullable_columns = {
            "channel_connectors": {
                "id",
                "channel_type",
                "enabled",
                "created_at",
                "updated_at",
            },
            "channel_identities": {
                "id",
                "connector_id",
                "platform_user_id",
                "user_id",
                "enabled",
                "created_at",
                "updated_at",
            },
            "channel_inbound_messages": {
                "id",
                "connector_id",
                "identity_id",
                "platform_message_id",
                "command_status",
                "created_at",
            },
            "channel_task_links": {
                "id",
                "task_id",
                "connector_id",
                "identity_id",
                "origin_inbound_message_id",
                "created_at",
            },
            "channel_outbox_messages": {
                "id",
                "connector_id",
                "identity_id",
                "message_kind",
                "message_type",
                "dedupe_key",
                "status",
                "attempt_count",
                "created_at",
                "updated_at",
            },
            "channel_callback_inbox": {
                "id",
                "connector_id",
                "platform_message_id",
                "platform_user_id",
                "conversation_type",
                "message_type",
                "text_content",
                "received_at",
                "status",
                "attempt_count",
                "created_at",
                "updated_at",
            },
        }
        for table_name, column_names in expected_columns.items():
            columns = {
                item["name"]: item
                for item in inspector.get_columns(table_name)
            }
            assert set(columns) == column_names
            assert {
                name
                for name, item in columns.items()
                if item["nullable"]
            } == column_names - nullable_columns[table_name]

        constraints = {
            table: {
                item["name"]: item
                for item in inspector.get_unique_constraints(table)
            }
            for table in expected_columns
        }
        assert "uq_channel_connectors_type_bot" in constraints["channel_connectors"]
        assert (
            "uq_channel_connectors_corp_agent"
            in constraints["channel_connectors"]
        )
        assert (
            "uq_channel_connectors_callback_key"
            in constraints["channel_connectors"]
        )
        assert "uq_channel_identities_id_connector" in constraints["channel_identities"]
        assert "uq_channel_inbound_connector_message" in constraints[
            "channel_inbound_messages"
        ]
        assert "uq_channel_inbound_id_connector_identity" in constraints[
            "channel_inbound_messages"
        ]
        assert "uq_channel_task_links_task_id" in constraints["channel_task_links"]
        assert "uq_channel_task_links_origin_inbound" in constraints[
            "channel_task_links"
        ]
        outbox_uniques = constraints["channel_outbox_messages"]
        assert {
            "uq_channel_outbox_connector_dedupe",
            "uq_channel_outbox_source_inbound",
            "uq_channel_outbox_source_task_event",
        } <= set(outbox_uniques)
        assert (
            "uq_channel_callback_inbox_connector_message"
            in constraints["channel_callback_inbox"]
        )

        with engine.connect() as connection:
            partial_sql = connection.execute(
                text(
                    "SELECT sql FROM sqlite_master "
                    "WHERE type='index' AND name='uq_channel_identity_active'"
                )
            ).scalar_one()
            assert "CREATE UNIQUE INDEX" in partial_sql
            assert "WHERE revoked_at IS NULL" in partial_sql
            assert connection.execute(text("PRAGMA foreign_keys")).scalar_one() == 1

        identity_indexes = {
            item["name"]: item
            for item in inspector.get_indexes("channel_identities")
        }
        assert identity_indexes["uq_channel_identity_active"]["unique"] == 1
        assert {
            "ix_channel_inbound_connector_status_created",
            "ix_channel_inbound_identity_created",
        } <= {
            item["name"]
            for item in inspector.get_indexes("channel_inbound_messages")
        }
        assert {
            "ix_channel_outbox_claim",
            "ix_channel_outbox_connector_status",
        } <= {
            item["name"]
            for item in inspector.get_indexes("channel_outbox_messages")
        }

        foreign_keys: dict[str, dict[str, dict]] = {
            table: {
                item["name"]: item
                for item in inspector.get_foreign_keys(table)
            }
            for table in expected_columns
        }

        for table, name, columns, referred in (
            (
                "channel_inbound_messages",
                "fk_channel_inbound_identity_connector",
                ["identity_id", "connector_id"],
                ["channel_identities", "id", "connector_id"],
            ),
            (
                "channel_task_links",
                "fk_channel_task_links_identity_connector",
                ["identity_id", "connector_id"],
                ["channel_identities", "id", "connector_id"],
            ),
            (
                "channel_task_links",
                "fk_channel_task_links_origin_identity_connector",
                ["origin_inbound_message_id", "connector_id", "identity_id"],
                [
                    "channel_inbound_messages",
                    "id",
                    "connector_id",
                    "identity_id",
                ],
            ),
            (
                "channel_outbox_messages",
                "fk_channel_outbox_identity_connector",
                ["identity_id", "connector_id"],
                ["channel_identities", "id", "connector_id"],
            ),
            (
                "channel_outbox_messages",
                "fk_channel_outbox_source_inbound_identity_connector",
                ["source_inbound_message_id", "connector_id", "identity_id"],
                [
                    "channel_inbound_messages",
                    "id",
                    "connector_id",
                    "identity_id",
                ],
            ),
            (
                "channel_callback_inbox",
                "fk_channel_callback_inbox_connector_id",
                ["connector_id"],
                ["channel_connectors", "id"],
            ),
        ):
            item = foreign_keys[table][name]
            assert item["constrained_columns"] == columns
            assert item["referred_table"] == referred[0]
            assert item["referred_columns"] == referred[1:]
            assert item["options"].get("ondelete") == "RESTRICT"
        assert (
            "fk_channel_outbox_source_inbound"
            not in foreign_keys["channel_outbox_messages"]
        )

        check_names = {
            "channel_connectors": {
                "ck_channel_connectors_type",
                "ck_channel_connectors_mode_fields",
                "ck_channel_connectors_credential_status",
            },
            "channel_identities": {"ck_channel_identities_revoked_disabled"},
            "channel_inbound_messages": {"ck_channel_inbound_command_status"},
            "channel_task_links": set(),
            "channel_outbox_messages": {
                "ck_channel_outbox_status",
                "ck_channel_outbox_one_source",
                "ck_channel_outbox_claim_fields",
                "ck_channel_outbox_attempt_count_nonnegative",
                "ck_channel_outbox_message_type",
            },
            "channel_callback_inbox": {
                "ck_channel_callback_inbox_conversation_type",
                "ck_channel_callback_inbox_message_type",
                "ck_channel_callback_inbox_status",
                "ck_channel_callback_inbox_attempt_count",
                "ck_channel_callback_inbox_claim_fields",
                "ck_channel_callback_inbox_retry_fields",
            },
        }
        for table, expected in check_names.items():
            assert expected <= {
                item["name"] for item in inspector.get_check_constraints(table)
            }

        with engine.connect() as connection:
            assert not compare_metadata(
                MigrationContext.configure(connection),
                Base.metadata,
            )
            assert (
                connection.execute(
                    text("SELECT version_num FROM alembic_version")
                ).scalar_one()
                == HEAD_REVISION
            )

        with Session(engine, expire_on_commit=False) as db:
            connector = ChannelConnector(
                channel_type="wecom",
                bot_id="schema-bot-a",
                secret_target="RemoteAgent/Channels/WeCom/test-a",
            )
            second_connector = ChannelConnector(
                channel_type="wecom",
                bot_id="schema-bot-b",
                secret_target="RemoteAgent/Channels/WeCom/test-b",
            )
            db.add_all([connector, second_connector])
            db.flush()
            assert connector.enabled is False
            connector_id = connector.id
            second_connector_id = second_connector.id
            db.commit()

            other_user = User(
                username="schema-other-user",
                display_name="Schema Other User",
                status="active",
                role="user",
            )
            db.add(other_user)
            db.flush()
            other_user_id = other_user.id
            db.commit()

            _expect_integrity_error(
                db,
                lambda: db.add(
                    ChannelConnector(
                        channel_type="feishu",
                        bot_id="unsupported",
                        secret_target="unused",
                    )
                ),
            )
            _expect_integrity_error(
                db,
                lambda: db.add(
                    ChannelConnector(
                        channel_type="wecom",
                        bot_id="schema-bot-a",
                        secret_target="different",
                    )
                ),
            )
            _expect_integrity_error(
                db,
                lambda: db.add(
                    ChannelConnector(
                        channel_type="wecom_app",
                        bot_id=None,
                        secret_target=None,
                        corp_id="schema-null-status",
                        agent_id=87,
                        callback_key="E" * 43,
                        credential_provisioning_status=None,
                    )
                ),
            )
            _expect_integrity_error(
                db,
                lambda: db.add(
                    ChannelConnector(
                        channel_type="wecom_app",
                        bot_id=None,
                        secret_target=None,
                        corp_id="schema-invalid-status",
                        agent_id=88,
                        callback_key="F" * 43,
                        credential_provisioning_status="unknown",
                    )
                ),
            )
            valid_wecom_app = ChannelConnector(
                channel_type="wecom_app",
                bot_id=None,
                secret_target=None,
                corp_id="schema-valid-app",
                agent_id=89,
                callback_key="G" * 43,
                credential_provisioning_status="not_configured",
            )
            db.add(valid_wecom_app)
            db.flush()
            assert valid_wecom_app.credential_provisioning_status == (
                "not_configured"
            )
            db.rollback()

            identity = ChannelIdentity(
                connector_id=connector_id,
                platform_user_id="platform-user-1",
                user_id=user_id,
            )
            second_connector_identity = ChannelIdentity(
                connector_id=second_connector_id,
                platform_user_id="platform-user-b",
                user_id=user_id,
            )
            db.add_all([identity, second_connector_identity])
            db.flush()
            identity_id = identity.id
            second_connector_identity_id = second_connector_identity.id
            db.commit()

            # A temporarily disabled, non-revoked binding still owns the active key.
            _expect_integrity_error(
                db,
                lambda: db.add(
                    ChannelIdentity(
                        connector_id=connector_id,
                        platform_user_id="platform-user-1",
                        user_id=user_id,
                        enabled=False,
                    )
                ),
            )

            stored = db.get(ChannelIdentity, identity_id)
            stored.enabled = False
            stored.revoked_at = utc_now()
            db.commit()
            _expect_integrity_error(
                db,
                lambda: setattr(
                    db.get(ChannelIdentity, identity_id),
                    "enabled",
                    True,
                ),
            )
            assert db.get(ChannelIdentity, identity_id).enabled is False
            assert db.get(ChannelIdentity, identity_id).revoked_at is not None

            replacement = ChannelIdentity(
                connector_id=connector_id,
                platform_user_id="platform-user-1",
                user_id=user_id,
            )
            third_identity = ChannelIdentity(
                connector_id=connector_id,
                platform_user_id="platform-user-3",
                user_id=user_id,
            )
            other_identity = ChannelIdentity(
                connector_id=connector_id,
                platform_user_id="platform-user-other",
                user_id=other_user_id,
            )
            db.add_all([replacement, third_identity, other_identity])
            db.commit()
            replacement_id = replacement.id
            third_identity_id = third_identity.id
            other_identity_id = other_identity.id

            inbound = ChannelInboundMessage(
                connector_id=connector_id,
                identity_id=replacement_id,
                platform_message_id="message-1",
                normalized_command={"name": "projects", "args": {}},
            )
            inbound_second = ChannelInboundMessage(
                connector_id=connector_id,
                identity_id=replacement_id,
                platform_message_id="message-2",
            )
            inbound_wrong_identity = ChannelInboundMessage(
                connector_id=connector_id,
                identity_id=third_identity_id,
                platform_message_id="message-3",
            )
            inbound_other_connector = ChannelInboundMessage(
                connector_id=second_connector_id,
                identity_id=second_connector_identity_id,
                platform_message_id="message-b",
            )
            db.add_all(
                [
                    inbound,
                    inbound_second,
                    inbound_wrong_identity,
                    inbound_other_connector,
                ]
            )
            db.flush()
            assert inbound.command_status == "received"
            assert inbound.normalized_command == {"name": "projects", "args": {}}
            inbound_id = inbound.id
            inbound_second_id = inbound_second.id
            inbound_wrong_identity_id = inbound_wrong_identity.id
            inbound_other_connector_id = inbound_other_connector.id
            db.commit()

            # processing is a permitted provisional state within an outer transaction.
            stored_inbound = db.get(ChannelInboundMessage, inbound_id)
            stored_inbound.command_status = "processing"
            db.flush()
            assert stored_inbound.command_status == "processing"
            db.rollback()
            assert db.get(ChannelInboundMessage, inbound_id).command_status == "received"

            stored_inbound_second = db.get(ChannelInboundMessage, inbound_second_id)
            stored_inbound_second.command_status = "processing"
            db.commit()
            stored_inbound_second = db.get(ChannelInboundMessage, inbound_second_id)
            stored_inbound_second.command_status = "completed"
            db.commit()
            assert db.get(ChannelInboundMessage, inbound_second_id).command_status == "completed"

            stored_wrong_identity = db.get(
                ChannelInboundMessage,
                inbound_wrong_identity_id,
            )
            stored_wrong_identity.command_status = "processing"
            db.commit()
            stored_wrong_identity = db.get(
                ChannelInboundMessage,
                inbound_wrong_identity_id,
            )
            stored_wrong_identity.command_status = "failed"
            db.commit()
            assert db.get(
                ChannelInboundMessage,
                inbound_wrong_identity_id,
            ).command_status == "failed"

            _expect_integrity_error(
                db,
                lambda: db.add(
                    ChannelInboundMessage(
                        connector_id=connector_id,
                        identity_id=replacement_id,
                        platform_message_id="message-1",
                    )
                ),
            )
            _expect_integrity_error(
                db,
                lambda: db.add(
                    ChannelInboundMessage(
                        connector_id=second_connector_id,
                        identity_id=replacement_id,
                        platform_message_id="wrong-connector",
                    )
                ),
            )
            _expect_integrity_error(
                db,
                lambda: db.add(
                    ChannelInboundMessage(
                        connector_id=connector_id,
                        identity_id=replacement_id,
                        platform_message_id="bad-status",
                        command_status="bogus",
                    )
                ),
            )

            second_task = Task(
                session_id=session_id,
                project_id=project_id,
                user_id=user_id,
                agent_type="codex",
                task_type="agent_task",
                description="second schema task",
                status="queued",
                priority=5,
            )
            db.add(second_task)
            db.flush()
            second_task_id = second_task.id
            second_task_event = TaskEvent(
                task_id=second_task_id,
                sequence=1,
                event_type="task.queued",
                created_at=utc_now(),
            )
            db.add(second_task_event)
            db.commit()
            second_task_event_id = second_task_event.id

            task_link = ChannelTaskLink(
                task_id=task_id,
                connector_id=connector_id,
                identity_id=replacement_id,
                origin_inbound_message_id=inbound_id,
            )
            db.add(task_link)
            db.commit()
            _expect_integrity_error(
                db,
                lambda: db.add(
                    ChannelTaskLink(
                        task_id=task_id,
                        connector_id=connector_id,
                        identity_id=replacement_id,
                        origin_inbound_message_id=inbound_second_id,
                    )
                ),
            )
            _expect_integrity_error(
                db,
                lambda: db.add(
                    ChannelTaskLink(
                        task_id=second_task_id,
                        connector_id=connector_id,
                        identity_id=replacement_id,
                        origin_inbound_message_id=inbound_id,
                    )
                ),
            )
            # The inbound belongs to third_identity, not replacement identity.
            _expect_integrity_error(
                db,
                lambda: db.add(
                    ChannelTaskLink(
                        task_id=second_task_id,
                        connector_id=connector_id,
                        identity_id=replacement_id,
                        origin_inbound_message_id=inbound_wrong_identity_id,
                    )
                ),
            )

            response = ChannelOutboxMessage(
                connector_id=connector_id,
                identity_id=replacement_id,
                message_kind="command_result",
                dedupe_key="inbound-1-result",
                source_inbound_message_id=inbound_id,
                task_id=task_id,
                payload_summary="Task command accepted",
            )
            event_notice = ChannelOutboxMessage(
                connector_id=connector_id,
                identity_id=replacement_id,
                message_kind="task_completed",
                dedupe_key="task-event-1",
                source_task_event_id=task_event_id,
                task_id=task_id,
                payload_summary="Task status changed",
            )
            second_response = ChannelOutboxMessage(
                connector_id=connector_id,
                identity_id=replacement_id,
                message_kind="command_result",
                dedupe_key="inbound-2-result",
                source_inbound_message_id=inbound_second_id,
            )
            second_event_notice = ChannelOutboxMessage(
                connector_id=connector_id,
                identity_id=replacement_id,
                message_kind="task_completed",
                dedupe_key="task-event-2",
                source_task_event_id=second_task_event_id,
                task_id=second_task_id,
            )
            other_connector_notice = ChannelOutboxMessage(
                connector_id=second_connector_id,
                identity_id=second_connector_identity_id,
                message_kind="command_result",
                dedupe_key="inbound-1-result",
                source_inbound_message_id=inbound_other_connector_id,
            )
            db.add_all(
                [
                    response,
                    event_notice,
                    second_response,
                    second_event_notice,
                    other_connector_notice,
                ]
            )
            db.flush()
            assert response.status == "pending"
            assert response.attempt_count == 0
            response_id = response.id
            event_notice_id = event_notice.id
            db.commit()

            # Inbound-origin messages must match the source's connector and identity.
            _expect_integrity_error(
                db,
                lambda: db.add(
                    ChannelOutboxMessage(
                        connector_id=connector_id,
                        identity_id=other_identity_id,
                        message_kind="command_result",
                        dedupe_key="wrong-source-identity",
                        source_inbound_message_id=inbound_id,
                    )
                ),
            )
            _expect_integrity_error(
                db,
                lambda: db.add(
                    ChannelOutboxMessage(
                        connector_id=connector_id,
                        identity_id=second_connector_identity_id,
                        message_kind="command_result",
                        dedupe_key="wrong-connector-identity",
                        source_inbound_message_id=inbound_id,
                    )
                ),
            )
            _expect_integrity_error(
                db,
                lambda: db.add(
                    ChannelOutboxMessage(
                        connector_id=connector_id,
                        identity_id=replacement_id,
                        message_kind="command_result",
                        dedupe_key="source-inbound-other-connector",
                        source_inbound_message_id=inbound_other_connector_id,
                    )
                ),
            )

            # Multiple NULLs are allowed by each source-specific unique constraint.
            assert (
                db.scalar(
                    select(ChannelOutboxMessage)
                    .where(ChannelOutboxMessage.source_task_event_id.is_(None))
                    .limit(1)
                )
                is not None
            )
            assert (
                db.scalar(
                    select(ChannelOutboxMessage)
                    .where(
                        ChannelOutboxMessage.source_inbound_message_id.is_(None),
                        ChannelOutboxMessage.id != event_notice_id,
                    )
                    .limit(1)
                )
                is not None
            )

            _expect_integrity_error(
                db,
                lambda: db.add(
                    ChannelOutboxMessage(
                        connector_id=connector_id,
                        identity_id=replacement_id,
                        message_kind="duplicate",
                        dedupe_key="duplicate-source-inbound",
                        source_inbound_message_id=inbound_id,
                    )
                ),
            )
            _expect_integrity_error(
                db,
                lambda: db.add(
                    ChannelOutboxMessage(
                        connector_id=connector_id,
                        identity_id=replacement_id,
                        message_kind="duplicate",
                        dedupe_key="duplicate-source-event",
                        source_task_event_id=task_event_id,
                    )
                ),
            )
            _expect_integrity_error(
                db,
                lambda: db.add(
                    ChannelOutboxMessage(
                        connector_id=connector_id,
                        identity_id=replacement_id,
                        message_kind="invalid",
                        dedupe_key="both-sources",
                        source_inbound_message_id=inbound_id,
                        source_task_event_id=task_event_id,
                    )
                ),
            )
            _expect_integrity_error(
                db,
                lambda: db.add(
                    ChannelOutboxMessage(
                        connector_id=connector_id,
                        identity_id=replacement_id,
                        message_kind="invalid",
                        dedupe_key="no-source",
                    )
                ),
            )

            stored_response = db.get(ChannelOutboxMessage, response_id)
            stored_response.status = "sending"
            _expect_integrity_error(db, lambda: None)
            claim_token = uuid4()
            stored_response = db.get(ChannelOutboxMessage, response_id)
            stored_response.status = "sending"
            stored_response.claim_owner = "worker-1"
            stored_response.claim_token = claim_token
            stored_response.lease_expires_at = utc_now()
            db.commit()
            stored_response = db.get(ChannelOutboxMessage, response_id)
            stored_response.status = "sent"
            _expect_integrity_error(db, lambda: None)
            stored_response = db.get(ChannelOutboxMessage, response_id)
            stored_response.status = "sent"
            stored_response.claim_owner = None
            stored_response.claim_token = None
            stored_response.lease_expires_at = None
            stored_response.sent_at = utc_now()
            db.commit()

            stored_response = db.get(ChannelOutboxMessage, response_id)
            stored_response.status = "sending"
            stored_response.claim_owner = "worker-1"
            stored_response.claim_token = uuid4()
            stored_response.lease_expires_at = utc_now()
            stored_response.attempt_count = -1
            _expect_integrity_error(db, lambda: None)

            stored_identity = db.get(ChannelIdentity, replacement_id)
            stored_identity.enabled = False
            db.commit()
            stored_identity = db.get(ChannelIdentity, replacement_id)
            stored_identity.enabled = True
            db.commit()

            _expect_integrity_error(
                db,
                lambda: db.execute(
                    text("DELETE FROM channel_connectors WHERE id=:id"),
                    {"id": connector_id.hex},
                ),
            )

            _expect_integrity_error(
                db,
                lambda: db.add(
                    ChannelOutboxMessage(
                        connector_id=connector_id,
                        identity_id=replacement_id,
                        message_kind="bad-status",
                        dedupe_key="bad-status",
                        source_inbound_message_id=inbound_id,
                        status="bogus",
                    )
                ),
            )

            assert db.get(User, user_id) is not None
            assert db.get(Project, project_id) is not None
            assert db.get(SessionRecord, session_id) is not None
            assert db.get(Task, task_id) is not None
            assert db.get(Task, second_task_id) is not None
            assert db.get(Approval, approval_id) is not None
            assert db.get(TaskEvent, task_event_id) is not None
            assert db.get(TaskEvent, second_task_event_id) is not None

        _migrate(engine, PREVIOUS_REVISION, downgrade=True)
        downgraded = inspect(engine)
        assert not {
            "channel_connectors",
            "channel_identities",
            "channel_inbound_messages",
            "channel_task_links",
            "channel_outbox_messages",
        } & set(downgraded.get_table_names())
        with engine.connect() as connection:
            assert (
                connection.execute(
                    text("SELECT COUNT(*) FROM users WHERE id=:id"),
                    {"id": user_id.hex},
                ).scalar_one()
                == 1
            )
            assert (
                connection.execute(
                    text("SELECT COUNT(*) FROM tasks WHERE id IN (:one, :two)"),
                    {"one": task_id.hex, "two": second_task_id.hex},
                ).scalar_one()
                == 2
            )
            assert (
                connection.execute(
                    text("SELECT COUNT(*) FROM approvals WHERE id=:id"),
                    {"id": approval_id.hex},
                ).scalar_one()
                == 1
            )
            assert (
                connection.execute(
                    text("SELECT COUNT(*) FROM task_events WHERE id IN (:one, :two)"),
                    {"one": task_event_id.hex, "two": second_task_event_id.hex},
                ).scalar_one()
                == 2
            )
            assert (
                connection.execute(
                    text("SELECT version_num FROM alembic_version")
                ).scalar_one()
                == PREVIOUS_REVISION
            )

        _migrate(engine, "head")
        upgraded_again = inspect(engine)
        assert set(expected_columns) <= set(upgraded_again.get_table_names())
        with engine.connect() as connection:
            assert not compare_metadata(
                MigrationContext.configure(connection),
                Base.metadata,
            )
            assert (
                connection.execute(
                    text("SELECT version_num FROM alembic_version")
                ).scalar_one()
                    == HEAD_REVISION
            )
    finally:
        engine.dispose()
