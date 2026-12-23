from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, event
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from backend.storage.models import (
    Base,
    ChannelConnector,
    ChannelIdentity,
    ChannelInboundMessage,
    Conversation,
    ConversationChannelBinding,
    ConversationMessage,
    Project,
    SessionRecord,
    Task,
    User,
)


def _engine(path: Path):
    engine = create_engine(f"sqlite:///{path.as_posix()}")

    @event.listens_for(engine, "connect")
    def configure(connection, _record):
        connection.execute("PRAGMA foreign_keys=ON")
        connection.execute("PRAGMA busy_timeout=5000")

    Base.metadata.create_all(engine)
    return engine


def _seed(engine):
    suffix = uuid4().hex[:8]
    with Session(engine, expire_on_commit=False) as db:
        user = User(
            username=f"conversation-user-{suffix}",
            display_name="Conversation User",
            status="active",
        )
        project = Project(
            owner=user,
            name=f"conversation-project-{suffix}",
            root_path=f"D:/RemoteAgentData/test/{suffix}",
            project_type="mapped",
            status="active",
        )
        connector = ChannelConnector(
            channel_type="wecom",
            enabled=True,
            bot_id=f"conversation-bot-{suffix}",
            secret_target=f"RemoteAgent/Channels/WeCom/{suffix}",
        )
        db.add_all([user, project, connector])
        db.flush()
        identity = ChannelIdentity(
            connector_id=connector.id,
            platform_user_id=f"platform-{suffix}",
            user_id=user.id,
        )
        db.add(identity)
        db.flush()
        inbound = ChannelInboundMessage(
            connector_id=connector.id,
            identity_id=identity.id,
            platform_message_id=f"message-{suffix}",
            command_status="completed",
        )
        conversation = Conversation(user=user, title="Architecture chat")
        db.add_all([inbound, conversation])
        db.flush()
        project_session = SessionRecord(
            user=user,
            project=project,
            title="Project session",
            status="active",
        )
        projectless_session = SessionRecord(
            user=user,
            conversation=conversation,
            project_id=None,
            workspace_root=f"D:/RemoteAgentData/Workspace/{conversation.id}",
            title="Conversation session",
            status="active",
        )
        db.add_all([project_session, projectless_session])
        db.flush()
        task = Task(
            session_id=projectless_session.id,
            project_id=None,
            user_id=user.id,
            agent_type="codex",
            task_type="agent_task",
            description="Inspect the workspace",
            status="queued",
            priority=5,
        )
        db.add(task)
        db.flush()
        user_message = ConversationMessage(
            conversation=conversation,
            sequence=1,
            role="user",
            content="Inspect the workspace.",
            status="completed",
            task_id=task.id,
            client_message_id=f"client-{suffix}",
            source_inbound_message_id=inbound.id,
            metadata_json={"origin": "wecom"},
        )
        assistant_message = ConversationMessage(
            conversation=conversation,
            sequence=2,
            role="assistant",
            content="",
            status="pending",
            task_id=task.id,
            metadata_json={"task_status": "queued"},
        )
        binding = ConversationChannelBinding(
            conversation=conversation,
            connector_id=connector.id,
            identity_id=identity.id,
        )
        db.add_all([user_message, assistant_message, binding])
        db.commit()
        return {
            "user_id": user.id,
            "project_id": project.id,
            "conversation_id": conversation.id,
            "task_id": task.id,
            "inbound_id": inbound.id,
            "project_session_id": project_session.id,
            "projectless_session_id": projectless_session.id,
            "user_message_id": user_message.id,
            "assistant_message_id": assistant_message.id,
            "connector_id": connector.id,
            "identity_id": identity.id,
        }


def _expect_integrity(engine, factory, expected: str) -> None:
    with Session(engine) as db:
        db.add(factory())
        with pytest.raises(IntegrityError) as error:
            db.flush()
        assert expected in str(error.value.orig)
        db.rollback()


def test_conversation_message_binding_and_session_relationships(tmp_path: Path):
    engine = _engine(tmp_path / "conversation-models.db")
    try:
        ids = _seed(engine)
        with Session(engine, expire_on_commit=False) as db:
            conversation = db.get(Conversation, ids["conversation_id"])
            assert conversation is not None
            assert conversation.user_id == ids["user_id"]
            assert conversation.status == "active"
            assert conversation.last_message_at is None
            assert [item.sequence for item in conversation.messages] == [1, 2]
            assert conversation.messages[0].task_id == ids["task_id"]
            assert conversation.messages[0].task.id == ids["task_id"]
            assert (
                conversation.messages[0].source_inbound_message.id
                == ids["inbound_id"]
            )
            assert conversation.messages[0].metadata_json == {
                "origin": "wecom"
            }
            assert (
                conversation.messages[1].status == "pending"
                and conversation.messages[1].content == ""
            )
            assert [item.id for item in conversation.sessions] == [
                ids["projectless_session_id"]
            ]
            session = conversation.sessions[0]
            assert session.project_id is None
            assert session.project is None
            assert session.workspace_root.endswith(str(conversation.id))
            assert conversation.channel_bindings[0].identity_id == ids[
                "identity_id"
            ]
            assert conversation.channel_bindings[0].connector_id == ids[
                "connector_id"
            ]

            user = db.get(User, ids["user_id"])
            assert user is not None
            assert [item.id for item in user.conversations] == [
                ids["conversation_id"]
            ]

            project_session = db.get(SessionRecord, ids["project_session_id"])
            assert project_session.project_id == ids["project_id"]
            assert project_session.workspace_root is None
            assert project_session.conversation_id is None

            task = db.get(Task, ids["task_id"])
            assert task is not None
            assert task.project_id is None
            assert task.project is None
            assert task.session_id == ids["projectless_session_id"]
    finally:
        engine.dispose()


def test_conversation_model_check_constraints(tmp_path: Path):
    engine = _engine(tmp_path / "conversation-constraints.db")
    try:
        ids = _seed(engine)
        user_id = ids["user_id"]
        project_id = ids["project_id"]
        conversation_id = ids["conversation_id"]
        inbound_id = ids["inbound_id"]
        connector_id = ids["connector_id"]
        identity_id = ids["identity_id"]

        _expect_integrity(
            engine,
            lambda: Conversation(
                user_id=user_id,
                title="Invalid status",
                status="deleted",
            ),
            "ck_conversations_status",
        )
        _expect_integrity(
            engine,
            lambda: SessionRecord(
                user_id=user_id,
                project_id=project_id,
                conversation_id=conversation_id,
                workspace_root="D:/RemoteAgentData/Workspace/invalid",
                status="active",
            ),
            "ck_sessions_execution_context",
        )
        _expect_integrity(
            engine,
            lambda: SessionRecord(
                user_id=user_id,
                project_id=None,
                conversation_id=None,
                workspace_root="D:/RemoteAgentData/Workspace/invalid",
                status="active",
            ),
            "ck_sessions_execution_context",
        )
        _expect_integrity(
            engine,
            lambda: ConversationMessage(
                conversation_id=conversation_id,
                sequence=20,
                role="tool",
                content="tool output",
                status="completed",
            ),
            "ck_conversation_messages_role",
        )
        _expect_integrity(
            engine,
            lambda: ConversationMessage(
                conversation_id=conversation_id,
                sequence=21,
                role="user",
                content="hello",
                status="unknown",
            ),
            "ck_conversation_messages_status",
        )
        _expect_integrity(
            engine,
            lambda: ConversationMessage(
                conversation_id=conversation_id,
                sequence=22,
                role="user",
                content="hello",
                status="pending",
            ),
            "ck_conversation_messages_content_shape",
        )
        _expect_integrity(
            engine,
            lambda: ConversationMessage(
                conversation_id=conversation_id,
                sequence=23,
                role="assistant",
                content="must be empty while pending",
                status="pending",
            ),
            "ck_conversation_messages_content_shape",
        )
        _expect_integrity(
            engine,
            lambda: ConversationMessage(
                conversation_id=conversation_id,
                sequence=24,
                role="assistant",
                content="   ",
                status="completed",
            ),
            "ck_conversation_messages_content_shape",
        )
        _expect_integrity(
            engine,
            lambda: ConversationMessage(
                conversation_id=conversation_id,
                sequence=25,
                role="assistant",
                content="answer",
                status="completed",
                source_inbound_message_id=inbound_id,
            ),
            "ck_conversation_messages_source_role",
        )
        _expect_integrity(
            engine,
            lambda: ConversationMessage(
                conversation_id=conversation_id,
                sequence=26,
                role="user",
                content="hello",
                status="completed",
                client_message_id="   ",
            ),
            "ck_conversation_messages_client_id_nonblank",
        )
        _expect_integrity(
            engine,
            lambda: ConversationChannelBinding(
                conversation_id=conversation_id,
                connector_id=connector_id,
                identity_id=identity_id,
                conversation_type="group",
            ),
            "ck_conversation_channel_bindings_type",
        )
        _expect_integrity(
            engine,
            lambda: ConversationChannelBinding(
                conversation_id=conversation_id,
                connector_id=connector_id,
                identity_id=identity_id,
                status="deleted",
            ),
            "ck_conversation_channel_bindings_status",
        )
        _expect_integrity(
            engine,
            lambda: ConversationChannelBinding(
                conversation_id=conversation_id,
                connector_id=connector_id,
                identity_id=identity_id,
                external_conversation_id="   ",
                status="archived",
            ),
            "ck_conversation_channel_bindings_external_nonblank",
        )
    finally:
        engine.dispose()
