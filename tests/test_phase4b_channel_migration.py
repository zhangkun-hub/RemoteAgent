from datetime import UTC, datetime
from pathlib import Path
import sqlite3
from uuid import uuid4

import pytest
from alembic import op as alembic_op
from alembic import command
from alembic.config import Config
from sqlalchemy import (
    MetaData,
    Table,
    create_engine,
    event,
    inspect,
    select,
    text,
)
from sqlalchemy.engine import Connection
from sqlalchemy.orm import Session

from backend.storage.models import (
    ChannelCallbackInboxMessage,
    ChannelConnector,
    ChannelIdentity,
    ChannelInboundMessage,
    ChannelOutboxMessage,
    User,
)


BASE_CHANNEL_REVISION = "c1a7e6d4b902"
WECOM_APP_REVISION = "4b2f8c7d9e1a"
NOW = datetime(2026, 12, 22, 8, 0, tzinfo=UTC)
_CHANNEL_TABLES = (
    "channel_connectors",
    "channel_identities",
    "channel_inbound_messages",
    "channel_task_links",
    "channel_outbox_messages",
    "channel_callback_inbox",
)


def _migration_config():
    config = Config("alembic.ini")
    config.set_main_option("path_separator", "os")
    return config


def _migrate_connection(connection, revision, *, downgrade=False):
    config = _migration_config()
    config.attributes["connection"] = connection
    if downgrade:
        command.downgrade(config, revision)
    else:
        command.upgrade(config, revision)


def _migrate(engine, revision, *, downgrade=False):
    with engine.connect() as connection:
        _migrate_connection(
            connection,
            revision,
            downgrade=downgrade,
        )


def _engine(path: Path):
    engine = create_engine(f"sqlite:///{path.as_posix()}")

    @event.listens_for(engine, "connect")
    def configure(connection, _record):
        connection.execute("PRAGMA foreign_keys=ON")
        connection.execute("PRAGMA busy_timeout=5000")

    return engine


def _seed_old_channel_data(engine):
    connector_id = uuid4()
    timestamp = NOW.replace(tzinfo=None).isoformat(sep=" ")
    with engine.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO channel_connectors "
                "(id, channel_type, enabled, bot_id, secret_target, "
                "created_at, updated_at) VALUES "
                "(:id, 'wecom', 1, 'legacy-bot', "
                "'RemoteAgent/Channels/WeCom/legacy', :now, :now)"
            ),
            {
                "id": connector_id.hex,
                "now": timestamp,
            },
        )
    with Session(engine, expire_on_commit=False) as db:
        user = User(
            username="migration-user",
            display_name="Migration User",
            status="active",
            role="user",
        )
        db.add(user)
        db.flush()
        identity = ChannelIdentity(
            connector_id=connector_id,
            platform_user_id="legacy-platform-user",
            user_id=user.id,
        )
        db.add(identity)
        db.flush()
        inbound = ChannelInboundMessage(
            connector_id=connector_id,
            identity_id=identity.id,
            platform_message_id="legacy-message",
            command_status="completed",
        )
        db.add(inbound)
        db.commit()
        user_id = user.id
        identity_id = identity.id
        inbound_id = inbound.id

    metadata = MetaData()
    outbox_table = Table(
        "channel_outbox_messages",
        metadata,
        autoload_with=engine,
    )
    outbox_id = uuid4()
    with engine.begin() as connection:
        connection.execute(
            outbox_table.insert().values(
                id=outbox_id.hex,
                connector_id=connector_id.hex,
                identity_id=identity_id.hex,
                message_kind="legacy_response",
                dedupe_key="legacy-response",
                source_inbound_message_id=inbound_id.hex,
                source_task_event_id=None,
                task_id=None,
                payload_summary="legacy payload",
                status="pending",
                attempt_count=0,
                created_at=NOW.replace(tzinfo=None),
                updated_at=NOW.replace(tzinfo=None),
            )
        )
    return connector_id, outbox_id


def _database_snapshot(engine):
    inspector = inspect(engine)
    tables = set(inspector.get_table_names())
    with engine.connect() as connection:
        schema = [
            tuple(row)
            for row in connection.execute(
                text(
                    "SELECT type, name, tbl_name, sql "
                    "FROM sqlite_master "
                    "WHERE name NOT LIKE 'sqlite_%' "
                    "ORDER BY type, name"
                )
            )
        ]
        rows = {}
        for table in _CHANNEL_TABLES:
            if table not in tables:
                continue
            rows[table] = [
                tuple(row)
                for row in connection.exec_driver_sql(
                    f"SELECT * FROM {table} ORDER BY id"
                )
            ]
        revision = connection.execute(
            text("SELECT version_num FROM alembic_version")
        ).scalar_one()
        return {
            "schema": schema,
            "rows": rows,
            "revision": revision,
            "foreign_keys": connection.execute(
                text("PRAGMA foreign_keys")
            ).scalar_one(),
            "defer_foreign_keys": connection.execute(
                text("PRAGMA defer_foreign_keys")
            ).scalar_one(),
        }


def _assert_upgrade_applied(engine, connector_id, outbox_id):
    with engine.connect() as connection:
        assert connection.execute(
            text("SELECT version_num FROM alembic_version")
        ).scalar_one() == WECOM_APP_REVISION
        columns = {
            row[1]
            for row in connection.exec_driver_sql(
                "PRAGMA table_info(channel_connectors)"
            )
        }
        outbox_columns = {
            row[1]
            for row in connection.exec_driver_sql(
                "PRAGMA table_info(channel_outbox_messages)"
            )
        }
        assert {
            "corp_id",
            "agent_id",
            "callback_key",
            "credential_provisioning_status",
        } <= columns
        assert "message_type" in outbox_columns
        assert "channel_callback_inbox" in set(
            inspect(engine).get_table_names()
        )
        assert connection.execute(
            text(
                "SELECT COUNT(*) FROM channel_connectors WHERE id=:id"
            ),
            {"id": connector_id.hex},
        ).scalar_one() == 1
        assert connection.execute(
            text(
                "SELECT message_type FROM channel_outbox_messages "
                "WHERE id=:id"
            ),
            {"id": outbox_id.hex},
        ).scalar_one() == "markdown"
        assert connection.execute(
            text("PRAGMA foreign_keys")
        ).scalar_one() == 1
        assert connection.execute(
            text("PRAGMA defer_foreign_keys")
        ).scalar_one() == 0


def test_upgrade_preserves_wecom_and_defaults_outbox_to_markdown(
    tmp_path,
):
    engine = _engine(tmp_path / "preserve.db")
    try:
        _migrate(engine, BASE_CHANNEL_REVISION)
        connector_id, outbox_id = _seed_old_channel_data(engine)
        _migrate(engine, WECOM_APP_REVISION)

        with Session(engine, expire_on_commit=False) as db:
            connector = db.get(ChannelConnector, connector_id)
            assert connector is not None
            assert connector.channel_type == "wecom"
            assert connector.bot_id == "legacy-bot"
            assert connector.secret_target == (
                "RemoteAgent/Channels/WeCom/legacy"
            )
            assert connector.corp_id is None
            assert connector.callback_key is None
            assert connector.credential_provisioning_status is None
            outbox = db.get(ChannelOutboxMessage, outbox_id)
            assert outbox is not None
            assert outbox.message_type == "markdown"
    finally:
        engine.dispose()


@pytest.mark.parametrize(
    "guard",
    ["wecom_app", "callback_inbox", "text_outbox"],
)
def test_downgrade_guards_before_any_ddl(tmp_path, guard):
    engine = _engine(tmp_path / f"guard-{guard}.db")
    try:
        _migrate(engine, BASE_CHANNEL_REVISION)
        connector_id, outbox_id = _seed_old_channel_data(engine)
        _migrate(engine, WECOM_APP_REVISION)
        with Session(engine, expire_on_commit=False) as db:
            if guard == "wecom_app":
                db.add(
                    ChannelConnector(
                        id=uuid4(),
                        channel_type="wecom_app",
                        enabled=False,
                        bot_id=None,
                        secret_target=None,
                        corp_id="guard-corp",
                        agent_id=99,
                        callback_key="G" * 43,
                        credential_provisioning_status="configured",
                        credential_provisioning_operation_id=uuid4(),
                        credential_provisioning_started_at=NOW,
                    )
                )
            elif guard == "callback_inbox":
                db.add(
                    ChannelCallbackInboxMessage(
                        connector_id=connector_id,
                        platform_message_id="12345",
                        platform_user_id="alice",
                        platform_conversation_id=None,
                        conversation_type="direct",
                        message_type="text",
                        text_content="hello",
                        received_at=NOW,
                        status="received",
                        attempt_count=0,
                    )
                )
            else:
                outbox = db.get(ChannelOutboxMessage, outbox_id)
                outbox.message_type = "text"
            db.commit()

        before_columns = {
            item["name"]
            for item in inspect(engine).get_columns("channel_connectors")
        }
        before_tables = set(inspect(engine).get_table_names())
        with pytest.raises(RuntimeError, match="Cannot downgrade Phase 4B"):
            _migrate(
                engine,
                BASE_CHANNEL_REVISION,
                downgrade=True,
            )

        after_columns = {
            item["name"]
            for item in inspect(engine).get_columns("channel_connectors")
        }
        assert after_columns == before_columns
        assert "channel_callback_inbox" in before_tables
        assert "channel_callback_inbox" in set(
            inspect(engine).get_table_names()
        )
        with engine.connect() as connection:
            assert connection.execute(
                text("SELECT version_num FROM alembic_version")
            ).scalar_one() == WECOM_APP_REVISION
    finally:
        engine.dispose()


def test_downgrade_reupgrade_without_new_domain_data(tmp_path):
    engine = _engine(tmp_path / "roundtrip.db")
    try:
        _migrate(engine, BASE_CHANNEL_REVISION)
        connector_id, outbox_id = _seed_old_channel_data(engine)
        _migrate(engine, WECOM_APP_REVISION)
        _migrate(engine, BASE_CHANNEL_REVISION, downgrade=True)
        with engine.connect() as connection:
            assert connection.execute(
                text("SELECT version_num FROM alembic_version")
            ).scalar_one() == BASE_CHANNEL_REVISION
        _migrate(engine, WECOM_APP_REVISION)
        with Session(engine, expire_on_commit=False) as db:
            connector = db.get(ChannelConnector, connector_id)
            outbox = db.get(ChannelOutboxMessage, outbox_id)
            assert connector is not None
            assert connector.bot_id == "legacy-bot"
            assert outbox is not None
            assert outbox.message_type == "markdown"
    finally:
        engine.dispose()


def test_migration_preserves_original_foreign_keys_off_setting(tmp_path):
    engine = create_engine(
        f"sqlite:///{(tmp_path / 'foreign-keys-off.db').as_posix()}"
    )

    @event.listens_for(engine, "connect")
    def configure(connection, _record):
        connection.execute("PRAGMA foreign_keys=OFF")
        connection.execute("PRAGMA busy_timeout=5000")

    try:
        _migrate(engine, BASE_CHANNEL_REVISION)
        _seed_old_channel_data(engine)
        _migrate(engine, WECOM_APP_REVISION)
        with engine.connect() as connection:
            assert connection.execute(
                text("PRAGMA foreign_keys")
            ).scalar_one() == 0
            assert connection.execute(
                text("PRAGMA defer_foreign_keys")
            ).scalar_one() == 0
    finally:
        engine.dispose()


@pytest.mark.parametrize(
    "failure_point",
    ["connector_batch", "outbox_rebuild", "callback_index"],
)
def test_upgrade_failure_rolls_back_all_ddl_and_can_retry(
    tmp_path,
    monkeypatch,
    failure_point,
):
    engine = _engine(tmp_path / f"upgrade-{failure_point}.db")
    try:
        _migrate(engine, BASE_CHANNEL_REVISION)
        connector_id, outbox_id = _seed_old_channel_data(engine)
        before = _database_snapshot(engine)

        if failure_point == "connector_batch":
            original = alembic_op.batch_alter_table
            calls = 0

            def fail_second_batch(*args, **kwargs):
                nonlocal calls
                calls += 1
                if calls == 2:
                    raise RuntimeError("injected after connector batch")
                return original(*args, **kwargs)

            with monkeypatch.context() as patch:
                patch.setattr(
                    alembic_op,
                    "batch_alter_table",
                    fail_second_batch,
                )
                with pytest.raises(
                    RuntimeError,
                    match="injected after connector batch",
                ):
                    _migrate(engine, WECOM_APP_REVISION)
        elif failure_point == "outbox_rebuild":

            def fail_during_outbox_rebuild(
                _connection,
                _cursor,
                statement,
                _parameters,
                _context,
                _executemany,
            ):
                normalized = " ".join(statement.split()).upper()
                if normalized == "DROP TABLE CHANNEL_OUTBOX_MESSAGES":
                    raise RuntimeError("injected during outbox rebuild")

            event.listen(
                engine,
                "before_cursor_execute",
                fail_during_outbox_rebuild,
            )
            try:
                with pytest.raises(
                    RuntimeError,
                    match="injected during outbox rebuild",
                ):
                    _migrate(engine, WECOM_APP_REVISION)
            finally:
                event.remove(
                    engine,
                    "before_cursor_execute",
                    fail_during_outbox_rebuild,
                )
        else:

            def fail_callback_index(*_args, **_kwargs):
                raise RuntimeError("injected after callback table creation")

            with monkeypatch.context() as patch:
                patch.setattr(
                    alembic_op,
                    "create_index",
                    fail_callback_index,
                )
                with pytest.raises(
                    RuntimeError,
                    match="injected after callback table creation",
                ):
                    _migrate(engine, WECOM_APP_REVISION)

        assert _database_snapshot(engine) == before

        _migrate(engine, WECOM_APP_REVISION)
        _assert_upgrade_applied(engine, connector_id, outbox_id)
    finally:
        engine.dispose()


@pytest.mark.parametrize(
    "failure_point",
    ["callback_drop", "outbox_rebuild"],
)
def test_downgrade_failure_rolls_back_all_ddl_and_can_retry(
    tmp_path,
    monkeypatch,
    failure_point,
):
    engine = _engine(tmp_path / f"downgrade-{failure_point}.db")
    try:
        _migrate(engine, BASE_CHANNEL_REVISION)
        connector_id, outbox_id = _seed_old_channel_data(engine)
        _migrate(engine, WECOM_APP_REVISION)
        before = _database_snapshot(engine)
        original = alembic_op.batch_alter_table

        if failure_point == "callback_drop":

            def fail_first_batch(*_args, **_kwargs):
                raise RuntimeError("injected after callback drop")

            with monkeypatch.context() as patch:
                patch.setattr(
                    alembic_op,
                    "batch_alter_table",
                    fail_first_batch,
                )
                with pytest.raises(
                    RuntimeError,
                    match="injected after callback drop",
                ):
                    _migrate(
                        engine,
                        BASE_CHANNEL_REVISION,
                        downgrade=True,
                    )
        else:
            calls = 0

            def fail_second_batch(*args, **kwargs):
                nonlocal calls
                calls += 1
                if calls == 2:
                    raise RuntimeError("injected after outbox rebuild")
                return original(*args, **kwargs)

            with monkeypatch.context() as patch:
                patch.setattr(
                    alembic_op,
                    "batch_alter_table",
                    fail_second_batch,
                )
                with pytest.raises(
                    RuntimeError,
                    match="injected after outbox rebuild",
                ):
                    _migrate(
                        engine,
                        BASE_CHANNEL_REVISION,
                        downgrade=True,
                    )

        assert _database_snapshot(engine) == before

        _migrate(
            engine,
            BASE_CHANNEL_REVISION,
            downgrade=True,
        )
        with engine.connect() as connection:
            assert connection.execute(
                text("SELECT version_num FROM alembic_version")
            ).scalar_one() == BASE_CHANNEL_REVISION
            assert "channel_callback_inbox" not in set(
                inspect(engine).get_table_names()
            )
            outbox_columns = {
                row[1]
                for row in connection.exec_driver_sql(
                    "PRAGMA table_info(channel_outbox_messages)"
                )
            }
            assert "message_type" not in outbox_columns
            assert connection.execute(
                text(
                    "SELECT COUNT(*) FROM channel_connectors WHERE id=:id"
                ),
                {"id": connector_id.hex},
            ).scalar_one() == 1
            assert connection.execute(
                text(
                    "SELECT COUNT(*) FROM channel_outbox_messages WHERE id=:id"
                ),
                {"id": outbox_id.hex},
            ).scalar_one() == 1
            assert connection.execute(
                text("PRAGMA foreign_keys")
            ).scalar_one() == 1
            assert connection.execute(
                text("PRAGMA defer_foreign_keys")
            ).scalar_one() == 0
    finally:
        engine.dispose()


@pytest.mark.parametrize("foreign_keys", [True, False])
def test_supplied_connection_restores_foreign_keys_before_return(
    tmp_path,
    foreign_keys,
):
    engine = create_engine(
        f"sqlite:///{(tmp_path / 'supplied-open.db').as_posix()}"
    )

    @event.listens_for(engine, "connect")
    def configure(connection, _record):
        connection.execute(
            f"PRAGMA foreign_keys={'ON' if foreign_keys else 'OFF'}"
        )
        connection.execute("PRAGMA busy_timeout=5000")

    expected = 1 if foreign_keys else 0
    try:
        _migrate(engine, BASE_CHANNEL_REVISION)
        connector_id, outbox_id = _seed_old_channel_data(engine)
        with engine.connect() as connection:
            raw = connection.connection.driver_connection
            assert raw.execute("PRAGMA foreign_keys").fetchone()[0] == expected

            _migrate_connection(connection, WECOM_APP_REVISION)
            assert raw.execute("PRAGMA foreign_keys").fetchone()[0] == expected
            assert raw.execute("PRAGMA foreign_key_check").fetchall() == []

            _migrate_connection(
                connection,
                BASE_CHANNEL_REVISION,
                downgrade=True,
            )
            assert raw.execute("PRAGMA foreign_keys").fetchone()[0] == expected

            _migrate_connection(connection, WECOM_APP_REVISION)
            assert raw.execute("PRAGMA foreign_keys").fetchone()[0] == expected

        with engine.connect() as reused:
            assert reused.execute(
                text("PRAGMA foreign_keys")
            ).scalar_one() == expected
            assert reused.execute(
                text(
                    "SELECT COUNT(*) FROM channel_connectors WHERE id=:id"
                ),
                {"id": connector_id.hex},
            ).scalar_one() == 1
            assert reused.execute(
                text(
                    "SELECT message_type FROM channel_outbox_messages "
                    "WHERE id=:id"
                ),
                {"id": outbox_id.hex},
            ).scalar_one() == "markdown"
    finally:
        engine.dispose()


def test_multi_revision_restores_before_next_revision(tmp_path):
    engine = _engine(tmp_path / "multi-revision.db")
    try:
        _migrate(engine, "a8f3c2d9e4b1")
        with engine.connect() as connection:
            raw = connection.connection.driver_connection
            _migrate_connection(connection, WECOM_APP_REVISION)
            assert raw.execute("PRAGMA foreign_keys").fetchone()[0] == 1

            trace = []
            raw.set_trace_callback(
                lambda statement: trace.append(
                    " ".join(statement.split()).upper()
                )
            )
            try:
                _migrate_connection(
                    connection,
                    "a8f3c2d9e4b1",
                    downgrade=True,
                )
            finally:
                raw.set_trace_callback(None)

            assert raw.execute("PRAGMA foreign_keys").fetchone()[0] == 1
            restore_index = max(
                index
                for index, statement in enumerate(trace)
                if statement.startswith("PRAGMA FOREIGN_KEYS=ON")
            )
            next_revision_index = next(
                index
                for index, statement in enumerate(trace)
                if statement == "DROP TABLE CHANNEL_INBOUND_MESSAGES"
            )
            assert restore_index < next_revision_index
    finally:
        engine.dispose()


def test_existing_physical_transaction_is_rejected_unchanged(tmp_path):
    engine = _engine(tmp_path / "existing-transaction.db")
    try:
        _migrate(engine, BASE_CHANNEL_REVISION)
        marker_id = uuid4().hex
        timestamp = NOW.replace(tzinfo=None).isoformat(sep=" ")
        with engine.connect() as connection:
            raw = connection.connection.driver_connection
            raw.execute("BEGIN")
            raw.execute(
                "INSERT INTO channel_connectors "
                "(id, channel_type, enabled, bot_id, secret_target, "
                "created_at, updated_at) "
                "VALUES (?, 'wecom', 0, 'existing-tx-marker', "
                "'RemoteAgent/Channels/WeCom/marker', ?, ?)",
                (marker_id, timestamp, timestamp),
            )

            with pytest.raises(
                RuntimeError,
                match="existing physical transaction",
            ):
                _migrate_connection(connection, WECOM_APP_REVISION)

            assert raw.in_transaction is True
            assert raw.execute("PRAGMA foreign_keys").fetchone()[0] == 1
            assert raw.execute(
                "SELECT COUNT(*) FROM channel_connectors WHERE id=?",
                (marker_id,),
            ).fetchone()[0] == 1
            assert raw.execute(
                "SELECT COUNT(*) FROM sqlite_master "
                "WHERE name='channel_callback_inbox'"
            ).fetchone()[0] == 0
            raw.rollback()

        with engine.connect() as verify:
            assert verify.execute(
                text(
                    "SELECT COUNT(*) FROM channel_connectors WHERE id=:id"
                ),
                {"id": marker_id},
            ).scalar_one() == 0
            assert verify.execute(
                text("SELECT version_num FROM alembic_version")
            ).scalar_one() == BASE_CHANNEL_REVISION
    finally:
        engine.dispose()


def test_existing_sqlalchemy_transaction_is_rejected_unchanged(tmp_path):
    engine = _engine(tmp_path / "existing-sqlalchemy-transaction.db")
    try:
        _migrate(engine, BASE_CHANNEL_REVISION)
        marker_id = uuid4().hex
        timestamp = NOW.replace(tzinfo=None).isoformat(sep=" ")
        with engine.begin() as connection:
            connection.execute(
                text(
                    "INSERT INTO channel_connectors "
                    "(id, channel_type, enabled, bot_id, secret_target, "
                    "created_at, updated_at) "
                    "VALUES (:id, 'wecom', 0, 'sqlalchemy-tx-marker', "
                    "'RemoteAgent/Channels/WeCom/marker', :now, :now)"
                ),
                {
                    "id": marker_id,
                    "now": timestamp,
                },
            )

            with pytest.raises(
                RuntimeError,
                match="existing SQLAlchemy transaction",
            ):
                _migrate_connection(connection, WECOM_APP_REVISION)

            assert connection.in_transaction() is True
            assert connection.execute(
                text(
                    "SELECT COUNT(*) FROM channel_connectors WHERE id=:id"
                ),
                {"id": marker_id},
            ).scalar_one() == 1
            connection.rollback()

        with engine.connect() as verify:
            assert verify.execute(
                text(
                    "SELECT COUNT(*) FROM channel_connectors WHERE id=:id"
                ),
                {"id": marker_id},
            ).scalar_one() == 0
            assert verify.execute(
                text("SELECT version_num FROM alembic_version")
            ).scalar_one() == BASE_CHANNEL_REVISION
    finally:
        engine.dispose()


def test_revision_update_failure_rolls_back_and_can_retry(tmp_path):
    engine = _engine(tmp_path / "revision-update-failure.db")
    try:
        _migrate(engine, BASE_CHANNEL_REVISION)
        connector_id, outbox_id = _seed_old_channel_data(engine)
        before = _database_snapshot(engine)

        def fail_revision_update(
            _connection,
            _cursor,
            statement,
            _parameters,
            _context,
            _executemany,
        ):
            if "UPDATE ALEMBIC_VERSION" in " ".join(
                statement.split()
            ).upper():
                raise RuntimeError("injected revision update failure")

        event.listen(
            engine,
            "before_cursor_execute",
            fail_revision_update,
        )
        try:
            with pytest.raises(
                RuntimeError,
                match="injected revision update failure",
            ):
                _migrate(engine, WECOM_APP_REVISION)
        finally:
            event.remove(
                engine,
                "before_cursor_execute",
                fail_revision_update,
            )

        assert _database_snapshot(engine) == before
        _migrate(engine, WECOM_APP_REVISION)
        _assert_upgrade_applied(engine, connector_id, outbox_id)
    finally:
        engine.dispose()


def test_commit_stage_failure_rolls_back_and_can_retry(tmp_path):
    engine = _engine(tmp_path / "commit-stage-failure.db")
    try:
        _migrate(engine, BASE_CHANNEL_REVISION)
        connector_id, outbox_id = _seed_old_channel_data(engine)
        before = _database_snapshot(engine)

        commit_error = RuntimeError("injected commit failure")

        def fail_commit(_connection):
            raise commit_error

        event.listen(engine, "commit", fail_commit)
        try:
            with pytest.raises(RuntimeError) as caught:
                _migrate(engine, WECOM_APP_REVISION)
        finally:
            event.remove(engine, "commit", fail_commit)

        assert caught.value.error_code == (
            "commit_failed_transaction_rolled_back"
        )
        assert caught.value.transaction_state == "rolled_back"
        assert caught.value.original_error is commit_error
        assert caught.value.connection_invalidated is False
        assert _database_snapshot(engine) == before
        _migrate(engine, WECOM_APP_REVISION)
        _assert_upgrade_applied(engine, connector_id, outbox_id)
    finally:
        engine.dispose()


def test_commit_preflight_foreign_key_check_rolls_back(tmp_path):
    engine = _engine(tmp_path / "commit-fk-check.db")
    try:
        _migrate(engine, BASE_CHANNEL_REVISION)
        connector_id, outbox_id = _seed_old_channel_data(engine)
        before = _database_snapshot(engine)
        injected = False

        def insert_invalid_row(
            connection,
            _cursor,
            statement,
            _parameters,
            _context,
            _executemany,
        ):
            nonlocal injected
            normalized = " ".join(statement.split())
            if (
                not injected
                and normalized.startswith(
                    "CREATE INDEX ix_channel_callback_inbox_claim"
                )
            ):
                injected = True
                raw = connection.connection.driver_connection
                raw.execute(
                    "INSERT INTO channel_callback_inbox "
                    "(id, connector_id, platform_message_id, "
                    "platform_user_id, text_content, received_at, "
                    "created_at, updated_at) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        uuid4().hex,
                        uuid4().hex,
                        "9001",
                        "invalid-owner",
                        "invalid foreign key",
                        NOW.replace(tzinfo=None).isoformat(sep=" "),
                        NOW.replace(tzinfo=None).isoformat(sep=" "),
                        NOW.replace(tzinfo=None).isoformat(sep=" "),
                    ),
                )

        event.listen(
            engine,
            "after_cursor_execute",
            insert_invalid_row,
        )
        try:
            with pytest.raises(
                RuntimeError,
                match="foreign_key_check failed",
            ):
                _migrate(engine, WECOM_APP_REVISION)
        finally:
            event.remove(
                engine,
                "after_cursor_execute",
                insert_invalid_row,
            )

        assert injected is True
        assert _database_snapshot(engine) == before
        _migrate(engine, WECOM_APP_REVISION)
        _assert_upgrade_applied(engine, connector_id, outbox_id)
    finally:
        engine.dispose()


class _RestoreFailConnection(sqlite3.Connection):
    fail_restore = False

    def execute(self, sql, *args, **kwargs):
        normalized = " ".join(sql.split()).upper()
        if self.fail_restore and normalized == "PRAGMA FOREIGN_KEYS=ON":
            raise sqlite3.OperationalError("injected foreign_keys restore failure")
        return super().execute(sql, *args, **kwargs)


def test_restore_failure_reports_committed_migration_and_invalidates(tmp_path):
    database_path = tmp_path / "restore-failure.db"
    created = []

    def connect():
        connection = _RestoreFailConnection(database_path)
        created.append(connection)
        return connection

    engine = create_engine("sqlite://", creator=connect)

    @event.listens_for(engine, "connect")
    def configure(connection, _record):
        connection.execute("PRAGMA foreign_keys=ON")
        connection.execute("PRAGMA busy_timeout=5000")

    def enable_restore_failure(
        connection,
        _cursor,
        statement,
        _parameters,
        _context,
        _executemany,
    ):
        if " ".join(statement.split()).startswith(
            "CREATE INDEX ix_channel_callback_inbox_claim"
        ):
            connection.connection.driver_connection.fail_restore = True

    try:
        _migrate(engine, BASE_CHANNEL_REVISION)
        connection_count = len(created)
        event.listen(
            engine,
            "after_cursor_execute",
            enable_restore_failure,
        )
        try:
            with pytest.raises(
                RuntimeError,
                match="migration committed but foreign_keys restoration failed",
            ):
                _migrate(engine, WECOM_APP_REVISION)
        finally:
            event.remove(
                engine,
                "after_cursor_execute",
                enable_restore_failure,
            )

        with engine.connect() as verify:
            assert len(created) > connection_count
            assert verify.execute(
                text("PRAGMA foreign_keys")
            ).scalar_one() == 1
            assert verify.execute(
                text("SELECT version_num FROM alembic_version")
            ).scalar_one() == WECOM_APP_REVISION
    finally:
        engine.dispose()


def test_restore_failure_reports_rolled_back_migration_and_invalidates(
    tmp_path,
    monkeypatch,
):
    database_path = tmp_path / "rollback-restore-failure.db"
    created = []

    def connect():
        connection = _RestoreFailConnection(database_path)
        created.append(connection)
        return connection

    engine = create_engine("sqlite://", creator=connect)

    @event.listens_for(engine, "connect")
    def configure(connection, _record):
        connection.execute("PRAGMA foreign_keys=ON")
        connection.execute("PRAGMA busy_timeout=5000")

    def enable_restore_failure(
        connection,
        _cursor,
        statement,
        _parameters,
        _context,
        _executemany,
    ):
        if " ".join(statement.split()).startswith(
            "CREATE TABLE channel_callback_inbox"
        ):
            connection.connection.driver_connection.fail_restore = True

    def fail_callback_index(*_args, **_kwargs):
        raise RuntimeError("injected index failure")

    try:
        _migrate(engine, BASE_CHANNEL_REVISION)
        connection_count = len(created)
        event.listen(
            engine,
            "after_cursor_execute",
            enable_restore_failure,
        )
        monkeypatch.setattr(
            alembic_op,
            "create_index",
            fail_callback_index,
        )
        try:
            with pytest.raises(
                RuntimeError,
                match=(
                    "migration rolled back but "
                    "foreign_keys restoration failed"
                ),
            ):
                _migrate(engine, WECOM_APP_REVISION)
        finally:
            event.remove(
                engine,
                "after_cursor_execute",
                enable_restore_failure,
            )

        with engine.connect() as verify:
            assert len(created) > connection_count
            assert verify.execute(
                text("PRAGMA foreign_keys")
            ).scalar_one() == 1
            assert verify.execute(
                text("SELECT version_num FROM alembic_version")
            ).scalar_one() == BASE_CHANNEL_REVISION
            assert "channel_callback_inbox" not in set(
                inspect(engine).get_table_names()
            )
    finally:
        engine.dispose()


class _RollbackFailConnection(sqlite3.Connection):
    fail_rollback = False
    rollback_calls = 0
    guarded_pragma_calls = 0

    def rollback(self):
        if self.fail_rollback:
            self.rollback_calls += 1
            raise sqlite3.OperationalError("injected rollback failure")
        return super().rollback()

    def execute(self, sql, *args, **kwargs):
        normalized = " ".join(sql.split()).upper()
        if self.fail_rollback and normalized in {
            "PRAGMA FOREIGN_KEYS=ON",
            "PRAGMA FOREIGN_KEYS=OFF",
        }:
            self.guarded_pragma_calls += 1
        return super().execute(sql, *args, **kwargs)


def _exception_chain_contains(error, text):
    seen = set()
    current = error
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        if text in str(current):
            return True
        current = current.__cause__ or current.__context__
    return False


def test_rollback_failure_after_migration_error_invalidates_connection(
    tmp_path,
    monkeypatch,
):
    database_path = tmp_path / "migration-rollback-failure.db"
    created = []

    def connect():
        connection = _RollbackFailConnection(database_path)
        created.append(connection)
        return connection

    engine = create_engine("sqlite://", creator=connect)

    @event.listens_for(engine, "connect")
    def configure(connection, _record):
        connection.execute("PRAGMA foreign_keys=ON")
        connection.execute("PRAGMA busy_timeout=5000")

    def enable_rollback_failure(
        connection,
        _cursor,
        statement,
        _parameters,
        _context,
        _executemany,
    ):
        if " ".join(statement.split()).startswith(
            "CREATE TABLE channel_callback_inbox"
        ):
            connection.connection.driver_connection.fail_rollback = True

    def fail_callback_index(*_args, **_kwargs):
        raise RuntimeError("injected migration failure")

    try:
        _migrate(engine, BASE_CHANNEL_REVISION)
        connection_count = len(created)
        event.listen(
            engine,
            "after_cursor_execute",
            enable_rollback_failure,
        )
        monkeypatch.setattr(
            alembic_op,
            "create_index",
            fail_callback_index,
        )
        try:
            with engine.connect() as connection:
                raw = connection.connection.driver_connection
                with pytest.raises(RuntimeError) as caught:
                    _migrate_connection(connection, WECOM_APP_REVISION)

                assert caught.value.error_code == (
                    "transaction_state_unconfirmed"
                )
                assert caught.value.transaction_state == "unconfirmed"
                assert caught.value.connection_invalidated is True
                assert caught.value.isolation_state == "invalidated"
                assert caught.value.rollback_error is not None
                assert caught.value.isolation_error is None
                assert caught.value.restoration_error is None
                assert _exception_chain_contains(
                    caught.value.original_error,
                    "injected migration failure",
                )
                assert raw.guarded_pragma_calls == 0
                assert raw.rollback_calls >= 1
        finally:
            event.remove(
                engine,
                "after_cursor_execute",
                enable_rollback_failure,
            )

        with engine.connect() as verify:
            assert len(created) > connection_count
            assert verify.execute(
                text("PRAGMA foreign_keys")
            ).scalar_one() == 1
            assert verify.execute(
                text("SELECT version_num FROM alembic_version")
            ).scalar_one() == BASE_CHANNEL_REVISION
            assert "channel_callback_inbox" not in set(
                inspect(engine).get_table_names()
            )
    finally:
        engine.dispose()


def test_commit_and_rollback_failure_reports_unconfirmed_and_invalidates(
    tmp_path,
):
    database_path = tmp_path / "commit-rollback-failure.db"
    created = []

    def connect():
        connection = _RollbackFailConnection(database_path)
        created.append(connection)
        return connection

    engine = create_engine("sqlite://", creator=connect)

    @event.listens_for(engine, "connect")
    def configure(connection, _record):
        connection.execute("PRAGMA foreign_keys=ON")
        connection.execute("PRAGMA busy_timeout=5000")

    commit_error = RuntimeError("injected commit failure")

    def fail_commit(connection):
        connection.connection.driver_connection.fail_rollback = True
        raise commit_error

    try:
        _migrate(engine, BASE_CHANNEL_REVISION)
        connection_count = len(created)
        event.listen(engine, "commit", fail_commit)
        try:
            with engine.connect() as connection:
                raw = connection.connection.driver_connection
                with pytest.raises(RuntimeError) as caught:
                    _migrate_connection(connection, WECOM_APP_REVISION)

                assert caught.value.error_code == (
                    "transaction_state_unconfirmed"
                )
                assert caught.value.transaction_state == "unconfirmed"
                assert caught.value.connection_invalidated is True
                assert caught.value.isolation_state == "invalidated"
                assert caught.value.original_error is commit_error
                assert isinstance(
                    caught.value.rollback_error,
                    sqlite3.OperationalError,
                )
                assert caught.value.isolation_error is None
                assert caught.value.restoration_error is None
                assert raw.guarded_pragma_calls == 0
        finally:
            event.remove(engine, "commit", fail_commit)

        with engine.connect() as verify:
            assert len(created) > connection_count
            assert verify.execute(
                text("PRAGMA foreign_keys")
            ).scalar_one() == 1
            assert verify.execute(
                text("SELECT version_num FROM alembic_version")
            ).scalar_one() == BASE_CHANNEL_REVISION
            assert "channel_callback_inbox" not in set(
                inspect(engine).get_table_names()
            )
    finally:
        engine.dispose()


def test_connection_isolation_failure_is_not_reported_as_success(
    tmp_path,
    monkeypatch,
):
    database_path = tmp_path / "isolation-failure.db"

    def connect():
        return _RollbackFailConnection(database_path)

    engine = create_engine("sqlite://", creator=connect)

    @event.listens_for(engine, "connect")
    def configure(connection, _record):
        connection.execute("PRAGMA foreign_keys=ON")
        connection.execute("PRAGMA busy_timeout=5000")

    commit_error = RuntimeError("injected commit failure")
    isolation_error = RuntimeError("injected isolation failure")

    def fail_commit(connection):
        connection.connection.driver_connection.fail_rollback = True
        raise commit_error

    def fail_invalidate(_connection):
        raise isolation_error

    try:
        _migrate(engine, BASE_CHANNEL_REVISION)
        event.listen(engine, "commit", fail_commit)
        try:
            with engine.connect() as connection:
                raw = connection.connection.driver_connection
                with monkeypatch.context() as patch:
                    patch.setattr(
                        Connection,
                        "invalidate",
                        fail_invalidate,
                    )
                    with pytest.raises(RuntimeError) as caught:
                        _migrate_connection(connection, WECOM_APP_REVISION)

                assert caught.value.error_code == (
                    "transaction_state_unconfirmed"
                )
                assert caught.value.transaction_state == "unconfirmed"
                assert caught.value.connection_invalidated is False
                assert caught.value.isolation_state == "failed"
                assert caught.value.original_error is commit_error
                assert isinstance(
                    caught.value.rollback_error,
                    sqlite3.OperationalError,
                )
                assert caught.value.isolation_error is isolation_error
                assert "connection isolation failed" in str(caught.value)
                assert "connection invalidated" not in str(caught.value)
                assert raw.guarded_pragma_calls == 0
                raw.fail_rollback = False
        finally:
            event.remove(engine, "commit", fail_commit)
    finally:
        engine.dispose()


class _CommitThenRaiseConnection(sqlite3.Connection):
    arm_after_commit_error = False
    fail_restore = False
    after_commit_error = None
    restore_error = None

    def commit(self):
        super().commit()
        if self.arm_after_commit_error:
            self.arm_after_commit_error = False
            raise self.after_commit_error
        return None

    def execute(self, sql, *args, **kwargs):
        normalized = " ".join(sql.split()).upper()
        if self.fail_restore and normalized == "PRAGMA FOREIGN_KEYS=ON":
            raise self.restore_error
        return super().execute(sql, *args, **kwargs)


@pytest.mark.parametrize("restore_fails", [False, True])
def test_commit_after_physical_success_is_unconfirmed(
    tmp_path,
    restore_fails,
):
    database_path = tmp_path / f"commit-after-success-{restore_fails}.db"
    created = []
    commit_error = RuntimeError("raised after physical commit")
    restore_error = sqlite3.OperationalError("restore after commit failed")

    def connect():
        connection = _CommitThenRaiseConnection(database_path)
        connection.after_commit_error = commit_error
        connection.restore_error = restore_error
        created.append(connection)
        return connection

    engine = create_engine("sqlite://", creator=connect)

    @event.listens_for(engine, "connect")
    def configure(connection, _record):
        connection.execute("PRAGMA foreign_keys=ON")
        connection.execute("PRAGMA busy_timeout=5000")

    def arm_after_commit(
        connection,
        _cursor,
        statement,
        _parameters,
        _context,
        _executemany,
    ):
        if " ".join(statement.split()).upper().startswith(
            "UPDATE ALEMBIC_VERSION"
        ):
            raw = connection.connection.driver_connection
            raw.arm_after_commit_error = True
            raw.fail_restore = restore_fails

    try:
        _migrate(engine, BASE_CHANNEL_REVISION)
        connection_count = len(created)
        event.listen(
            engine,
            "after_cursor_execute",
            arm_after_commit,
        )
        try:
            with engine.connect() as connection:
                raw = connection.connection.driver_connection
                with pytest.raises(RuntimeError) as caught:
                    _migrate_connection(connection, WECOM_APP_REVISION)

                assert caught.value.error_code == (
                    "transaction_state_unconfirmed"
                )
                assert caught.value.transaction_state == "unconfirmed"
                assert caught.value.original_error is commit_error
                if restore_fails:
                    assert caught.value.restoration_error is restore_error
                    assert caught.value.connection_invalidated is True
                    assert caught.value.isolation_state == "invalidated"
                else:
                    assert caught.value.restoration_error is None
                    assert caught.value.connection_invalidated is False
                    assert raw.execute(
                        "PRAGMA foreign_keys"
                    ).fetchone()[0] == 1
        finally:
            event.remove(
                engine,
                "after_cursor_execute",
                arm_after_commit,
            )

        with engine.connect() as verify:
            if restore_fails:
                assert len(created) > connection_count
            assert verify.execute(
                text("SELECT version_num FROM alembic_version")
            ).scalar_one() == WECOM_APP_REVISION
            assert "channel_callback_inbox" in set(
                inspect(engine).get_table_names()
            )
            assert verify.execute(
                text("PRAGMA foreign_keys")
            ).scalar_one() == 1
    finally:
        engine.dispose()


def test_invalidation_then_raise_records_actual_invalidated_state(
    tmp_path,
    monkeypatch,
):
    database_path = tmp_path / "invalidate-then-raise.db"

    def connect():
        return _RollbackFailConnection(database_path)

    engine = create_engine("sqlite://", creator=connect)

    @event.listens_for(engine, "connect")
    def configure(connection, _record):
        connection.execute("PRAGMA foreign_keys=ON")
        connection.execute("PRAGMA busy_timeout=5000")

    commit_error = RuntimeError("injected commit failure")
    isolation_error = RuntimeError("raised after invalidation")
    original_invalidate = Connection.invalidate

    def fail_commit(connection):
        connection.connection.driver_connection.fail_rollback = True
        raise commit_error

    def invalidate_then_raise(connection, *args, **kwargs):
        original_invalidate(connection, *args, **kwargs)
        raise isolation_error

    try:
        _migrate(engine, BASE_CHANNEL_REVISION)
        event.listen(engine, "commit", fail_commit)
        try:
            with engine.connect() as connection:
                raw = connection.connection.driver_connection
                with monkeypatch.context() as patch:
                    patch.setattr(
                        Connection,
                        "invalidate",
                        invalidate_then_raise,
                    )
                    with pytest.raises(RuntimeError) as caught:
                        _migrate_connection(connection, WECOM_APP_REVISION)

                assert caught.value.transaction_state == "unconfirmed"
                assert caught.value.connection_invalidated is True
                assert caught.value.isolation_state == "invalidated"
                assert caught.value.isolation_error is isolation_error
                assert "connection invalidated" in str(caught.value)
                assert "invalidation raised" in str(caught.value)
                assert connection.invalidated is True
                with pytest.raises(sqlite3.ProgrammingError):
                    raw.execute("SELECT 1")
        finally:
            event.remove(engine, "commit", fail_commit)
    finally:
        engine.dispose()


def test_unreadable_isolation_state_is_reported_unconfirmed(
    tmp_path,
    monkeypatch,
):
    database_path = tmp_path / "isolation-state-unconfirmed.db"

    def connect():
        return _RollbackFailConnection(database_path)

    engine = create_engine("sqlite://", creator=connect)

    @event.listens_for(engine, "connect")
    def configure(connection, _record):
        connection.execute("PRAGMA foreign_keys=ON")
        connection.execute("PRAGMA busy_timeout=5000")

    commit_error = RuntimeError("injected commit failure")
    state_error = RuntimeError("injected invalidated state failure")
    original_invalidated = Connection.invalidated
    armed = {"value": False}

    def fail_commit(connection):
        connection.connection.driver_connection.fail_rollback = True
        raise commit_error

    def noop_invalidate(_connection):
        armed["value"] = True

    def unreadable_invalidated(connection):
        if armed["value"]:
            raise state_error
        return original_invalidated.fget(connection)

    try:
        _migrate(engine, BASE_CHANNEL_REVISION)
        event.listen(engine, "commit", fail_commit)
        try:
            with engine.connect() as connection:
                raw = connection.connection.driver_connection
                with monkeypatch.context() as patch:
                    patch.setattr(
                        Connection,
                        "invalidate",
                        noop_invalidate,
                    )
                    patch.setattr(
                        Connection,
                        "invalidated",
                        property(unreadable_invalidated),
                    )
                    with pytest.raises(RuntimeError) as caught:
                        _migrate_connection(connection, WECOM_APP_REVISION)

                assert caught.value.transaction_state == "unconfirmed"
                assert caught.value.connection_invalidated is None
                assert caught.value.isolation_state == "unconfirmed"
                assert caught.value.isolation_error is None
                assert caught.value.isolation_state_error is state_error
                assert "connection isolation unconfirmed" in str(
                    caught.value
                )
                raw.fail_rollback = False
        finally:
            event.remove(engine, "commit", fail_commit)
    finally:
        engine.dispose()
