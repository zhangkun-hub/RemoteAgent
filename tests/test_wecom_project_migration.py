from pathlib import Path

from alembic import command
from alembic.config import Config
from sqlalchemy import create_engine, inspect, select
from sqlalchemy.orm import sessionmaker

from backend.settings import get_settings
from backend.storage.models import (
    ChannelConnector,
    ChannelIdentity,
    Project,
    RuntimeWriteGate,
    User,
)


def test_selected_project_migration_upgrade_downgrade_reupgrade(
    tmp_path,
    monkeypatch,
):
    database = tmp_path / "migration.db"
    url = f"sqlite:///{database.as_posix()}"
    monkeypatch.setenv("REMOTE_AGENT_DATABASE_URL", url)
    get_settings.cache_clear()
    config = Config(str(Path("alembic.ini").resolve()))
    try:
        command.upgrade(config, "head")
        engine = create_engine(url, connect_args={"check_same_thread": False})
        factory = sessionmaker(bind=engine, expire_on_commit=False)
        with factory() as db:
            user = User(
                username="migration",
                display_name="Migration",
                status="active",
            )
            db.add(user)
            db.commit()
            connector = ChannelConnector(
                channel_type="wecom",
                enabled=True,
                bot_id="migration-bot",
                secret_target="RemoteAgent/Channels/WeCom/migration",
            )
            db.add(connector)
            db.flush()
            project = Project(
                owner_id=user.id,
                name="MigrationProject",
                root_path=str(tmp_path / "project"),
                project_type="managed",
                description=None,
                status="active",
            )
            db.add(project)
            db.flush()
            identity = ChannelIdentity(
                connector_id=connector.id,
                platform_user_id="migration-user",
                user_id=user.id,
                selected_project_id=project.id,
            )
            db.add(identity)
            db.commit()
            identity_id = identity.id

        inspector = inspect(engine)
        with factory() as db:
            gate = db.get(RuntimeWriteGate, 1)
            assert gate is not None
            assert gate.state == "closed"
            assert gate.epoch == 0
        columns = {
            item["name"]: item
            for item in inspector.get_columns("channel_identities")
        }
        assert columns["selected_project_id"]["nullable"] is True
        assert any(
            item["column_names"] == ["selected_project_id"]
            for item in inspector.get_indexes("channel_identities")
        )
        assert any(
            item["constrained_columns"] == ["selected_project_id"]
            and item["referred_table"] == "projects"
            for item in inspector.get_foreign_keys("channel_identities")
        )

        command.downgrade(config, "c4f2b8d9a1e7")
        columns = {
            item["name"]
            for item in inspect(engine).get_columns("channel_identities")
        }
        assert "selected_project_id" not in columns

        command.upgrade(config, "head")
        inspector = inspect(engine)
        assert "selected_project_id" in {
            item["name"]
            for item in inspector.get_columns("channel_identities")
        }
        assert "runtime_write_gates" in inspect(engine).get_table_names()
        with factory() as db:
            identity = db.scalar(
                select(ChannelIdentity).where(
                    ChannelIdentity.id == identity_id
                )
            )
            assert identity is not None
            assert identity.selected_project_id is None
        engine.dispose()
    finally:
        get_settings.cache_clear()
