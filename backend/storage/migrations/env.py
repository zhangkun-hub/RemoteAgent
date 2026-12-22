"""Alembic migration environment."""

from logging.config import fileConfig
import sys

from alembic import context
from sqlalchemy import engine_from_config, event, pool

from backend.settings import get_settings
import backend.storage.models  # noqa: F401 - register all tables on shared metadata
from backend.storage.models.base import Base


config = context.config
if config.config_file_name is not None:
    fileConfig(config.config_file_name)

config.set_main_option("sqlalchemy.url", get_settings().database_url.replace("%", "%%"))
target_metadata = Base.metadata
_SQLITE_FOREIGN_KEYS_STATE = "_remoteagent_sqlite_foreign_keys"


class SQLiteMigrationRecoveryError(RuntimeError):
    def __init__(
        self,
        error_code: str,
        message: str,
        *,
        transaction_state: str,
        connection_invalidated: bool | None,
        original_error: BaseException | None = None,
        rollback_error: BaseException | None = None,
        restoration_error: BaseException | None = None,
        isolation_error: BaseException | None = None,
        isolation_state: str = "not_attempted",
        isolation_state_error: BaseException | None = None,
    ) -> None:
        self.error_code = error_code
        self.transaction_state = transaction_state
        self.connection_invalidated = connection_invalidated
        self.original_error = original_error
        self.rollback_error = rollback_error
        self.restoration_error = restoration_error
        self.isolation_error = isolation_error
        self.isolation_state = isolation_state
        self.isolation_state_error = isolation_state_error
        super().__init__(message)


def run_migrations_offline() -> None:
    context.configure(
        url=config.get_main_option("sqlalchemy.url"),
        target_metadata=target_metadata,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
    )
    with context.begin_transaction():
        context.run_migrations()


def run_migrations_online() -> None:
    supplied_connection = config.attributes.get("connection")
    if supplied_connection is not None:
        _run_with_connection(supplied_connection)
        return

    connectable = engine_from_config(
        config.get_section(config.config_ini_section, {}),
        prefix="sqlalchemy.",
        poolclass=pool.NullPool,
    )
    with connectable.connect() as connection:
        _run_with_connection(connection)


def _restore_sqlite_foreign_keys(
    connection,
    *,
    migration_committed: bool,
    original_error: BaseException | None = None,
) -> None:
    state = connection.info.pop(_SQLITE_FOREIGN_KEYS_STATE, None)
    if state is None:
        return

    raw = connection.connection.driver_connection
    commit_started = bool(state.get("commit_started"))
    transaction_state = (
        "committed" if migration_committed else "rolled_back"
    )
    if raw.in_transaction:
        try:
            raw.rollback()
        except BaseException as rollback_error:
            (
                invalidated,
                isolation_error,
                isolation_state,
                isolation_state_error,
            ) = _invalidate_sqlite_connection(
                connection,
            )
            isolation = _isolation_message(
                isolation_state,
                isolation_error,
            )
            raise SQLiteMigrationRecoveryError(
                "transaction_state_unconfirmed",
                "SQLite migration rollback failed; transaction state "
                f"unconfirmed; {isolation}",
                transaction_state="unconfirmed",
                connection_invalidated=invalidated,
                original_error=original_error,
                rollback_error=rollback_error,
                isolation_error=isolation_error,
                isolation_state=isolation_state,
                isolation_state_error=isolation_state_error,
            ) from rollback_error
        transaction_state = "rolled_back"
    elif commit_started and not migration_committed:
        transaction_state = "unconfirmed"

    original = bool(state["original"])
    try:
        raw.execute(f"PRAGMA foreign_keys={'ON' if original else 'OFF'}")
        actual = raw.execute("PRAGMA foreign_keys").fetchone()[0]
        if bool(actual) is not original:
            raise RuntimeError("foreign_keys restoration was not effective")
    except BaseException as restoration_error:
        (
            invalidated,
            isolation_error,
            isolation_state,
            isolation_state_error,
        ) = _invalidate_sqlite_connection(connection)
        phase = transaction_state.replace("_", " ")
        isolation = _isolation_message(
            isolation_state,
            isolation_error,
        )
        if transaction_state == "unconfirmed":
            error_code = "transaction_state_unconfirmed"
            message = (
                "SQLite migration transaction state unconfirmed but "
                f"foreign_keys restoration failed; {isolation}"
            )
        else:
            error_code = "foreign_keys_restoration_failed"
            message = (
                f"SQLite migration {phase} but foreign_keys restoration "
                f"failed; {isolation}"
            )
        raise SQLiteMigrationRecoveryError(
            error_code,
            message,
            transaction_state=transaction_state,
            connection_invalidated=invalidated,
            original_error=original_error,
            restoration_error=restoration_error,
            isolation_error=isolation_error,
            isolation_state=isolation_state,
            isolation_state_error=isolation_state_error,
        ) from restoration_error

    if transaction_state == "unconfirmed":
        raise SQLiteMigrationRecoveryError(
            "transaction_state_unconfirmed",
            "SQLite migration transaction state unconfirmed; "
            "foreign_keys restored",
            transaction_state="unconfirmed",
            connection_invalidated=False,
            original_error=original_error,
            isolation_state="not_attempted",
        ) from original_error
    if commit_started and not migration_committed:
        raise SQLiteMigrationRecoveryError(
            "commit_failed_transaction_rolled_back",
            "SQLite migration commit failed; transaction rolled back; "
            "foreign_keys restored",
            transaction_state="rolled_back",
            connection_invalidated=False,
            original_error=original_error,
            isolation_state="not_attempted",
        ) from original_error


def _invalidate_sqlite_connection(connection):
    isolation_error = None
    try:
        connection.invalidate()
    except BaseException as error:
        isolation_error = error
    try:
        invalidated = bool(connection.invalidated)
    except BaseException as state_error:
        return None, isolation_error, "unconfirmed", state_error
    if invalidated:
        return True, isolation_error, "invalidated", None
    if isolation_error is not None:
        return False, isolation_error, "failed", None
    return False, None, "failed", None


def _isolation_message(
    isolation_state: str,
    isolation_error: BaseException | None,
) -> str:
    if isolation_state == "invalidated":
        if isolation_error is not None:
            return "connection invalidated but invalidation raised"
        return "connection invalidated"
    if isolation_state == "failed":
        return "connection isolation failed"
    return "connection isolation unconfirmed"


def _run_sqlite_with_connection(connection) -> None:
    if connection.in_transaction():
        raise RuntimeError(
            "SQLite migration refuses an existing SQLAlchemy transaction"
        )
    raw = connection.connection.driver_connection
    if raw.in_transaction:
        raise RuntimeError(
            "SQLite migration refuses an existing physical transaction"
        )

    original_migrations_fn = context._proxy.context_opts.get("fn")
    if original_migrations_fn is None:
        raise RuntimeError("Alembic migration function is unavailable")

    def migrations_fn(heads, migration_context):
        for step in original_migrations_fn(heads, migration_context):
            yield step
            # The transaction around this step has committed before the
            # generator resumes for the next revision.
            _restore_sqlite_foreign_keys(
                connection,
                migration_committed=True,
            )

    context.configure(
        connection=connection,
        target_metadata=target_metadata,
        transaction_per_migration=True,
        fn=migrations_fn,
    )

    def mark_commit_started(_connection):
        state = connection.info.get(_SQLITE_FOREIGN_KEYS_STATE)
        if state is not None:
            state["commit_started"] = True

    event.listen(connection, "commit", mark_commit_started)
    try:
        context.run_migrations()
    finally:
        original_error = sys.exc_info()[1]
        try:
            _restore_sqlite_foreign_keys(
                connection,
                migration_committed=False,
                original_error=original_error,
            )
        finally:
            event.remove(
                connection,
                "commit",
                mark_commit_started,
            )


def _run_with_connection(connection) -> None:
    """Run migrations on a caller-provided connection (also enables in-memory tests)."""
    if connection.dialect.name == "sqlite":
        _run_sqlite_with_connection(connection)
        return

    with connection.begin():
        context.configure(connection=connection, target_metadata=target_metadata)
        context.run_migrations()


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
