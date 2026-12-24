"""add immutable HPC submission attempt timestamp

Revision ID: c4f2b8d9a1e7
Revises: 7b4d1e9f2c60
Create Date: 2026-12-24
"""

from collections.abc import Sequence
from contextlib import contextmanager

from alembic import op
import sqlalchemy as sa


revision: str = "c4f2b8d9a1e7"
down_revision: str | Sequence[str] | None = "7b4d1e9f2c60"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


@contextmanager
def _atomic_sqlite_ddl(bind):
    """Own one SQLite transaction; env.py restores foreign_keys afterward."""
    raw = bind.connection.driver_connection
    if raw.in_transaction:
        raise RuntimeError(
            "HPC migration requires no existing SQLite physical transaction"
        )

    original_foreign_keys = bool(
        raw.execute("PRAGMA foreign_keys").fetchone()[0]
    )
    raw.execute("PRAGMA foreign_keys=OFF")
    if raw.execute("PRAGMA foreign_keys").fetchone()[0] != 0:
        raise RuntimeError("Could not disable SQLite foreign_keys")
    try:
        raw.execute("BEGIN IMMEDIATE")
    except BaseException:
        try:
            raw.execute(
                "PRAGMA foreign_keys="
                f"{'ON' if original_foreign_keys else 'OFF'}"
            )
            actual = bool(
                raw.execute("PRAGMA foreign_keys").fetchone()[0]
            )
            if actual is not original_foreign_keys:
                raise RuntimeError(
                    "foreign_keys restoration was not effective"
                )
        except BaseException as restore_error:
            bind.invalidate()
            raise RuntimeError(
                "SQLite transaction start failed and foreign_keys "
                "restoration failed"
            ) from restore_error
        raise

    bind.info["_remoteagent_sqlite_foreign_keys"] = {
        "original": original_foreign_keys,
    }
    yield


def _assert_foreign_keys_valid(bind) -> None:
    violations = bind.exec_driver_sql(
        "PRAGMA foreign_key_check"
    ).fetchall()
    if violations:
        raise RuntimeError("SQLite foreign_key_check failed")


def upgrade() -> None:
    bind = op.get_bind()
    with _atomic_sqlite_ddl(bind):
        op.add_column(
            "hpc_jobs",
            sa.Column(
                "submission_attempted_at",
                sa.DateTime(),
                nullable=True,
            ),
        )
    _assert_foreign_keys_valid(bind)


def downgrade() -> None:
    bind = op.get_bind()
    evidence_count = bind.execute(
        sa.text(
            "SELECT count(*) FROM hpc_jobs "
            "WHERE submission_attempted_at IS NOT NULL"
        )
    ).scalar_one()
    if evidence_count:
        raise RuntimeError(
            "Cannot downgrade HPC migration with submission evidence: "
            f"submission_attempted_at={evidence_count}"
        )

    with _atomic_sqlite_ddl(bind):
        op.drop_column("hpc_jobs", "submission_attempted_at")
    _assert_foreign_keys_valid(bind)
