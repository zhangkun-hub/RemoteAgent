"""Small transaction helper shared by business services."""

from contextlib import contextmanager
from collections.abc import Iterator
import sqlite3

from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session

from backend.services.errors import DomainError


@contextmanager
def transaction(db: Session) -> Iterator[None]:
    """Use a savepoint inside request transactions, otherwise own the transaction."""
    manager = db.begin_nested() if db.in_transaction() else db.begin()
    try:
        with manager:
            yield
    except OperationalError as exc:
        code = getattr(exc.orig, "sqlite_errorcode", None)
        if code in {sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED}:
            raise DomainError(409, "Database is busy; refresh and retry") from exc
        raise
