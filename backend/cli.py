"""Local administrative CLI for RemoteAgent authentication setup.

This CLI is deliberately local-only: no HTTP self-registration exists, and
passwords are entered interactively (never via CLI arguments or environment
variables).  RBAC administration is out of scope for this stage.
"""

from __future__ import annotations

import argparse
import getpass

from sqlalchemy import select

from backend.security.password import PasswordPolicyError, validate_password
from backend.services.auth_service import AuthService
from backend.services.db import transaction
from backend.storage.database import SessionLocal
from backend.storage.models import User


def _read_new_password() -> str:
    password = getpass.getpass("Password: ")
    confirm = getpass.getpass("Confirm password: ")
    if password != confirm:
        raise SystemExit("Passwords do not match")
    try:
        validate_password(password)
    except PasswordPolicyError as exc:
        raise SystemExit(str(exc)) from exc
    return password


def create_user(username: str, display_name: str | None = None) -> None:
    username = username.strip()
    if not username:
        raise SystemExit("Username must not be empty")
    with SessionLocal() as db:
        if db.scalar(select(User).where(User.username == username)) is not None:
            raise SystemExit("Username already exists")
        password = _read_new_password()
        with transaction(db):
            user = User(
                username=username,
                display_name=display_name or username,
                status="active",
            )
            db.add(user)
            db.flush()
            AuthService(db).set_password(user, password, detail={"via": "cli"})
            db.flush()
        print(f"Created user {username!r} id={user.id}")


def set_password(username: str) -> None:
    username = username.strip()
    with SessionLocal() as db:
        user = db.scalar(select(User).where(User.username == username))
        if user is None:
            raise SystemExit("User not found")
        password = _read_new_password()
        AuthService(db).set_password(user, password, detail={"via": "cli"})
        print(f"Updated password for {username!r}; existing sessions revoked")


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="python -m backend.cli")
    sub = parser.add_subparsers(dest="command", required=True)
    auth_parser = sub.add_parser("auth", help="local authentication administration")
    auth_sub = auth_parser.add_subparsers(dest="action", required=True)
    create = auth_sub.add_parser("create-user", help="create a local user")
    create.add_argument("--username", required=True)
    create.add_argument("--display-name", default=None)
    setp = auth_sub.add_parser("set-password", help="set a user's password")
    setp.add_argument("--username", required=True)

    args = parser.parse_args(argv)
    if args.command == "auth":
        if args.action == "create-user":
            create_user(args.username, args.display_name)
        elif args.action == "set-password":
            set_password(args.username)


if __name__ == "__main__":
    main()
