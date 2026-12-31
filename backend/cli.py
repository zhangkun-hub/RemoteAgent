"""Local administrative CLI for RemoteAgent authentication and RBAC setup.

This CLI is deliberately local-only: no HTTP self-registration exists, and
passwords are entered interactively (never via CLI arguments or environment
variables).  The first administrator is bootstrapped from an existing active
user through an explicitly confirmed one-time command.
"""

from __future__ import annotations

import argparse
import getpass
from urllib.parse import urlsplit

from sqlalchemy import select

from backend.channel_cli import register_channel_commands, run_channel_command
from backend.process.ipc import SupervisorControlClient
from backend.security.password import PasswordPolicyError, validate_password
from backend.services.auth_service import AuthService
from backend.services.db import transaction
from backend.services.errors import DomainError
from backend.settings import get_settings
from backend.storage.database import SessionLocal
from backend.storage.models import User
from backend.storage.models.user import Role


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


def _database_summary(url: str) -> str:
    if url.startswith("sqlite:"):
        return url
    parts = urlsplit(url)
    host = parts.hostname or ""
    port = f":{parts.port}" if parts.port else ""
    return f"{parts.scheme}://{host}{port}{parts.path}"


def bootstrap_admin(username: str) -> None:
    username = username.strip()
    settings = get_settings()
    print(f"Database: {_database_summary(settings.database_url)}")
    with SessionLocal() as db:
        user = db.scalar(select(User).where(User.username == username))
        if user is None:
            raise SystemExit("User not found; create it first with 'auth create-user'")
        if user.role == Role.ADMIN.value:
            raise SystemExit("User is already an administrator")
        print(
            f"Target user: {user.username!r} current_role={user.role} "
            f"current_status={user.status}"
        )
        print("Planned change: role -> 'admin'")
    confirmation = input(
        f"Type the target username {username!r} to confirm: "
    ).strip()
    if confirmation != username:
        raise SystemExit("Confirmation did not match; no changes made")

    from backend.services.admin_service import AdminBootstrapError, bootstrap_first_admin

    try:
        bootstrap_first_admin(SessionLocal, username)
    except (AdminBootstrapError, DomainError) as exc:
        raise SystemExit(str(exc)) from exc
    print(f"Promoted user {username!r} to administrator")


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
    bootstrap = auth_sub.add_parser(
        "bootstrap-admin",
        help="promote an existing active user to the first administrator",
    )
    bootstrap.add_argument("--username", required=True)
    gate_parser = sub.add_parser(
        "codex-write-gate",
        help="inspect or control the Supervisor-owned project write gate",
    )
    gate_sub = gate_parser.add_subparsers(dest="action", required=True)
    gate_sub.add_parser("status")
    gate_sub.add_parser("open")
    gate_sub.add_parser("close")
    register_channel_commands(sub)

    args = parser.parse_args(argv)
    if args.command == "auth":
        if args.action == "create-user":
            create_user(args.username, args.display_name)
        elif args.action == "set-password":
            set_password(args.username)
        elif args.action == "bootstrap-admin":
            bootstrap_admin(args.username)
    elif args.command == "channel":
        run_channel_command(args, session_factory=SessionLocal)
    elif args.command == "codex-write-gate":
        settings = get_settings()
        client = SupervisorControlClient(settings.supervisor_pipe_name)
        try:
            if args.action == "status":
                result = client.status()
            elif args.action == "open":
                result = client.open()
            else:
                result = client.close()
        except Exception as exc:
            raise SystemExit(str(exc)) from exc
        print(
            f"Runtime Write Gate state={result.get('state')} "
            f"epoch={result.get('epoch')} "
            f"updated_by={result.get('updated_by')}"
        )


if __name__ == "__main__":
    main()
