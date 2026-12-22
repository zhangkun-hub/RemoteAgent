"""Local administration commands for channel connectors and identities."""

from __future__ import annotations

import argparse
import getpass
from collections.abc import Callable
from typing import Any
from uuid import UUID

from backend.security.credential_store import CredentialStore, get_credential_store
from backend.services.auth_service import AuthService
from backend.services.channel_admin_service import ChannelAdminService
from backend.services.channel_outbox_service import ChannelOutboxService
from backend.services.errors import DomainError
from backend.storage.models import User


def _uuid_argument(value: str) -> UUID:
    try:
        return UUID(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("invalid UUID") from exc


def register_channel_commands(subparsers: Any) -> None:
    channel = subparsers.add_parser(
        "channel",
        help="local channel connector and identity administration",
    )
    actions = channel.add_subparsers(dest="channel_action", required=True)

    create = actions.add_parser("create-wecom", help="create a disabled WeCom connector")
    create.add_argument("--bot-id", required=True)

    create_app = actions.add_parser(
        "create-wecom-app",
        help="create a disabled WeCom self-built app connector",
    )
    create_app.add_argument("--corp-id", required=True)
    create_app.add_argument("--agent-id", required=True, type=int)

    set_secret = actions.add_parser(
        "set-secret",
        help="set a disabled connector's Bot Secret using hidden input",
    )
    set_secret.add_argument("connector_id", type=_uuid_argument)

    configure_app = actions.add_parser(
        "configure-wecom-app",
        help="configure all WeCom app credentials using hidden input",
    )
    configure_app.add_argument("connector_id", type=_uuid_argument)

    inspect_app = actions.add_parser(
        "inspect-wecom-app-credentials",
        help="inspect recoverable WeCom app credential state",
    )
    inspect_app.add_argument("connector_id", type=_uuid_argument)

    recover_app = actions.add_parser(
        "recover-wecom-app-credentials",
        help="explicitly recover interrupted WeCom app credential configuration",
    )
    recover_app.add_argument("connector_id", type=_uuid_argument)
    recover_app.add_argument(
        "--operation-id",
        required=True,
        type=_uuid_argument,
    )
    recover_app.add_argument(
        "--confirm-original-operation-stopped",
        action="store_true",
        required=True,
        help=(
            "confirm the original configuration process has stopped; "
            "operation ID does not prove process termination, and "
            "recovery can modify Credential Manager concurrently if it "
            "is still running"
        ),
    )
    recovery_mode = recover_app.add_mutually_exclusive_group(required=True)
    recovery_mode.add_argument("--clear", action="store_true")
    recovery_mode.add_argument("--reconfigure", action="store_true")

    enable = actions.add_parser("enable", help="enable a configured connector")
    enable.add_argument("connector_id", type=_uuid_argument)

    disable = actions.add_parser("disable", help="disable a connector")
    disable.add_argument("connector_id", type=_uuid_argument)

    actions.add_parser("status", help="show sanitized connector status")

    bind = actions.add_parser("bind", help="bind a WeCom userid to a RemoteAgent user")
    bind.add_argument("--connector-id", required=True, type=_uuid_argument)
    bind.add_argument("--platform-user-id", required=True)
    bind.add_argument("--username", required=True)

    list_bindings = actions.add_parser("list-bindings", help="list channel identities")
    list_bindings.add_argument("--connector-id", type=_uuid_argument)

    disable_binding = actions.add_parser(
        "disable-binding",
        help="temporarily disable a channel identity",
    )
    disable_binding.add_argument("identity_id", type=_uuid_argument)

    enable_binding = actions.add_parser(
        "enable-binding",
        help="re-enable a temporarily disabled channel identity",
    )
    enable_binding.add_argument("identity_id", type=_uuid_argument)

    revoke_binding = actions.add_parser(
        "revoke-binding",
        help="permanently revoke a channel identity",
    )
    revoke_binding.add_argument("identity_id", type=_uuid_argument)

    retry_unknown = actions.add_parser(
        "retry-delivery-unknown",
        help="manually requeue one outbox message with ambiguous delivery",
    )
    retry_unknown.add_argument("outbox_id", type=_uuid_argument)


def _authenticate_admin(
    *,
    session_factory: Any,
    input_func: Callable[[str], str],
    password_prompt: Callable[[str], str],
) -> UUID:
    username = input_func("RemoteAgent admin username: ").strip()
    password = password_prompt("RemoteAgent admin password: ")
    with session_factory() as db:
        user = AuthService(db).authenticate(username, password)
        if user is None:
            raise SystemExit("Administrator authentication failed")
        if user.role != "admin":
            raise SystemExit("Administrator privileges required")
        admin_id = user.id
        db.commit()
        return admin_id


def _execute(
    args: argparse.Namespace,
    *,
    operator: User,
    service: ChannelAdminService,
    password_prompt: Callable[[str], str],
) -> list[str]:
    action = args.channel_action
    if action == "create-wecom":
        connector = service.create_connector(
            operator,
            channel_type="wecom",
            bot_id=args.bot_id,
        )
        return [
            f"Created connector id={connector.id}",
            "enabled=false",
            "secret_configured=false",
        ]
    if action == "create-wecom-app":
        connector = service.create_wecom_app_connector(
            operator,
            corp_id=args.corp_id,
            agent_id=args.agent_id,
        )
        return [
            f"Created connector id={connector.id}",
            f"Callback key: {connector.callback_key}",
            "enabled=false",
            "credential_provisioning_status=not_configured",
        ]
    if action == "set-secret":
        connector = service.get_connector(operator, args.connector_id)
        if connector.enabled:
            raise DomainError(
                409,
                "Disable the connector before changing its secret",
            )
        secret = password_prompt("Bot Secret: ")
        service.set_connector_secret(operator, args.connector_id, secret)
        return ["Channel secret configured"]
    if action == "configure-wecom-app":
        corp_secret = password_prompt("Corp Secret: ")
        callback_token = password_prompt("Callback Token: ")
        encoding_aes_key = password_prompt("EncodingAESKey: ")
        service.configure_wecom_app_credentials(
            operator,
            args.connector_id,
            corp_secret=corp_secret,
            callback_token=callback_token,
            encoding_aes_key=encoding_aes_key,
        )
        return ["WeCom app credentials configured"]
    if action == "inspect-wecom-app-credentials":
        inspection = service.inspect_wecom_app_credential_recovery(
            operator,
            args.connector_id,
        )
        lines = [
            f"Connector ID: {inspection.connector_id}",
            f"Provisioning status: {inspection.provisioning_status}",
            f"Operation ID: {inspection.operation_id}",
            f"Enabled: {inspection.enabled}",
        ]
        for kind, state in sorted(
            inspection.credential_states.items()
        ):
            lines.append(f"{kind}: {state}")
        return lines
    if action == "recover-wecom-app-credentials":
        if not args.confirm_original_operation_stopped:
            raise DomainError(
                409,
                "Confirm the original configuration process has stopped; "
                "operation ID does not prove process termination, and "
                "recovery can modify Credential Manager concurrently if "
                "the process is still running",
            )
        if args.clear:
            service.recover_wecom_app_credentials(
                operator,
                args.connector_id,
                expected_operation_id=args.operation_id,
                confirm_original_operation_stopped=(
                    args.confirm_original_operation_stopped
                ),
                clear=True,
            )
            return ["WeCom app credentials cleared"]
        service.recover_wecom_app_credentials(
            operator,
            args.connector_id,
            expected_operation_id=args.operation_id,
            confirm_original_operation_stopped=(
                args.confirm_original_operation_stopped
            ),
            clear=False,
            corp_secret=password_prompt("Corp Secret: "),
            callback_token=password_prompt("Callback Token: "),
            encoding_aes_key=password_prompt("EncodingAESKey: "),
        )
        return ["WeCom app credentials recovered"]
    if action == "enable":
        connector = service.enable_connector(operator, args.connector_id)
        return [f"Connector id={connector.id} enabled=true"]
    if action == "disable":
        connector = service.disable_connector(operator, args.connector_id)
        return [f"Connector id={connector.id} enabled=false"]
    if action == "status":
        lines: list[str] = []
        for status in service.connector_status(operator):
            lines.extend(
                [
                    f"Connector ID: {status.connector_id}",
                    f"Channel: {status.channel_type}",
                ]
            )
            if status.channel_type == "wecom":
                lines.extend(
                    [
                        f"Bot ID: {status.bot_id}",
                        f"Secret configured: {status.secret_configured}",
                    ]
                )
            else:
                lines.extend(
                    [
                        f"Corp ID: {status.corp_id}",
                        f"Agent ID: {status.agent_id}",
                        f"Callback key: {status.callback_key}",
                        "Provisioning status: "
                        f"{status.credential_provisioning_status}",
                        "Configured credentials: "
                        + ",".join(status.configured_credential_kinds),
                    ]
                )
            lines.extend(
                [
                    f"Enabled: {status.enabled}",
                    f"Bindings: {status.binding_count}",
                ]
            )
        return lines
    if action == "bind":
        identity = service.bind_identity(
            operator,
            connector_id=args.connector_id,
            platform_user_id=args.platform_user_id,
            username=args.username,
        )
        return [f"Created channel identity id={identity.id}"]
    if action == "list-bindings":
        lines = []
        for item in service.list_identities(
            operator,
            connector_id=args.connector_id,
        ):
            lines.extend(
                [
                    f"Identity ID: {item.identity_id}",
                    f"Platform userid: {item.platform_user_id}",
                    f"RemoteAgent username: {item.username}",
                    f"Enabled: {item.enabled}",
                    f"Revoked at: {item.revoked_at.isoformat() if item.revoked_at else 'none'}",
                ]
            )
        return lines
    if action == "disable-binding":
        identity = service.disable_identity(operator, args.identity_id)
        return [f"Identity id={identity.id} enabled=false"]
    if action == "enable-binding":
        identity = service.enable_identity(operator, args.identity_id)
        return [f"Identity id={identity.id} enabled=true"]
    if action == "revoke-binding":
        identity = service.revoke_identity(operator, args.identity_id)
        return [f"Identity id={identity.id} revoked=true"]
    if action == "retry-delivery-unknown":
        retried = ChannelOutboxService(service.db).retry_delivery_unknown(
            args.outbox_id
        )
        if not retried:
            raise DomainError(
                409,
                "Outbox message is not awaiting delivery_unknown retry",
            )
        return [f"Outbox id={args.outbox_id} requeued"]
    raise SystemExit("Unknown channel command")


def run_channel_command(
    args: argparse.Namespace,
    *,
    session_factory: Any,
    credential_store: CredentialStore | None = None,
    input_func: Callable[[str], str] | None = None,
    password_prompt: Callable[[str], str] | None = None,
) -> None:
    input_func = input_func or input
    password_prompt = password_prompt or getpass.getpass
    try:
        admin_id = _authenticate_admin(
            session_factory=session_factory,
            input_func=input_func,
            password_prompt=password_prompt,
        )
        store = credential_store if credential_store is not None else get_credential_store()
        with session_factory() as db:
            operator = db.get(User, admin_id)
            if (
                operator is None
                or operator.status != "active"
                or operator.role != "admin"
            ):
                raise DomainError(
                    403,
                    "Administrator privileges required",
                )
            service = ChannelAdminService(db, store)
            lines = _execute(
                args,
                operator=operator,
                service=service,
                password_prompt=password_prompt,
            )
        for line in lines:
            print(line)
    except DomainError as exc:
        raise SystemExit(exc.detail) from exc
    except (ValueError, RuntimeError, OSError) as exc:
        # These helpers do not include secret values in their error messages.
        raise SystemExit(str(exc)) from exc
