"""Explicit one-request real-provider E1 verifier for DeepSeek.

The default invocation is a dry-run. A real Provider request requires
``--execute-real-e1`` and the approved Provider, model, streaming, request-count
and cost declarations. This module never reads credential values directly.
"""

from __future__ import annotations

import argparse
import hmac
import json
import os
import re
import secrets
import socket
import sys
import threading
import time
import tomllib
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Callable
from uuid import UUID, uuid4

PROJECT_ROOT = Path(__file__).resolve().parents[2]
E2E_DIR = Path(__file__).resolve().parent
for path in (PROJECT_ROOT, E2E_DIR):
    if str(path) not in sys.path:
        sys.path.insert(0, str(path))

import verify_remoteagent_real_codex_e2e as offline_harness  # noqa: E402
from support import CLI_SPECS, package_version  # noqa: E402


PROVIDER = "deepseek"
PROVIDER_BASE_URL = "https://api.deepseek.com/"
PROVIDER_ENV_KEY = "DEEPSEEK_API_KEY"
MODEL_CATALOG = PROJECT_ROOT / "config" / "codex" / "deepseek_models.json"
EXPECTED_MARKER = "RA_E1_OK"
PROMPT = f"Reply with exactly {EXPECTED_MARKER} and nothing else."
CLI_VERSION = "0.164.0"
MAX_REAL_REQUESTS = 1
OVERALL_TIMEOUT_SECONDS = 150.0
CLEANUP_TIMEOUT_SECONDS = 60.0
ALLOWED_ITEM_TYPES = {"agent_message", "reasoning"}
MODEL_PATTERN = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,127}\Z")
INTERNAL_AUTH_ENV_PREFIX = "REMOTEAGENT_E1_INTERNAL_"
KNOWN_REQUEST_AUDIT_SOURCES = {
    "approved-network-proxy-v1",
    "provider-console-audit-v1",
}


@dataclass(frozen=True)
class RealE1Plan:
    provider: str
    model: str
    endpoint: str
    max_real_requests: int
    max_cost_usd: Decimal
    streaming_allowed: bool
    request_max_retries: int = 0
    stream_max_retries: int = 0
    sandbox: str = "read-only"
    windows_sandbox: str = "mxc"


@dataclass(frozen=True)
class ProviderPrice:
    input_usd_per_million: Decimal
    output_usd_per_million: Decimal


@dataclass(frozen=True)
class ExternalRequestAudit:
    run_id: str
    provider: str
    endpoint: str
    model: str
    source: str
    generated_at: datetime
    request_count: int
    tools: list[str] | None


def prepare_real_e1_plan(
    *,
    model: str,
    max_real_requests: int,
    max_cost_usd: str | Decimal,
    allow_streaming: bool,
) -> RealE1Plan:
    if not isinstance(model, str) or MODEL_PATTERN.fullmatch(model) is None:
        raise ValueError("A single explicit Provider model ID is required")
    catalog = json.loads(MODEL_CATALOG.read_text(encoding="utf-8"))
    model_ids = {
        item.get("slug") or item.get("id")
        for item in catalog.get("models", [])
        if isinstance(item, dict)
    }
    if model not in model_ids:
        raise ValueError(
            f"Provider model is not declared in the isolated model catalog: {model}"
        )
    if max_real_requests != MAX_REAL_REQUESTS:
        raise ValueError("E1 permits exactly one real Provider request")
    try:
        cost_limit = Decimal(str(max_cost_usd))
    except InvalidOperation as exc:
        raise ValueError("max_cost_usd must be a positive decimal") from exc
    if not cost_limit.is_finite() or cost_limit <= 0:
        raise ValueError("max_cost_usd must be a positive finite decimal")
    if not allow_streaming:
        raise ValueError("Codex Responses E1 requires explicit streaming approval")
    if package_version(CLI_SPECS[CLI_VERSION]) != CLI_VERSION:
        raise RuntimeError("Codex CLI package version must be 0.164.0")
    return RealE1Plan(
        provider=PROVIDER,
        model=model,
        endpoint=PROVIDER_BASE_URL,
        max_real_requests=max_real_requests,
        max_cost_usd=cost_limit,
        streaming_allowed=allow_streaming,
    )


def provider_price_from_strings(
    *,
    input_usd_per_million: str | None,
    output_usd_per_million: str | None,
) -> ProviderPrice | None:
    if input_usd_per_million is None and output_usd_per_million is None:
        return None
    if input_usd_per_million is None or output_usd_per_million is None:
        raise ValueError("Both input and output token prices are required")
    try:
        input_price = Decimal(input_usd_per_million)
        output_price = Decimal(output_usd_per_million)
    except InvalidOperation as exc:
        raise ValueError("Token prices must be decimal values") from exc
    if (
        not input_price.is_finite()
        or not output_price.is_finite()
        or input_price < 0
        or output_price < 0
    ):
        raise ValueError("Token prices must be finite and non-negative")
    return ProviderPrice(
        input_usd_per_million=input_price,
        output_usd_per_million=output_price,
    )


class InternalLaunchAuthorizationServer:
    """One-time loopback handshake for parent-created E1 child processes."""

    def __init__(
        self,
        layout: offline_harness.RunLayout,
        *,
        ttl_seconds: float = 30.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if ttl_seconds <= 0:
            raise ValueError("Internal authorization TTL must be positive")
        self.layout = layout
        self.token = secrets.token_urlsafe(48)
        self.clock = clock
        self.expires_at = clock() + ttl_seconds
        self._consumed_roles: set[str] = set()
        self._lease_connections: dict[str, socket.socket] = {}
        self.worker_leak_scan_port: int | None = None
        self._socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._socket.bind(("127.0.0.1", 0))
        self._socket.listen(4)
        self.port = int(self._socket.getsockname()[1])

    def child_environment(self, role: str) -> dict[str, str]:
        if role not in {"worker", "api", "supervisor"}:
            raise ValueError(
                "Internal authorization role must be worker, api or supervisor"
            )
        return {
            f"{INTERNAL_AUTH_ENV_PREFIX}PORT": str(self.port),
            f"{INTERNAL_AUTH_ENV_PREFIX}TOKEN": self.token,
            f"{INTERNAL_AUTH_ENV_PREFIX}RUN_ID": self.layout.run_id,
            f"{INTERNAL_AUTH_ENV_PREFIX}ROLE": role,
            f"{INTERNAL_AUTH_ENV_PREFIX}DATABASE": str(
                self.layout.database
            ),
            f"{INTERNAL_AUTH_ENV_PREFIX}PROJECT": str(
                self.layout.project_root
            ),
            f"{INTERNAL_AUTH_ENV_PREFIX}CODEX_HOME": str(
                self.layout.codex_home
            ),
            f"{INTERNAL_AUTH_ENV_PREFIX}WORKER_ID": self.layout.worker_id,
            f"{INTERNAL_AUTH_ENV_PREFIX}PIPE_NAME": self.layout.pipe_name,
            f"{INTERNAL_AUTH_ENV_PREFIX}SPOOL": str(self.layout.spool),
            f"{INTERNAL_AUTH_ENV_PREFIX}LOGS": str(self.layout.logs),
        }

    def validate_request(
        self,
        request: dict[str, Any],
        *,
        expected_role: str,
        expected_pid: int,
        now: float | None = None,
    ) -> None:
        current = self.clock() if now is None else now
        if current >= self.expires_at:
            raise RuntimeError("Internal launch authorization has expired")
        if expected_role in self._consumed_roles:
            raise RuntimeError("Internal launch authorization was already used")
        if request.get("role") != expected_role:
            raise RuntimeError("Internal launch role does not match")
        supplied_token = request.get("token")
        if (
            not isinstance(supplied_token, str)
            or not hmac.compare_digest(supplied_token, self.token)
        ):
            raise RuntimeError("Internal launch authorization token is invalid")
        expected_fields = {
            "run_id": self.layout.run_id,
            "claimed_process_id": expected_pid,
            "database": str(self.layout.database),
            "project": str(self.layout.project_root),
            "codex_home": str(self.layout.codex_home),
            "worker_id": self.layout.worker_id,
            "pipe_name": self.layout.pipe_name,
            "spool": str(self.layout.spool),
            "logs": str(self.layout.logs),
        }
        for key, expected in expected_fields.items():
            if request.get(key) != expected:
                raise RuntimeError(
                    f"Internal launch authorization mismatch for {key}"
                )

    def authorize_child(
        self,
        *,
        role: str,
        process_id: int,
        timeout_seconds: float = 15.0,
    ) -> None:
        connection: socket.socket | None = None
        try:
            self._socket.settimeout(timeout_seconds)
            connection, _address = self._socket.accept()
            connection.settimeout(timeout_seconds)
            chunks = bytearray()
            while b"\n" not in chunks and len(chunks) <= 8192:
                data = connection.recv(4096)
                if not data:
                    break
                chunks.extend(data)
            if len(chunks) > 8192:
                raise RuntimeError("Internal authorization request is too large")
            request = json.loads(bytes(chunks).split(b"\n", 1)[0].decode("utf-8"))
            if not isinstance(request, dict):
                raise RuntimeError("Internal authorization request must be an object")
            self.validate_request(
                request,
                expected_role=role,
                expected_pid=process_id,
            )
            if role == "worker":
                scan_port = request.get("leak_scan_port")
                if (
                    isinstance(scan_port, bool)
                    or not isinstance(scan_port, int)
                    or scan_port <= 0
                    or scan_port > 65535
                ):
                    raise RuntimeError(
                        "Worker launch must provide a valid leak scanner port"
                    )
                self.worker_leak_scan_port = scan_port
            self._consumed_roles.add(role)
            response = {
                "authorized": True,
                "run_id": self.layout.run_id,
                "role": role,
                "token": self.token,
                "os_process_identity_status": "UNVERIFIED",
            }
            connection.sendall(
                json.dumps(response).encode("utf-8") + b"\n"
            )
            self._lease_connections[role] = connection
            connection = None
        finally:
            if connection is not None:
                connection.close()

    def close(self) -> None:
        for connection in list(self._lease_connections.values()):
            try:
                connection.close()
            except OSError:
                pass
        self._lease_connections.clear()
        try:
            self._socket.close()
        except OSError:
            pass


def perform_internal_authorization(
    role: str,
    *,
    extra_request_fields: dict[str, Any] | None = None,
) -> dict[str, str]:
    """Authenticate an internal child against its parent launch server."""

    if role not in {"worker", "api", "supervisor"}:
        raise RuntimeError("Unsupported internal authorization role")
    names = (
        "PORT",
        "TOKEN",
        "RUN_ID",
        "ROLE",
        "DATABASE",
        "PROJECT",
        "CODEX_HOME",
        "WORKER_ID",
        "PIPE_NAME",
        "SPOOL",
        "LOGS",
    )
    values = {name: os.environ.get(f"{INTERNAL_AUTH_ENV_PREFIX}{name}") for name in names}
    if any(value is None or value == "" for value in values.values()):
        raise RuntimeError("Missing internal launch authorization")
    try:
        port = int(values["PORT"] or "")
        if port <= 0 or port > 65535:
            raise ValueError
    except ValueError as exc:
        raise RuntimeError("Invalid internal launch authorization port") from exc
    request = {
        "token": values["TOKEN"],
        "run_id": values["RUN_ID"],
        "role": values["ROLE"],
        "claimed_process_id": os.getpid(),
        "database": values["DATABASE"],
        "project": values["PROJECT"],
        "codex_home": values["CODEX_HOME"],
        "worker_id": values["WORKER_ID"],
        "pipe_name": values["PIPE_NAME"],
        "spool": values["SPOOL"],
        "logs": values["LOGS"],
    }
    if extra_request_fields:
        request.update(extra_request_fields)
    expected_database_url = (
        "sqlite:///" + (values["DATABASE"] or "").replace("\\", "/")
    )
    if os.environ.get("REMOTE_AGENT_DATABASE_URL") != expected_database_url:
        raise RuntimeError("Child database environment does not match authorization")
    if (
        os.environ.get("REMOTE_AGENT_CODEX_DEEPSEEK_HOME")
        != values["CODEX_HOME"]
        or os.environ.get("REMOTE_AGENT_WORKER_ID") != values["WORKER_ID"]
        or os.environ.get("REMOTE_AGENT_SUPERVISOR_PIPE_NAME")
        != values["PIPE_NAME"]
        or os.environ.get("REMOTE_AGENT_SUPERVISOR_SPOOL_DIR")
        != values["SPOOL"]
    ):
        raise RuntimeError("Child isolated environment does not match authorization")
    log_file = os.environ.get("REMOTE_AGENT_LOG_FILE")
    if (
        not log_file
        or os.path.normcase(str(Path(log_file).parent))
        != os.path.normcase(values["LOGS"] or "")
    ):
        raise RuntimeError("Child log directory does not match authorization")
    try:
        allowed_roots = json.loads(
            os.environ.get("REMOTE_AGENT_ALLOWED_PROJECT_ROOTS", "")
        )
    except json.JSONDecodeError as exc:
        raise RuntimeError("Child project roots are invalid") from exc
    if allowed_roots != [values["PROJECT"]]:
        raise RuntimeError("Child project root does not match authorization")
    connection: socket.socket | None = None
    try:
        connection = socket.create_connection(
            ("127.0.0.1", port),
            timeout=10.0,
        )
        if connection is not None:
            connection.settimeout(10.0)
            connection.sendall(json.dumps(request).encode("utf-8") + b"\n")
            response_raw = connection.recv(4096)
        response = json.loads(response_raw.decode("utf-8"))
        if (
            not isinstance(response, dict)
            or response.get("authorized") is not True
            or response.get("run_id") != values["RUN_ID"]
            or response.get("role") != role
            or response.get("os_process_identity_status") != "UNVERIFIED"
            or not isinstance(response.get("token"), str)
            or not hmac.compare_digest(response["token"], values["TOKEN"] or "")
        ):
            raise RuntimeError("Parent launch authorization was rejected")
    except Exception as exc:
        if connection is not None:
            connection.close()
        raise RuntimeError("Internal launch authorization failed") from exc
    for name in names:
        os.environ.pop(f"{INTERNAL_AUTH_ENV_PREFIX}{name}", None)
    connection.settimeout(None)

    def watch_parent_lease() -> None:
        try:
            while connection.recv(1):
                pass
        finally:
            os._exit(73)

    threading.Thread(
        target=watch_parent_lease,
        name=f"real-e1-{role}-parent-lease",
        daemon=True,
    ).start()
    return dict(values)


class WorkerLeakScanner:
    """In-memory exact-secret scanner hosted by the isolated E1 Worker."""

    REQUIRED_SCOPES = {
        "returned_outputs",
        "database_task_events_results",
        "task_logs_cli_stdout_stderr",
        "spool_outputs",
    }

    def __init__(
        self,
        *,
        run_id: str,
        token: str,
        layout_root: Path,
    ) -> None:
        self.run_id = run_id
        self.token = token
        self.layout_root = layout_root
        self._secret_variants: tuple[bytes, ...] | None = None
        self._lock = threading.Lock()
        self._closed = False
        self._socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._socket.bind(("127.0.0.1", 0))
        self._socket.listen(2)
        self._socket.settimeout(0.2)
        self.port = int(self._socket.getsockname()[1])
        self._thread = threading.Thread(
            target=self._serve,
            name="real-e1-worker-leak-scanner",
            daemon=True,
        )
        self._thread.start()

    def capture_secret(self, secret: str) -> None:
        if not isinstance(secret, str) or not secret:
            return
        variants = {
            secret.encode("utf-8"),
            secret.encode("utf-16le"),
        }
        with self._lock:
            self._secret_variants = tuple(variants)

    def _contains_secret(self, data: bytes) -> bool:
        with self._lock:
            variants = self._secret_variants
        if variants is None:
            return False
        return any(startswith in data for startswith in variants)

    def _matched_scopes(self, in_memory_outputs: Any) -> tuple[str, list[str]]:
        with self._lock:
            secret_available = self._secret_variants is not None
        if not secret_available:
            return "UNVERIFIED", []
        required_paths = (
            self.layout_root,
            self.layout_root / "database.sqlite",
            self.layout_root / "logs",
            self.layout_root / "spool",
        )
        if not all(path.exists() for path in required_paths):
            return "UNVERIFIED", []
        matched: set[str] = set()
        rendered = json.dumps(
            in_memory_outputs,
            ensure_ascii=False,
            sort_keys=True,
        ).encode("utf-8")
        if self._contains_secret(rendered):
            matched.add("returned_outputs")
        for path in self.layout_root.rglob("*"):
            if not path.is_file():
                continue
            relative = path.relative_to(self.layout_root)
            parts = {part.lower() for part in relative.parts}
            if path.name.lower().endswith((".sqlite", ".sqlite-wal", ".db")):
                scope = "database_task_events_results"
            elif "spool" in parts:
                scope = "spool_outputs"
            elif "logs" in parts:
                scope = "task_logs_cli_stdout_stderr"
            else:
                scope = "other_isolated_runtime_files"
            try:
                if self._contains_secret(path.read_bytes()):
                    matched.add(scope)
            except OSError:
                return "UNVERIFIED", []
        return (
            "LEAK_DETECTED" if matched else "PERSISTED_OUTPUTS_VERIFIED",
            sorted(matched),
        )

    def _serve(self) -> None:
        while not self._closed:
            connection: socket.socket | None = None
            try:
                connection, _address = self._socket.accept()
                connection.settimeout(5.0)
                raw = bytearray()
                while b"\n" not in raw and len(raw) <= 1_048_576:
                    chunk = connection.recv(65536)
                    if not chunk:
                        break
                    raw.extend(chunk)
                if len(raw) > 1_048_576:
                    raise RuntimeError("Leak scan payload is too large")
                request = json.loads(
                    bytes(raw).split(b"\n", 1)[0].decode("utf-8")
                )
                if (
                    not isinstance(request, dict)
                    or not isinstance(request.get("token"), str)
                    or not hmac.compare_digest(request["token"], self.token)
                    or request.get("run_id") != self.run_id
                    or not isinstance(request.get("task_id"), str)
                ):
                    raise RuntimeError("Leak scan authorization failed")
                status, matched_scopes = self._matched_scopes(
                    request.get("in_memory_outputs")
                )
                response = {
                    "run_id": self.run_id,
                    "task_id": request["task_id"],
                    "status": status,
                    "matched_scopes": matched_scopes,
                    "required_scopes": sorted(self.REQUIRED_SCOPES),
                    "checked_scopes": (
                        sorted(self.REQUIRED_SCOPES)
                        if status != "UNVERIFIED"
                        else []
                    ),
                }
                connection.sendall(
                    json.dumps(response).encode("utf-8") + b"\n"
                )
            except (OSError, ValueError, RuntimeError):
                pass
            finally:
                if connection is not None:
                    connection.close()

    def close(self) -> None:
        self._closed = True
        try:
            self._socket.close()
        except OSError:
            pass
        self._thread.join(timeout=2.0)


def request_worker_leak_scan(
    *,
    port: int,
    token: str,
    run_id: str,
    task_id: str,
    in_memory_outputs: Any,
    timeout_seconds: float = 10.0,
) -> dict[str, Any]:
    request = {
        "token": token,
        "run_id": run_id,
        "task_id": task_id,
        "in_memory_outputs": in_memory_outputs,
    }
    try:
        with socket.create_connection(
            ("127.0.0.1", port),
            timeout=timeout_seconds,
        ) as connection:
            connection.settimeout(timeout_seconds)
            connection.sendall(
                json.dumps(request, ensure_ascii=False).encode("utf-8") + b"\n"
            )
            response_raw = bytearray()
            while b"\n" not in response_raw and len(response_raw) <= 32768:
                chunk = connection.recv(8192)
                if not chunk:
                    break
                response_raw.extend(chunk)
        response = json.loads(
            bytes(response_raw).split(b"\n", 1)[0].decode("utf-8")
        )
        if (
            not isinstance(response, dict)
            or response.get("run_id") != run_id
            or response.get("task_id") != task_id
        ):
            raise RuntimeError("Leak scan response identity mismatch")
        required = set(response.get("required_scopes") or [])
        checked = set(response.get("checked_scopes") or [])
        if response.get("status") == "PERSISTED_OUTPUTS_VERIFIED" and (
            not set(WorkerLeakScanner.REQUIRED_SCOPES).issubset(checked)
            or response.get("matched_scopes")
        ):
            raise RuntimeError("Leak scan verification scope is incomplete")
        return response
    except Exception as exc:
        return {
            "run_id": run_id,
            "task_id": task_id,
            "status": "UNVERIFIED",
            "matched_scopes": [],
            "required_scopes": sorted(WorkerLeakScanner.REQUIRED_SCOPES),
            "checked_scopes": [],
            "error": f"{type(exc).__name__}: {exc}",
        }


def write_real_e1_config(codex_home: Path, model: str) -> Path:
    if MODEL_PATTERN.fullmatch(model) is None:
        raise ValueError("Invalid Provider model ID")
    codex_home.mkdir(parents=True, exist_ok=True)
    config = codex_home / "config.toml"
    config.write_text(
        f"""model = "{model}"
model_provider = "deepseek"
model_catalog_json = "{MODEL_CATALOG.as_posix()}"
web_search = "disabled"

[model_providers.deepseek]
name = "DeepSeek"
base_url = "{PROVIDER_BASE_URL}"
wire_api = "responses"
env_key = "{PROVIDER_ENV_KEY}"
requires_openai_auth = false
request_max_retries = 0
stream_max_retries = 0

[shell_environment_policy]
inherit = "all"
ignore_default_excludes = false

[windows]
sandbox = "mxc"

[agents]
enabled = false

[tools.experimental_request_user_input]
enabled = false

[tools.update_plan]
enabled = false

[analytics]
enabled = false

[feedback]
enabled = false

[otel]
metrics_exporter = "none"

[features]
prefer_mxc = true
shell_tool = false
unified_exec = false
view_image = false
goals = false
apps = false
hooks = false
workspace_dependencies = false
plugins = false
recommended_plugins = false
remote_plugin = false
plugin_sharing = false
tool_suggest = false
browser_use = false
computer_use = false
in_app_browser = false
multi_agent = false
multi_agent_v2 = false
memories = false
code_mode = false
code_mode_host = false
""",
        encoding="utf-8",
    )
    return config


def read_real_e1_config_evidence(
    config_path: Path,
    *,
    expected_model: str,
) -> dict[str, Any]:
    data = tomllib.loads(config_path.read_text(encoding="utf-8"))
    provider = data.get("model_providers", {}).get("deepseek", {})
    features = data.get("features", {})
    tools = data.get("tools", {})
    evidence = {
        "model": data.get("model"),
        "model_provider": data.get("model_provider"),
        "model_catalog_json": data.get("model_catalog_json"),
        "provider_base_url": provider.get("base_url"),
        "wire_api": provider.get("wire_api"),
        "env_key": provider.get("env_key"),
        "requires_openai_auth": provider.get("requires_openai_auth"),
        "request_max_retries": provider.get("request_max_retries"),
        "stream_max_retries": provider.get("stream_max_retries"),
        "web_search": data.get("web_search"),
        "windows_sandbox": data.get("windows", {}).get("sandbox"),
        "agents_enabled": data.get("agents", {}).get("enabled"),
        "request_user_input_enabled": tools.get(
            "experimental_request_user_input", {}
        ).get("enabled"),
        "update_plan_enabled": tools.get("update_plan", {}).get("enabled"),
        "analytics_enabled": data.get("analytics", {}).get("enabled"),
        "feedback_enabled": data.get("feedback", {}).get("enabled"),
        "otel_metrics_exporter": data.get("otel", {}).get(
            "metrics_exporter"
        ),
        "disabled_features": sorted(
            key for key, value in features.items() if value is False
        ),
        "prefer_mxc": features.get("prefer_mxc"),
    }
    expected_disabled = {
        "shell_tool",
        "unified_exec",
        "view_image",
        "goals",
        "apps",
        "hooks",
        "workspace_dependencies",
        "plugins",
        "recommended_plugins",
        "remote_plugin",
        "plugin_sharing",
        "tool_suggest",
        "browser_use",
        "computer_use",
        "in_app_browser",
        "multi_agent",
        "multi_agent_v2",
        "memories",
        "code_mode",
        "code_mode_host",
    }
    checks = {
        "model": evidence["model"] == expected_model,
        "provider": evidence["model_provider"] == PROVIDER,
        "catalog": evidence["model_catalog_json"]
        == MODEL_CATALOG.as_posix(),
        "endpoint": evidence["provider_base_url"] == PROVIDER_BASE_URL,
        "responses": evidence["wire_api"] == "responses",
        "env_key": evidence["env_key"] == PROVIDER_ENV_KEY,
        "native_auth_disabled": evidence["requires_openai_auth"] is False,
        "request_retry_zero": evidence["request_max_retries"] == 0,
        "stream_retry_zero": evidence["stream_max_retries"] == 0,
        "web_search_disabled": evidence["web_search"] == "disabled",
        "mxc": evidence["windows_sandbox"] == "mxc",
        "agents_disabled": evidence["agents_enabled"] is False,
        "request_user_input_disabled": evidence[
            "request_user_input_enabled"
        ]
        is False,
        "update_plan_disabled": evidence["update_plan_enabled"] is False,
        "analytics_disabled": evidence["analytics_enabled"] is False,
        "feedback_disabled": evidence["feedback_enabled"] is False,
        "otel_disabled": evidence["otel_metrics_exporter"] == "none",
        "prefer_mxc": evidence["prefer_mxc"] is True,
        "feature_denylist": expected_disabled.issubset(
            evidence["disabled_features"]
        ),
    }
    evidence["checks"] = checks
    evidence["passed"] = all(checks.values())
    if not evidence["passed"]:
        failed = sorted(key for key, passed in checks.items() if not passed)
        raise RuntimeError(
            "Real E1 config failed isolation validation: "
            + ", ".join(failed)
        )
    return evidence


def real_provider_environment(
    layout: offline_harness.RunLayout,
    *,
    role: str,
    user_id: str,
    api_base_url: str,
    model: str,
    proxy_url: str | None,
) -> dict[str, str]:
    env = offline_harness.process_environment(
        layout,
        role=role,
        user_id=user_id,
        api_base_url=api_base_url,
    )
    for key in (
        PROVIDER_ENV_KEY,
        "OPENAI_API_KEY",
        "CODEX_API_KEY",
        "REMOTEAGENT_E2E_SYNTHETIC_SECRET",
        "REMOTEAGENT_TEST_KEY",
        "REMOTEAGENT_TEST_SECRET",
        "REMOTEAGENT_TEST_TOKEN",
        "REMOTEAGENT_SAFE_SENTINEL",
        "CODEX_HOME",
    ):
        env.pop(key, None)
    env["REMOTE_AGENT_CODEX_DEEPSEEK_MODEL"] = model
    env["REMOTE_AGENT_CODEX_DEEPSEEK_HOME"] = str(layout.codex_home)
    env["REMOTE_AGENT_CODEX_DEEPSEEK_CONFIG_TEMPLATE"] = str(
        layout.codex_home / "config.toml"
    )
    env.pop("REMOTE_AGENT_CODEX_PROXY_URL", None)
    if proxy_url:
        env["REMOTE_AGENT_CODEX_PROXY_URL"] = proxy_url
    return env


def create_real_e1_task_via_api(
    api_base_url: str,
    layout: offline_harness.RunLayout,
    budget: offline_harness.TimeBudget,
) -> dict[str, str]:
    request = offline_harness._json_request
    me = request(
        "GET",
        f"{api_base_url}/api/auth/me",
        budget=budget,
        stage="real_e1_auth_me",
    )
    common = {
        "csrf_token": str(me["csrf_token"]),
        "origin": api_base_url,
    }
    project = request(
        "POST",
        f"{api_base_url}/api/projects",
        payload={
            "name": f"real-e1-{uuid4().hex[:8]}",
            "root_path": str(layout.project_root),
            "project_type": "existing",
            "description": "Disposable real Provider E1 project",
        },
        **common,
        budget=budget,
        stage="real_e1_create_project",
    )
    remote_session = request(
        "POST",
        f"{api_base_url}/api/sessions",
        payload={"project_id": project["id"], "title": "Real Provider E1"},
        **common,
        budget=budget,
        stage="real_e1_create_session",
    )
    task = request(
        "POST",
        f"{api_base_url}/api/tasks",
        payload={
            "project_id": project["id"],
            "session_id": remote_session["id"],
            "agent_type": "codex",
            "task_type": "agent_task",
            "description": PROMPT,
            "priority": 5,
            "timeout_seconds": 60,
            "validation": {
                "version": 1,
                "mode": "all",
                "rules": [
                    {
                        "id": "real-provider-e1-marker",
                        "type": "contains",
                        "value": EXPECTED_MARKER,
                        "case_sensitive": True,
                        "normalize_whitespace": True,
                    }
                ],
            },
        },
        **common,
        budget=budget,
        stage="real_e1_create_task",
    )
    approvals = request(
        "GET",
        f"{api_base_url}/api/approvals?status=pending&offset=0&limit=50",
        budget=budget,
        stage="real_e1_pending_approvals",
    )
    approval = next(
        (item for item in approvals if item["task_id"] == task["id"]),
        None,
    )
    if approval is None:
        raise RuntimeError("Created E1 task has no pending owner approval")
    approved = request(
        "POST",
        f"{api_base_url}/api/approvals/{approval['id']}/approve",
        payload={"reason": "Authorized one-request real Provider E1"},
        **common,
        budget=budget,
        stage="real_e1_approve_task",
    )
    if approved.get("status") != "approved":
        raise RuntimeError("E1 owner approval was not persisted")
    return {
        "project_id": str(project["id"]),
        "session_id": str(remote_session["id"]),
        "task_id": str(task["id"]),
        "approval_id": str(approval["id"]),
    }


def _basic_usage_error(usage: dict[str, Any]) -> str | None:
    input_tokens = usage.get("input_tokens")
    output_tokens = usage.get("output_tokens")
    if (
        isinstance(input_tokens, bool)
        or not isinstance(input_tokens, int)
        or input_tokens < 0
        or isinstance(output_tokens, bool)
        or not isinstance(output_tokens, int)
        or output_tokens < 0
    ):
        return "Usage input_tokens/output_tokens are unavailable or invalid"
    total_tokens = usage.get("total_tokens")
    if total_tokens is not None and (
        isinstance(total_tokens, bool)
        or not isinstance(total_tokens, int)
        or total_tokens != input_tokens + output_tokens
    ):
        return "Usage total_tokens is invalid or inconsistent"
    return None


def evaluate_completion_records(
    completion_metadata: list[Any],
) -> dict[str, Any]:
    if len(completion_metadata) != 1:
        return {
            "completion_count": len(completion_metadata),
            "completion_status": "FAILED",
            "usage_entries": [],
            "reason": "Exactly one turn.completed event is required",
        }
    metadata = completion_metadata[0]
    if not isinstance(metadata, dict) or not isinstance(
        metadata.get("usage"), dict
    ):
        return {
            "completion_count": 1,
            "completion_status": "FAILED",
            "usage_entries": [],
            "reason": "The unique completion must contain a usage dictionary",
        }
    usage = metadata["usage"]
    error = _basic_usage_error(usage)
    if error is not None:
        return {
            "completion_count": 1,
            "completion_status": "FAILED",
            "usage_entries": [],
            "reason": error,
        }
    return {
        "completion_count": 1,
        "completion_status": "COMPLETION_VERIFIED",
        "usage_entries": [usage],
        "reason": None,
    }


def collect_protocol_evidence(
    layout: offline_harness.RunLayout,
    task_id: str,
    budget: offline_harness.TimeBudget,
) -> dict[str, Any]:
    from sqlalchemy import select

    from backend.storage.models import TaskEvent

    factory = offline_harness._database_factory(
        layout,
        budget,
        stage="real_e1_tool_evidence",
    )
    try:
        with factory() as db:
            events = list(
                db.scalars(
                    select(TaskEvent)
                    .where(TaskEvent.task_id == UUID(task_id))
                    .order_by(TaskEvent.sequence)
                )
            )
    finally:
        factory.kw["bind"].dispose()
    item_types: set[str] = set()
    agent_event_types: list[str] = []
    completion_metadata: list[Any] = []
    for event in events:
        metadata = event.metadata_json
        if not isinstance(metadata, dict):
            continue
        item_type = metadata.get("item_type")
        if isinstance(item_type, str):
            item_types.add(item_type)
        if event.event_type == "agent.event":
            event_type = metadata.get("event_type")
            agent_event_types.append(
                event_type if isinstance(event_type, str) else "missing_event_type"
            )
        if event.event_type == "turn.completed":
            completion_metadata.append(metadata)
    completion = evaluate_completion_records(completion_metadata)
    return {
        "item_types": sorted(item_types),
        "unknown_agent_event_types": sorted(set(agent_event_types)),
        **completion,
    }


def validate_external_request_audit(
    audit: ExternalRequestAudit | None,
    *,
    plan: RealE1Plan,
    run_id: str,
    window_start: datetime,
    window_end: datetime,
) -> dict[str, Any]:
    if audit is None:
        return {
            "status": "UNVERIFIED",
            "observed_request_count": None,
            "wire_tools_status": "UNVERIFIED",
            "reason": "No independent external request audit was supplied",
            "passed": False,
        }
    if audit.source not in KNOWN_REQUEST_AUDIT_SOURCES:
        raise RuntimeError("Request audit source is unknown")
    if audit.generated_at.tzinfo is None:
        raise RuntimeError("Request audit timestamp must include timezone")
    if not window_start <= audit.generated_at <= window_end:
        raise RuntimeError("Request audit timestamp is outside this run")
    expected = {
        "run_id": run_id,
        "provider": plan.provider,
        "endpoint": plan.endpoint,
        "model": plan.model,
    }
    for key, value in expected.items():
        if getattr(audit, key) != value:
            raise RuntimeError(f"Request audit mismatch for {key}")
    if audit.request_count != 1:
        return {
            "status": "FAILED",
            "observed_request_count": audit.request_count,
            "wire_tools_status": (
                "VERIFIED" if audit.tools == [] else "FAILED"
            ),
            "reason": "External request count is not exactly one",
            "passed": False,
        }
    if audit.tools is None:
        wire_status = "UNVERIFIED"
    elif not isinstance(audit.tools, list) or any(
        not isinstance(tool, str) for tool in audit.tools
    ):
        raise RuntimeError("Request audit tools must be a string list or null")
    elif audit.tools:
        wire_status = "FAILED"
    else:
        wire_status = "UNVERIFIED"
    return {
        "status": "UNVERIFIED",
        "schema_status": "VALID",
        "authenticity_status": "UNVERIFIED",
        "source": audit.source,
        "generated_at": audit.generated_at.isoformat(),
        "observed_request_count": audit.request_count,
        "wire_tools_status": wire_status,
        "reason": (
            "Audit structure matched, but no trusted verifier authenticates "
            "the source or run capture"
        ),
        "passed": False,
    }


def evaluate_cost_status(
    *,
    max_cost_usd: Decimal,
    usage_entries: list[dict[str, Any]],
    price: ProviderPrice | None,
) -> dict[str, Any]:
    base = {
        "budget_status": "BUDGET_DECLARED",
        "cost_status": "COST_UNVERIFIED",
        "budget_usd": str(max_cost_usd),
        "estimated_cost_usd": None,
        "pricing_source": "USER_SUPPLIED_CLI" if price is not None else None,
        "pricing_authority_status": "UNVERIFIED",
        "reason": None,
    }
    if price is None:
        base["reason"] = "Approved token pricing was not supplied"
        return base
    if len(usage_entries) != 1:
        base["reason"] = "Exactly one reliable usage record is required"
        return base
    usage = usage_entries[0]
    unsupported_token_fields = sorted(
        key
        for key in usage
        if "token" in key.lower()
        and key not in {"input_tokens", "output_tokens", "total_tokens"}
    )
    if unsupported_token_fields:
        base["reason"] = (
            "Usage contains unverified token billing fields: "
            + ", ".join(unsupported_token_fields)
        )
        return base
    usage_error = _basic_usage_error(usage)
    if usage_error is not None:
        base["reason"] = usage_error
        return base
    input_tokens = usage["input_tokens"]
    output_tokens = usage["output_tokens"]
    estimated = (
        Decimal(input_tokens) * price.input_usd_per_million
        + Decimal(output_tokens) * price.output_usd_per_million
    ) / Decimal(1_000_000)
    base["estimated_cost_usd"] = str(estimated)
    if estimated > max_cost_usd:
        base["cost_status"] = "COST_EXCEEDED"
        base["reason"] = "Estimated cost exceeds the approved budget"
    else:
        base["cost_status"] = "COST_VERIFIED"
        base["reason"] = "Estimated cost is within the approved budget"
    return base


def evaluate_real_e1_result(
    *,
    final_api_task: dict[str, Any],
    database_evidence: dict[str, Any],
    event_validation: dict[str, Any],
    config_evidence: dict[str, Any],
    protocol_evidence: dict[str, Any],
    request_audit: dict[str, Any],
    cost_evidence: dict[str, Any],
    project_unchanged: bool,
) -> dict[str, Any]:
    task = database_evidence.get("task") or {}
    session = database_evidence.get("agent_session") or {}
    worker = database_evidence.get("worker") or {}
    item_types = list(protocol_evidence.get("item_types") or [])
    unexpected_item_types = sorted(set(item_types) - ALLOWED_ITEM_TYPES)
    unknown_agent_event_types = list(
        protocol_evidence.get("unknown_agent_event_types") or []
    )
    completion_status = protocol_evidence.get("completion_status", "FAILED")
    checks = {
        "api_task_succeeded": final_api_task.get("status") == "succeeded",
        "database_task_succeeded": task.get("status") == "succeeded",
        "expected_marker": EXPECTED_MARKER
        in (task.get("result_summary") or ""),
        "stop_confirmed": database_evidence.get("stop_confirmed_matches")
        is True,
        "job_empty": database_evidence.get("job_active_processes_after")
        == 0,
        "codex_process_exited": database_evidence.get(
            "process_started_pid_alive_after"
        )
        is False,
        "native_session_present": bool(session.get("native_session_id")),
        "worker_idle": worker.get("status") == "idle"
        and worker.get("current_task_id") is None,
        "event_chain": event_validation.get("passed") is True,
        "config_safe": config_evidence.get("passed") is True,
        "no_tool_item_types": not unexpected_item_types,
        "no_unknown_agent_events": not unknown_agent_event_types,
        "single_verified_completion": (
            completion_status == "COMPLETION_VERIFIED"
            and protocol_evidence.get("completion_count") == 1
        ),
        "project_unchanged": project_unchanged,
    }
    return {
        "checks": checks,
        "item_types": item_types,
        "unexpected_item_types": unexpected_item_types,
        "unknown_agent_event_types": unknown_agent_event_types,
        "completion_status": completion_status,
        "completion_count": protocol_evidence.get("completion_count"),
        "tool_call_count_observed": 0
        if not unexpected_item_types
        else None,
        "tools_evidence": {
            "configuration_status": (
                "VERIFIED" if config_evidence.get("passed") is True else "FAILED"
            ),
            "persisted_tool_call_status": (
                "VERIFIED" if not unexpected_item_types else "FAILED"
            ),
            "wire_tools_observation": request_audit.get(
                "wire_tools_status",
                "UNVERIFIED",
            ),
        },
        "request_count_status": request_audit.get("status", "UNVERIFIED"),
        "cost_status": cost_evidence.get("cost_status", "COST_UNVERIFIED"),
        "passed": all(checks.values()),
    }


def real_e1_run_passed(
    *,
    real_provider_execution_attempted: bool,
    core_checks_passed: bool,
    request_count_status: str,
    wire_tools_status: str,
    cost_status: str,
    errors: list[str],
    budget_exhausted: bool,
    cleanup: dict[str, Any],
    cleanup_budget_exhausted: bool,
    credential_leak_status: str,
    credential_leak_scopes_complete: bool,
) -> bool:
    return bool(
        real_provider_execution_attempted
        and core_checks_passed
        and request_count_status == "VERIFIED"
        and wire_tools_status == "VERIFIED"
        and cost_status == "COST_VERIFIED"
        and not errors
        and not budget_exhausted
        and cleanup.get("all_stopped")
        and cleanup.get("all_graceful")
        and not cleanup_budget_exhausted
        and credential_leak_status == "PERSISTED_OUTPUTS_VERIFIED"
        and credential_leak_scopes_complete
    )


def _run_real_worker_process() -> None:
    run_id = os.environ.get(f"{INTERNAL_AUTH_ENV_PREFIX}RUN_ID")
    token = os.environ.get(f"{INTERNAL_AUTH_ENV_PREFIX}TOKEN")
    logs = os.environ.get(f"{INTERNAL_AUTH_ENV_PREFIX}LOGS")
    if not run_id or not token or not logs:
        perform_internal_authorization("worker")
        raise RuntimeError("Worker leak scanner authorization context is missing")
    scanner = WorkerLeakScanner(
        run_id=run_id,
        token=token,
        layout_root=Path(logs).parent,
    )
    try:
        perform_internal_authorization(
            "worker",
            extra_request_fields={"leak_scan_port": scanner.port},
        )

        from backend.adapters import codex_provider
        from backend.security.credential_store import get_credential_store

        production_store = get_credential_store()

        class CapturingCredentialStore:
            def get(self, target: str) -> str:
                value = production_store.get(target)
                if target == "RemoteAgent/Codex/deepseek":
                    scanner.capture_secret(value)
                return value

        codex_provider.get_credential_store = lambda: CapturingCredentialStore()
        from backend.workers.main import main as worker_main

        worker_main()
    finally:
        scanner.close()


def _run_real_api_process(port: int) -> None:
    perform_internal_authorization("api")
    offline_harness._run_api_process(port)


def _run_real_supervisor_process() -> None:
    perform_internal_authorization("supervisor")
    from backend.process.supervisor_main import main as supervisor_main

    supervisor_main()


def run_real_provider_e1(
    *,
    model: str,
    max_real_requests: int = MAX_REAL_REQUESTS,
    max_cost_usd: str | Decimal,
    allow_streaming: bool,
    execute_real_e1: bool = False,
    proxy_url: str | None = None,
    price: ProviderPrice | None = None,
    request_audit_provider: Callable[[], ExternalRequestAudit | None]
    | None = None,
    keep_evidence: bool = True,
    monotonic: Callable[[], float] = time.monotonic,
    layout_factory: Callable[[], offline_harness.RunLayout] = offline_harness.create_run_layout,
) -> dict[str, Any]:
    plan = prepare_real_e1_plan(
        model=model,
        max_real_requests=max_real_requests,
        max_cost_usd=max_cost_usd,
        allow_streaming=allow_streaming,
    )
    if not execute_real_e1:
        return {
            "harness": "batch-4d-2-c-real-provider-e1",
            "status": "DRY_RUN",
            "final_status": "DRY_RUN",
            "real_provider_execution_attempted": False,
            "real_provider_request_observed": False,
            "provider": plan.provider,
            "model": plan.model,
            "endpoint": plan.endpoint,
            "max_real_requests": plan.max_real_requests,
            "max_cost_usd": str(plan.max_cost_usd),
            "streaming_allowed": plan.streaming_allowed,
            "request_max_retries": plan.request_max_retries,
            "stream_max_retries": plan.stream_max_retries,
            "request_count_status": "UNVERIFIED",
            "cost_status": "BUDGET_DECLARED",
            "wire_tools_observation": "UNVERIFIED",
            "execution_authorized": False,
        }

    budget = offline_harness.TimeBudget(
        OVERALL_TIMEOUT_SECONDS,
        clock=monotonic,
    )
    layout: offline_harness.RunLayout | None = None
    authorization_server: InternalLaunchAuthorizationServer | None = None
    failure_stage = "initialization"
    children: dict[str, offline_harness.ChildProcess] = {}
    cleanup_results: list[dict[str, Any]] = []
    errors: list[str] = []
    task_succeeded = False
    real_provider_execution_attempted = False
    evidence: dict[str, Any] = {
        "harness": "batch-4d-2-c-real-provider-e1",
        "real_provider_execution_attempted": False,
        "real_provider_request_observed": False,
        "provider": plan.provider,
        "model": plan.model,
        "endpoint": plan.endpoint,
        "max_real_requests": plan.max_real_requests,
        "max_cost_usd": str(plan.max_cost_usd),
        "streaming_allowed": plan.streaming_allowed,
        "credential_source": "Windows Credential Manager via production Worker",
        "credential_value_recorded": False,
        "internal_authorization": {
            "status": "PENDING",
            "os_process_identity_status": "UNVERIFIED",
            "pid_evidence": "claimed_pid_matches_parent_spawned_pid",
        },
        "request_count_status": "UNVERIFIED",
        "cost_status": "COST_UNVERIFIED",
        "wire_tools_observation": "UNVERIFIED",
    }
    try:
        layout = layout_factory()
        authorization_server = InternalLaunchAuthorizationServer(layout)
        evidence.update(
            {
                "run_id": layout.run_id,
                "temporary_root": str(layout.root),
                "evidence_root": str(layout.evidence_root),
                "database": str(layout.database),
                "pipe_name": layout.pipe_name,
                "worker_id": layout.worker_id,
            }
        )
        fixture = layout.project_root / "README.txt"
        fixture.write_text(
            "Disposable real Provider E1 project. Do not modify.\n",
            encoding="utf-8",
        )
        fingerprint_before = offline_harness.project_fingerprint(
            layout.project_root
        )
        setup_env = real_provider_environment(
            layout,
            role="migration",
            user_id=str(uuid4()),
            api_base_url="http://127.0.0.1:9",
            model=plan.model,
            proxy_url=proxy_url,
        )
        failure_stage = "database_migration"
        offline_harness.run_database_migrations(
            layout,
            setup_env,
            budget,
        )
        failure_stage = "seed_development_user"
        _, user_id = offline_harness.seed_development_user(layout, budget)
        failure_stage = "real_provider_config"
        config_path = write_real_e1_config(
            layout.codex_home,
            plan.model,
        )
        config_evidence = read_real_e1_config_evidence(
            config_path,
            expected_model=plan.model,
        )
        evidence["config"] = config_evidence

        api_port = offline_harness.reserve_loopback_port()
        api_base_url = f"http://127.0.0.1:{api_port}"
        supervisor_env = real_provider_environment(
            layout,
            role="supervisor",
            user_id=user_id,
            api_base_url=api_base_url,
            model=plan.model,
            proxy_url=proxy_url,
        )
        supervisor_env.update(
            authorization_server.child_environment("supervisor")
        )
        worker_env = real_provider_environment(
            layout,
            role="worker",
            user_id=user_id,
            api_base_url=api_base_url,
            model=plan.model,
            proxy_url=proxy_url,
        )
        api_env = real_provider_environment(
            layout,
            role="api",
            user_id=user_id,
            api_base_url=api_base_url,
            model=plan.model,
            proxy_url=proxy_url,
        )
        worker_env.update(
            authorization_server.child_environment("worker")
        )
        api_env.update(
            authorization_server.child_environment("api")
        )

        failure_stage = "supervisor_start"
        children["supervisor"] = offline_harness._spawn_child(
            "supervisor",
            [
                sys.executable,
                str(Path(__file__).resolve()),
                "--supervisor-process",
            ],
            env=supervisor_env,
            layout=layout,
        )
        authorization_server.authorize_child(
            role="supervisor",
            process_id=children["supervisor"].process.pid,
            timeout_seconds=budget.constrain(
                "internal_supervisor_authorization",
                15.0,
            ),
        )
        supervisor_state = offline_harness.wait_supervisor_ready(
            layout,
            [children["supervisor"]],
            budget,
        )

        failure_stage = "worker_start"
        children["worker"] = offline_harness._spawn_child(
            "worker",
            [sys.executable, str(Path(__file__).resolve()), "--worker-process"],
            env=worker_env,
            layout=layout,
        )
        authorization_server.authorize_child(
            role="worker",
            process_id=children["worker"].process.pid,
            timeout_seconds=budget.constrain(
                "internal_worker_authorization",
                15.0,
            ),
        )
        worker_registration = offline_harness.wait_worker_registered(
            layout,
            children["worker"],
            budget,
        )

        failure_stage = "api_start"
        children["api"] = offline_harness._spawn_child(
            "api",
            [
                sys.executable,
                str(Path(__file__).resolve()),
                "--api-process",
                "--port",
                str(api_port),
            ],
            env=api_env,
            layout=layout,
        )
        authorization_server.authorize_child(
            role="api",
            process_id=children["api"].process.pid,
            timeout_seconds=budget.constrain(
                "internal_api_authorization",
                15.0,
            ),
        )
        offline_harness.wait_api_ready(
            api_base_url,
            [children["api"]],
            budget,
        )
        evidence["internal_authorization"] = {
            "status": "VERIFIED",
            "run_id": layout.run_id,
            "roles": ["supervisor", "worker", "api"],
            "one_time_roles": True,
            "token_source": "per_run_secrets_token_urlsafe_48",
            "os_process_identity_status": "UNVERIFIED",
            "pid_evidence": "claimed_pid_matches_parent_spawned_pid",
            "parent_lease": "authenticated_loopback_connection",
        }
        pids = {name: child.process.pid for name, child in children.items()}
        if len(set(pids.values())) != len(pids):
            raise RuntimeError("E1 API, Worker and Supervisor PIDs must differ")
        evidence.update(
            {
                "pids": pids,
                "supervisor_state": supervisor_state,
                "worker_registration": worker_registration,
                "api_health_url": f"{api_base_url}/health",
            }
        )

        failure_stage = "task_create_and_approve"
        audit_window_start = datetime.now(UTC)
        task_identifiers = create_real_e1_task_via_api(
            api_base_url,
            layout,
            budget,
        )
        real_provider_execution_attempted = True
        evidence["real_provider_execution_attempted"] = True
        evidence["task_identifiers"] = task_identifiers
        failure_stage = "task_terminal"
        final_api_task = offline_harness.wait_task_terminal_via_api(
            api_base_url,
            task_identifiers["task_id"],
            budget,
        )
        evidence["api_terminal_task"] = {
            "status": final_api_task["status"],
            "result_summary": final_api_task.get("result_summary"),
            "error_message": final_api_task.get("error_message"),
            "exit_code": final_api_task.get("exit_code"),
        }
        failure_stage = "database_evidence"
        database_evidence = offline_harness.collect_database_evidence(
            layout,
            task_identifiers["task_id"],
            task_identifiers["session_id"],
            budget,
        )
        protocol_evidence = collect_protocol_evidence(
            layout,
            task_identifiers["task_id"],
            budget,
        )
        audit_window_end = datetime.now(UTC)
        try:
            external_audit = (
                request_audit_provider()
                if request_audit_provider is not None
                else None
            )
            request_audit = validate_external_request_audit(
                external_audit,
                plan=plan,
                run_id=layout.run_id,
                window_start=audit_window_start,
                window_end=audit_window_end,
            )
        except Exception as exc:
            request_audit = {
                "status": "FAILED",
                "observed_request_count": None,
                "wire_tools_status": "FAILED",
                "reason": f"{type(exc).__name__}: {exc}",
                "passed": False,
            }
            errors.append(f"Request audit failed: {exc}")
        cost_evidence = evaluate_cost_status(
            max_cost_usd=plan.max_cost_usd,
            usage_entries=list(
                protocol_evidence.get("usage_entries") or []
            ),
            price=price,
        )
        event_validation = offline_harness.validate_event_chain(
            database_evidence["event_types"]
        )
        fingerprint_after = offline_harness.project_fingerprint(
            layout.project_root
        )
        project_unchanged = fingerprint_before == fingerprint_after
        real_e1_result = evaluate_real_e1_result(
            final_api_task=final_api_task,
            database_evidence=database_evidence,
            event_validation=event_validation,
            config_evidence=config_evidence,
            protocol_evidence=protocol_evidence,
            request_audit=request_audit,
            cost_evidence=cost_evidence,
            project_unchanged=project_unchanged,
        )
        task_succeeded = real_e1_result["passed"]
        if request_audit["status"] == "FAILED":
            errors.append("External request count verification failed")
        if request_audit.get("wire_tools_status") == "FAILED":
            errors.append("External request tools verification failed")
        if cost_evidence["cost_status"] == "COST_EXCEEDED":
            errors.append("Estimated Provider cost exceeds approved budget")
        evidence.update(
            {
                "database": database_evidence,
                "event_validation": event_validation,
                "protocol_evidence": protocol_evidence,
                "request_audit": request_audit,
                "cost_evidence": cost_evidence,
                "tool_evidence": real_e1_result,
                "request_count_status": request_audit["status"],
                "wire_tools_observation": request_audit.get(
                    "wire_tools_status",
                    "UNVERIFIED",
                ),
                "cost_status": cost_evidence["cost_status"],
                "real_provider_request_observed": (
                    request_audit["status"] == "VERIFIED"
                ),
                "project_fingerprint_before": fingerprint_before,
                "project_fingerprint_after": fingerprint_after,
                "project_unchanged": project_unchanged,
            }
        )
        worker_scan_port = authorization_server.worker_leak_scan_port
        if worker_scan_port is None:
            credential_leak = {
                "run_id": layout.run_id,
                "task_id": task_identifiers["task_id"],
                "status": "UNVERIFIED",
                "matched_scopes": [],
                "required_scopes": sorted(WorkerLeakScanner.REQUIRED_SCOPES),
                "checked_scopes": [],
                "error": "Worker leak scanner was not authorized",
            }
        else:
            credential_leak = request_worker_leak_scan(
                port=worker_scan_port,
                token=authorization_server.token,
                run_id=layout.run_id,
                task_id=task_identifiers["task_id"],
                in_memory_outputs={
                    "evidence": evidence,
                    "errors": errors,
                    "api_terminal_task": evidence.get("api_terminal_task"),
                    "database": database_evidence,
                    "tool_evidence": real_e1_result,
                },
                timeout_seconds=budget.constrain(
                    "credential_leak_scan",
                    10.0,
                ),
            )
        evidence["credential_leak_check"] = credential_leak
        if credential_leak.get("status") == "LEAK_DETECTED":
            errors.append("Credential leakage was detected in persisted outputs")
        elif credential_leak.get("status") != "PERSISTED_OUTPUTS_VERIFIED":
            errors.append("Credential leakage check was not verified")
        if not task_succeeded:
            errors.append("Real Provider E1 acceptance checks did not pass")
    except offline_harness.HarnessDeadlineExceeded as exc:
        failure_stage = exc.stage
        budget.exhausted = True
        budget.exhausted_stage = exc.stage
        errors.append(f"HarnessDeadlineExceeded: {exc}")
    except Exception as exc:
        if budget.remaining() <= 0:
            budget.exhausted = True
            budget.exhausted_stage = failure_stage
            failure_stage = budget.exhausted_stage
        errors.append(f"{type(exc).__name__}: {exc}")
    finally:
        cleanup_budget = offline_harness.TimeBudget(
            CLEANUP_TIMEOUT_SECONDS,
            clock=monotonic,
        )
        for role in ("api", "worker", "supervisor"):
            child = children.get(role)
            if child is not None:
                cleanup_results.append(
                    offline_harness._stop_child(
                        child,
                        offline_harness.STOP_TIMEOUT_SECONDS,
                        stop_file=(
                            layout.logs / "api.stop"
                            if role == "api"
                            else None
                        ),
                        budget=cleanup_budget,
                        stage=f"cleanup_{role}",
                    )
                )
        if authorization_server is not None:
            authorization_server.close()
        cleanup = offline_harness.evaluate_cleanup(cleanup_results)
        evidence["cleanup"] = {
            "processes": [
                {**item, "classification": offline_harness.classify_process_exit(item)}
                for item in cleanup_results
            ],
            **cleanup,
            "budget_seconds": CLEANUP_TIMEOUT_SECONDS,
            "elapsed_seconds": cleanup_budget.elapsed(),
            "deadline_exceeded": cleanup_budget.exhausted,
            "exhausted_stage": cleanup_budget.exhausted_stage,
        }

    if layout is None:
        evidence.update(
            {
                "status": "FAIL",
                "final_status": "FAIL",
                "errors": errors,
                "elapsed_seconds": round(budget.elapsed(), 6),
                "deadline_exceeded": budget.exhausted,
                "failure_stage": failure_stage,
            }
        )
        return evidence

    pass_status = real_e1_run_passed(
        real_provider_execution_attempted=real_provider_execution_attempted,
        core_checks_passed=task_succeeded,
        request_count_status=evidence["request_count_status"],
        wire_tools_status=evidence["wire_tools_observation"],
        cost_status=evidence["cost_status"],
        errors=errors,
        budget_exhausted=budget.exhausted,
        cleanup=evidence.get("cleanup", {}),
        cleanup_budget_exhausted=cleanup_budget.exhausted,
        credential_leak_status=evidence.get(
            "credential_leak_check",
            {},
        ).get("status", "UNVERIFIED"),
        credential_leak_scopes_complete=set(
            evidence.get("credential_leak_check", {}).get(
                "required_scopes",
                [],
            )
        ).issubset(
            set(
                evidence.get("credential_leak_check", {}).get(
                    "checked_scopes",
                    [],
                )
            )
        ),
    )
    evidence.update(
        {
            "status": "PASS" if pass_status else "FAIL",
            "final_status": "PASS" if pass_status else "FAIL",
            "errors": errors,
            "elapsed_seconds": round(budget.elapsed(), 6),
            "deadline_exceeded": budget.exhausted,
            "failure_stage": (
                budget.exhausted_stage
                if budget.exhausted
                else (failure_stage if errors else None)
            ),
            "cleanup_budget_seconds": CLEANUP_TIMEOUT_SECONDS,
            "cleanup_elapsed_seconds": round(cleanup_budget.elapsed(), 6),
            "cleanup_deadline_exceeded": cleanup_budget.exhausted,
        }
    )
    return offline_harness.finalize_evidence_and_cleanup(
        layout,
        evidence,
        pass_status=pass_status,
        keep_evidence=keep_evidence,
        cleanup_func=offline_harness.cleanup_run_root,
    )


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Explicit one-request real DeepSeek Provider E1"
    )
    parser.add_argument("--model")
    parser.add_argument(
        "--max-real-requests",
        type=int,
        default=MAX_REAL_REQUESTS,
    )
    parser.add_argument("--max-cost-usd")
    parser.add_argument("--allow-streaming", action="store_true")
    parser.add_argument("--execute-real-e1", action="store_true")
    parser.add_argument("--proxy-url")
    parser.add_argument("--input-usd-per-million")
    parser.add_argument("--output-usd-per-million")
    parser.add_argument("--cleanup", action="store_true")
    parser.add_argument("--worker-process", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--api-process", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument(
        "--supervisor-process",
        action="store_true",
        help=argparse.SUPPRESS,
    )
    parser.add_argument("--port", type=int, default=0)
    args = parser.parse_args()
    if args.worker_process:
        _run_real_worker_process()
        return 0
    if args.api_process:
        if not args.port:
            raise RuntimeError("API process requires --port")
        _run_real_api_process(args.port)
        return 0
    if args.supervisor_process:
        _run_real_supervisor_process()
        return 0
    if not args.model or not args.max_cost_usd:
        parser.error("--model and --max-cost-usd are required")
    try:
        price = provider_price_from_strings(
            input_usd_per_million=args.input_usd_per_million,
            output_usd_per_million=args.output_usd_per_million,
        )
    except ValueError as exc:
        parser.error(str(exc))
    evidence = run_real_provider_e1(
        model=args.model,
        max_real_requests=args.max_real_requests,
        max_cost_usd=args.max_cost_usd,
        allow_streaming=args.allow_streaming,
        execute_real_e1=args.execute_real_e1,
        proxy_url=args.proxy_url,
        price=price,
        keep_evidence=not args.cleanup,
    )
    print(json.dumps(evidence, ensure_ascii=False, indent=2))
    return 0 if evidence["status"] in {"PASS", "DRY_RUN"} else 1


if __name__ == "__main__":
    raise SystemExit(main())
