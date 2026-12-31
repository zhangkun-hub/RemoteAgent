"""Dedicated stdio MCP server for approved Project file operations."""

from __future__ import annotations

import json
import os
from pathlib import Path
import re
import sys
from uuid import UUID

_REPO_ROOT = Path(__file__).resolve().parents[2]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

TOOL_NAME = "execute_approved_file_operations"


def _send(payload: dict) -> None:
    sys.stdout.write(
        json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
        + "\n"
    )
    sys.stdout.flush()


def _required_uuid(name: str) -> UUID:
    value = os.environ.get(name)
    if not value:
        raise ValueError("missing_execution_context")
    try:
        return UUID(value)
    except ValueError as exc:
        raise ValueError("invalid_execution_context") from exc


def _authorize() -> dict:
    from backend.process.ipc import named_pipe_request

    execution_id = _required_uuid("REMOTE_AGENT_EXECUTION_ID")
    job_id = _required_uuid("REMOTE_AGENT_JOB_ID")
    task_id = _required_uuid("REMOTE_AGENT_TASK_ID")
    pipe_name = os.environ.get(
        "REMOTE_AGENT_SUPERVISOR_PIPE_NAME",
        "RemoteAgent.ProcessSupervisor.v1",
    )
    response = named_pipe_request(
        pipe_name,
        {
            "operation": "file_operation_authorize",
            "execution_id": str(execution_id),
            "job_id": str(job_id),
            "process_id": os.getpid(),
        },
        connect_retries=1,
        connect_backoff=0.05,
    )
    result = response.get("result")
    if (
        not response.get("ok")
        or not isinstance(result, dict)
        or result.get("authorized") is not True
        or result.get("task_id") != str(task_id)
        or result.get("execution_id") != str(execution_id)
        or result.get("job_id") != str(job_id)
    ):
        raise PermissionError("file_operation_not_authorized")
    return result


def _execute() -> dict:
    from sqlalchemy import create_engine, select
    from sqlalchemy.orm import sessionmaker

    from backend.services.project_file_operation_service import (
        execute_approved_file_operations,
    )
    from backend.settings import Settings
    from backend.storage.models import Approval, Task

    authorization = _authorize()
    execution_id = UUID(authorization["execution_id"])
    job_id = UUID(authorization["job_id"])
    task_id = UUID(authorization["task_id"])
    pipe_name = os.environ.get(
        "REMOTE_AGENT_SUPERVISOR_PIPE_NAME",
        "RemoteAgent.ProcessSupervisor.v1",
    )

    def pipe_request(command: str, **payload) -> dict:
        from backend.process.ipc import named_pipe_request

        response = named_pipe_request(
            pipe_name,
            {
                "operation": command,
                "execution_id": str(execution_id),
                "job_id": str(job_id),
                "process_id": os.getpid(),
                **payload,
            },
            connect_retries=1,
            connect_backoff=0.05,
        )
        if not response.get("ok") or not isinstance(
            response.get("result"),
            dict,
        ):
            raise PermissionError(
                "operation_lease_supervisor_unavailable"
            )
        return response["result"]

    def acquire_lease(operation_id: UUID) -> str:
        result = pipe_request(
            "file_operation_lease_acquire",
            operation_id=str(operation_id),
        )
        if (
            result.get("leased") is not True
            or result.get("execution_id") != str(execution_id)
            or result.get("job_id") != str(job_id)
            or result.get("task_id") != str(task_id)
            or result.get("operation_id") != str(operation_id)
            or result.get("process_id") != os.getpid()
            or not isinstance(result.get("lease_id"), str)
        ):
            raise PermissionError(
                str(
                    result.get("reason")
                    or "operation_lease_rejected"
                )
            )
        return result["lease_id"]

    def release_lease(operation_id: UUID, lease_id: str) -> None:
        result = pipe_request(
            "file_operation_lease_release",
            operation_id=str(operation_id),
            lease_id=lease_id,
        )
        if result.get("released") is not True:
            raise PermissionError("operation_lease_release_failed")

    def owner_active(owner_pid: int) -> bool:
        result = pipe_request(
            "file_operation_owner_status",
            owner_pid=int(owner_pid),
        )
        if result.get("active") is True:
            return True
        if result.get("active") is False:
            return False
        raise PermissionError("operation_owner_state_unknown")

    database_url = os.environ.get("REMOTE_AGENT_DATABASE_URL")
    if not database_url:
        raise RuntimeError("database_unavailable")
    settings = Settings()
    if settings.database_url != database_url:
        raise RuntimeError("database_configuration_mismatch")
    engine = create_engine(
        database_url,
        connect_args=(
            {"check_same_thread": False}
            if database_url.startswith("sqlite")
            else {}
        ),
    )
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    try:
        with factory() as db:
            task = db.get(Task, task_id)
            approvals = list(
                db.scalars(
                    select(Approval).where(
                        Approval.task_id == task_id,
                        Approval.approval_type == "task_execution",
                        Approval.status == "approved",
                    )
                )
            )
            if task is None or len(approvals) != 1:
                raise PermissionError("approval_binding_mismatch")
            return execute_approved_file_operations(
                db,
                settings,
                task=task,
                approval=approvals[0],
                execution_id=execution_id,
                job_id=job_id,
                gate_epoch=int(authorization["gate_epoch"]),
                operation_lease_acquire=acquire_lease,
                operation_lease_release=release_lease,
                operation_owner_active=owner_active,
            )
    finally:
        engine.dispose()


def _handle_request(request: object) -> dict | None:
    if not isinstance(request, dict):
        return None
    request_id = request.get("id")
    method = request.get("method")
    params = request.get("params")
    if request_id is None:
        return None
    if method == "initialize":
        protocol = (
            params.get("protocolVersion", "2025-06-18")
            if isinstance(params, dict)
            else "2025-06-18"
        )
        return {
            "jsonrpc": "2.0",
            "id": request_id,
            "result": {
                "protocolVersion": protocol,
                "capabilities": {"tools": {}},
                "serverInfo": {
                    "name": "remoteagent-controlled-file-operations",
                    "version": "1.0.0",
                },
            },
        }
    if method == "tools/list":
        return {
            "jsonrpc": "2.0",
            "id": request_id,
            "result": {
                "tools": [
                    {
                        "name": TOOL_NAME,
                        "description": (
                            "Execute the single immutable file-operation set "
                            "approved for this RemoteAgent execution. Takes no "
                            "paths, content, IDs, or other model arguments."
                        ),
                        "inputSchema": {
                            "type": "object",
                            "properties": {},
                            "additionalProperties": False,
                        },
                    }
                ]
            },
        }
    if method == "tools/call":
        name = (
            params.get("name")
            if isinstance(params, dict)
            else None
        )
        arguments = (
            params.get("arguments", {})
            if isinstance(params, dict)
            else {}
        )
        if name != TOOL_NAME:
            return {
                "jsonrpc": "2.0",
                "id": request_id,
                "error": {
                    "code": -32601,
                    "message": "tool not found",
                },
            }
        if arguments not in ({}, None):
            result = {
                "content": [
                    {
                        "type": "text",
                        "text": "invalid_arguments",
                    }
                ],
                "isError": True,
            }
        else:
            try:
                outcome = _execute()
            except Exception as exc:
                raw_code = str(exc)
                safe_code = raw_code
                if (
                    not raw_code
                    or len(raw_code) > 100
                    or re.fullmatch(
                        r"[A-Za-z0-9_.:-]+",
                        raw_code,
                    )
                    is None
                ):
                    safe_code = "file_operation_failed"
                result = {
                    "content": [
                        {
                            "type": "text",
                            "text": json.dumps(
                                {
                                    "state": "failed",
                                    "error_code": safe_code,
                                },
                                separators=(",", ":"),
                            ),
                        }
                    ],
                    "isError": True,
                }
            else:
                terminal_error = outcome.get("state") != "completed"
                result = {
                    "content": [
                        {
                            "type": "text",
                            "text": json.dumps(
                                outcome,
                                ensure_ascii=False,
                                separators=(",", ":"),
                            ),
                        }
                    ],
                    "isError": terminal_error,
                }
        return {
            "jsonrpc": "2.0",
            "id": request_id,
            "result": result,
        }
    return {
        "jsonrpc": "2.0",
        "id": request_id,
        "error": {
            "code": -32601,
            "message": "method not found",
        },
    }


def main() -> int:
    for line in sys.stdin:
        try:
            request = json.loads(line)
        except Exception:
            continue
        response = _handle_request(request)
        if response is not None:
            _send(response)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
