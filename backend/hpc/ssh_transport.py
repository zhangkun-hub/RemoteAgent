"""Controlled OpenSSH/SCP transport for the fixed SUSTech cluster."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from pathlib import Path
import posixpath
import re
import shlex
import subprocess
import threading
from typing import Literal

from backend.security.redaction import redact_text


SUSTECH_ALIAS = "sustech"
SUSTECH_USER = "zhangkun"
DEFAULT_SSH_PATH = r"C:\Windows\System32\OpenSSH\ssh.exe"
DEFAULT_SCP_PATH = r"C:\Windows\System32\OpenSSH\scp.exe"
DEFAULT_CONNECT_TIMEOUT_SECONDS = 10
DEFAULT_COMMAND_TIMEOUT_SECONDS = 30.0
DEFAULT_MAX_OUTPUT_BYTES = 1024 * 1024

_ALLOWED_PROGRAMS = frozenset(
    {
        "hostname",
        "whoami",
        "pwd",
        "sinfo",
        "squeue",
        "sacct",
        "scontrol",
        "sbatch",
        "scancel",
        "mkdir",
        "stat",
        "sha256sum",
        "tail",
        "find",
        "mv",
    }
)
_SAFE_REMOTE_PATH = re.compile(r"^/[A-Za-z0-9._/@+:=, -]+$")
_CONTROL_CHARS = re.compile(r"[\x00-\x1f\x7f]")
_KNOWN_HOST_FAILURES = (
    "host key verification failed",
    "remote host identification has changed",
    "no matching host key type found",
)
_AUTH_FAILURES = (
    "permission denied",
    "authentication failed",
    "no supported authentication methods",
)


class SshTransportError(RuntimeError):
    """Safe, classified SSH/SCP error without raw credential material."""

    def __init__(self, code: str, detail: str | None = None) -> None:
        self.code = code
        self.detail = redact_text(detail) if detail else None
        super().__init__(code)


@dataclass(frozen=True)
class SshCommandResult:
    program: str
    args: tuple[str, ...]
    stdout: str
    stderr: str
    exit_code: int
    stdout_truncated: bool = False
    stderr_truncated: bool = False


@dataclass(frozen=True)
class SshIdentity:
    hostname: str
    user: str
    pwd: str


@dataclass(frozen=True)
class ProcessOutput:
    stdout: bytes
    stderr: bytes
    exit_code: int
    stdout_truncated: bool = False
    stderr_truncated: bool = False


ProcessRunner = Callable[
    [Sequence[str], float, int],
    ProcessOutput,
]


def _normalize_remote_root(value: str | None) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise SshTransportError("remote_root_invalid")
    root = value.strip()
    if (
        not root
        or root != value
        or _CONTROL_CHARS.search(root)
        or not _SAFE_REMOTE_PATH.fullmatch(root)
        or ".." in root.split("/")
        or "//" in root
    ):
        raise SshTransportError("remote_root_invalid")
    normalized = posixpath.normpath(root)
    if normalized in {"/", "."}:
        raise SshTransportError("remote_root_invalid")
    return normalized.rstrip("/")


def validate_remote_path(path: str, allowed_root: str | None) -> str:
    """Validate an absolute remote path strictly beneath an allowed root."""
    if allowed_root is None:
        raise SshTransportError("remote_root_not_configured")
    root = _normalize_remote_root(allowed_root)
    if root is None:
        raise SshTransportError("remote_root_not_configured")
    if not isinstance(path, str) or not path or path != path.strip():
        raise SshTransportError("remote_path_invalid")
    if (
        _CONTROL_CHARS.search(path)
        or not _SAFE_REMOTE_PATH.fullmatch(path)
        or "//" in path
    ):
        raise SshTransportError("remote_path_invalid")
    components = path.split("/")[1:]
    if not components or any(
        component in {"", ".", ".."} for component in components
    ):
        raise SshTransportError("remote_path_invalid")
    normalized = posixpath.normpath(path)
    if normalized != path or not normalized.startswith(root + "/"):
        raise SshTransportError("remote_path_outside_allowed_root")
    return normalized


def _validate_executable(path: str, *, expected_name: str) -> str:
    if not isinstance(path, str) or not path.strip():
        raise SshTransportError("ssh_executable_invalid")
    candidate = Path(path)
    resolved = candidate.resolve(strict=False)
    if any(part.lower() == ".sbx-denybin" for part in resolved.parts):
        raise SshTransportError("ssh_path_shim_forbidden")
    if resolved.name.lower() != expected_name.lower():
        raise SshTransportError("ssh_executable_invalid")
    if not resolved.is_file():
        raise SshTransportError("ssh_executable_missing")
    return str(resolved)


def _validate_remote_arg(value: str) -> str:
    if not isinstance(value, str):
        raise SshTransportError("remote_argument_invalid")
    if not value or len(value) > 4096 or _CONTROL_CHARS.search(value):
        raise SshTransportError("remote_argument_invalid")
    return value


class SshTransport:
    """Execute fixed, arg-vector remote programs through system OpenSSH."""

    def __init__(
        self,
        *,
        alias: str = SUSTECH_ALIAS,
        ssh_path: str = DEFAULT_SSH_PATH,
        scp_path: str = DEFAULT_SCP_PATH,
        allowed_remote_root: str | None = None,
        connect_timeout: int = DEFAULT_CONNECT_TIMEOUT_SECONDS,
        command_timeout: float = DEFAULT_COMMAND_TIMEOUT_SECONDS,
        max_output_bytes: int = DEFAULT_MAX_OUTPUT_BYTES,
        process_runner: ProcessRunner | None = None,
    ) -> None:
        if alias != SUSTECH_ALIAS:
            raise SshTransportError("ssh_alias_not_allowed")
        if (
            isinstance(connect_timeout, bool)
            or not isinstance(connect_timeout, int)
            or connect_timeout <= 0
        ):
            raise SshTransportError("ssh_connect_timeout_invalid")
        if (
            isinstance(command_timeout, bool)
            or not isinstance(command_timeout, (int, float))
            or command_timeout <= 0
        ):
            raise SshTransportError("ssh_command_timeout_invalid")
        if (
            isinstance(max_output_bytes, bool)
            or not isinstance(max_output_bytes, int)
            or max_output_bytes <= 0
        ):
            raise SshTransportError("ssh_output_limit_invalid")

        self.alias = alias
        self.ssh_path = _validate_executable(
            ssh_path,
            expected_name="ssh.exe",
        )
        self.scp_path = _validate_executable(
            scp_path,
            expected_name="scp.exe",
        )
        self.allowed_remote_root = _normalize_remote_root(
            allowed_remote_root
        )
        self.connect_timeout = connect_timeout
        self.command_timeout = float(command_timeout)
        self.max_output_bytes = max_output_bytes
        self._process_runner = process_runner

    def run_command(
        self,
        program: str,
        args: Sequence[str] = (),
        *,
        timeout: float | None = None,
    ) -> SshCommandResult:
        """Run one allowlisted remote executable using argv, never a local shell."""
        if program not in _ALLOWED_PROGRAMS:
            raise SshTransportError("remote_program_not_allowed")
        raw_args = tuple(
            _validate_remote_arg(
                _validate_arg_for_program(program, arg)
            )
            for arg in args
        )
        validated_args = self._validate_command_arguments(
            program,
            raw_args,
        )
        remote_command = shlex.join([program, *validated_args])
        argv = [
            self.ssh_path,
            "-o",
            "BatchMode=yes",
            "-o",
            f"ConnectTimeout={self.connect_timeout}",
            "-o",
            "StrictHostKeyChecking=yes",
            self.alias,
            remote_command,
        ]
        effective_timeout = (
            self.command_timeout if timeout is None else float(timeout)
        )
        if effective_timeout <= 0:
            raise SshTransportError("ssh_command_timeout_invalid")
        output = self._execute(
            argv,
            timeout=effective_timeout,
            max_output_bytes=self.max_output_bytes,
        )
        return self._command_result(
            program=program,
            args=validated_args,
            output=output,
        )

    def _validate_command_arguments(
        self,
        program: str,
        args: tuple[str, ...],
    ) -> tuple[str, ...]:
        if program in {
            "hostname",
            "whoami",
            "pwd",
            "sinfo",
            "squeue",
            "sacct",
            "scontrol",
            "sbatch",
            "scancel",
        }:
            return args
        if program == "mkdir":
            if len(args) != 3 or args[:2] != ("-m", "700"):
                raise SshTransportError("remote_argument_not_allowed")
            self._validate_configured_path(args[2])
            return args
        if program == "stat":
            if (
                len(args) != 3
                or args[:2] != ("-c", "%F|%s")
            ):
                raise SshTransportError("remote_argument_not_allowed")
            self._validate_configured_path(
                args[2],
                allow_root=True,
            )
            return args
        if program == "sha256sum":
            if len(args) != 1:
                raise SshTransportError("remote_argument_not_allowed")
            self._validate_configured_path(args[0])
            return args
        if program == "tail":
            if (
                len(args) != 3
                or args[0] != "-c"
                or not args[1].isdigit()
                or not 1 <= int(args[1]) <= 262_144
            ):
                raise SshTransportError("remote_argument_not_allowed")
            self._validate_configured_path(args[2])
            return args
        if program == "find":
            if (
                len(args) != 7
                or args[:6]
                != (
                    "-mindepth",
                    "1",
                    "-maxdepth",
                    "1",
                    "-printf",
                    "%y|%f|%s\\n",
                )
            ):
                raise SshTransportError("remote_argument_not_allowed")
            self._validate_configured_path(args[6])
            return args
        if program == "mv":
            if (
                len(args) != 4
                or args[:2]
                != ("--no-clobber", "--no-target-directory")
            ):
                raise SshTransportError("remote_argument_not_allowed")
            source = self._validate_configured_path(args[2])
            destination = self._validate_configured_path(args[3])
            if posixpath.dirname(source) != posixpath.dirname(destination):
                raise SshTransportError("remote_argument_not_allowed")
            return (args[0], args[1], source, destination)
        raise SshTransportError("remote_argument_not_allowed")

    def _validate_configured_path(
        self,
        path: str,
        *,
        allow_root: bool = False,
    ) -> str:
        if (
            allow_root
            and self.allowed_remote_root is not None
            and path == self.allowed_remote_root
        ):
            return path
        try:
            return validate_remote_path(
                path,
                self.allowed_remote_root,
            )
        except SshTransportError as exc:
            raise SshTransportError(
                "remote_argument_not_allowed",
                exc.code,
            ) from exc

    def run_identity(self) -> SshIdentity:
        """Read-only connectivity check: hostname, whoami, pwd."""
        values: dict[str, str] = {}
        for program in ("hostname", "whoami", "pwd"):
            result = self.run_command(program)
            if result.exit_code != 0:
                raise SshTransportError(
                    "ssh_identity_failed",
                    result.stderr,
                )
            value = result.stdout.strip().splitlines()
            if not value or not value[0].strip():
                raise SshTransportError("ssh_identity_invalid")
            values[program] = value[0].strip()
        return SshIdentity(
            hostname=values["hostname"],
            user=values["whoami"],
            pwd=values["pwd"],
        )

    def check_connection(self) -> SshIdentity:
        return self.run_identity()

    def copy_file(
        self,
        *,
        direction: Literal["upload", "download"],
        local_path: str | Path,
        remote_path: str,
        timeout: float | None = None,
    ) -> SshCommandResult:
        """Controlled SCP wrapper; HPC-1A does not call this in real smoke."""
        if direction not in {"upload", "download"}:
            raise SshTransportError("scp_direction_invalid")
        local = Path(local_path)
        if not local.is_absolute():
            raise SshTransportError("local_path_invalid")
        if _CONTROL_CHARS.search(str(local)):
            raise SshTransportError("local_path_invalid")
        remote = validate_remote_path(remote_path, self.allowed_remote_root)
        source = str(local)
        destination = f"{self.alias}:{remote}"
        if direction == "download":
            source, destination = destination, source
        argv = [
            self.scp_path,
            "-o",
            "BatchMode=yes",
            "-o",
            f"ConnectTimeout={self.connect_timeout}",
            "-o",
            "StrictHostKeyChecking=yes",
            source,
            destination,
        ]
        effective_timeout = (
            self.command_timeout if timeout is None else float(timeout)
        )
        if effective_timeout <= 0:
            raise SshTransportError("ssh_command_timeout_invalid")
        output = self._execute(
            argv,
            timeout=effective_timeout,
            max_output_bytes=self.max_output_bytes,
        )
        return self._command_result(
            program="scp",
            args=(source, destination),
            output=output,
        )

    def _execute(
        self,
        argv: Sequence[str],
        *,
        timeout: float,
        max_output_bytes: int,
    ) -> ProcessOutput:
        try:
            if self._process_runner is not None:
                output = self._process_runner(
                    argv,
                    timeout,
                    max_output_bytes,
                )
            else:
                output = self._run_subprocess(
                    argv,
                    timeout=timeout,
                    max_output_bytes=max_output_bytes,
                )
        except SshTransportError:
            raise
        except subprocess.TimeoutExpired as exc:
            raise SshTransportError("ssh_timeout") from exc
        except OSError as exc:
            raise SshTransportError("ssh_unavailable") from exc
        if output.exit_code == 255:
            lower = output.stderr.decode(
                "utf-8",
                errors="replace",
            ).lower()
            if any(marker in lower for marker in _KNOWN_HOST_FAILURES):
                raise SshTransportError(
                    "ssh_host_key_verification_failed",
                )
            if any(marker in lower for marker in _AUTH_FAILURES):
                raise SshTransportError("ssh_authentication_failed")
            raise SshTransportError("ssh_connection_failed")
        return output

    @staticmethod
    def _command_result(
        *,
        program: str,
        args: Sequence[str],
        output: ProcessOutput,
    ) -> SshCommandResult:
        stdout = redact_text(
            output.stdout.decode("utf-8", errors="replace")
        )
        stderr = redact_text(
            output.stderr.decode("utf-8", errors="replace")
        )
        return SshCommandResult(
            program=program,
            args=tuple(args),
            stdout=stdout,
            stderr=stderr,
            exit_code=output.exit_code,
            stdout_truncated=output.stdout_truncated,
            stderr_truncated=output.stderr_truncated,
        )

    @staticmethod
    def _run_subprocess(
        argv: Sequence[str],
        *,
        timeout: float,
        max_output_bytes: int,
    ) -> ProcessOutput:
        creationflags = getattr(subprocess, "CREATE_NO_WINDOW", 0)
        try:
            process = subprocess.Popen(
                list(argv),
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                shell=False,
                creationflags=creationflags,
            )
        except OSError as exc:
            raise SshTransportError("ssh_unavailable") from exc

        holders = [bytearray(), bytearray()]
        truncated = [False, False]

        def drain(stream, index: int) -> None:
            remaining = max_output_bytes
            try:
                while True:
                    chunk = stream.read(8192)
                    if not chunk:
                        return
                    if remaining > 0:
                        if len(chunk) <= remaining:
                            holders[index].extend(chunk)
                            remaining -= len(chunk)
                        else:
                            holders[index].extend(chunk[:remaining])
                            remaining = 0
                            truncated[index] = True
                    elif chunk:
                        truncated[index] = True
            finally:
                try:
                    stream.close()
                except Exception:
                    pass

        threads = [
            threading.Thread(
                target=drain,
                args=(process.stdout, 0),
                name="remote-agent-ssh-stdout",
                daemon=True,
            ),
            threading.Thread(
                target=drain,
                args=(process.stderr, 1),
                name="remote-agent-ssh-stderr",
                daemon=True,
            ),
        ]
        for thread in threads:
            thread.start()
        try:
            try:
                exit_code = process.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
                raise SshTransportError("ssh_timeout") from None
        finally:
            for thread in threads:
                thread.join(timeout=2)
        return ProcessOutput(
            stdout=bytes(holders[0]),
            stderr=bytes(holders[1]),
            exit_code=exit_code,
            stdout_truncated=truncated[0],
            stderr_truncated=truncated[1],
        )


def _validate_arg_for_program(program: str, value: str) -> str:
    if not isinstance(value, str) or not value:
        raise SshTransportError("remote_argument_invalid")
    if program in {"hostname", "whoami", "pwd"} and value:
        raise SshTransportError("remote_argument_not_allowed")
    return value
