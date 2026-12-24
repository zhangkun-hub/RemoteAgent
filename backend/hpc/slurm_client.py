"""Structured, fixed-template Slurm commands over the SSH transport."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta, timezone
import re

from backend.hpc.ssh_transport import (
    SUSTECH_USER,
    SshCommandResult,
    SshTransportError,
    validate_remote_path,
)


SUSTECH_PARTITION = "256G56c"
SUSTECH_CLUSTER_NAME = "phyhpc"
SUSTECH_TIMEZONE = timezone(timedelta(hours=8))
SLURM_JOB_ID_PATTERN = re.compile(r"^[1-9][0-9]{0,19}$")
SLURM_JOB_NAME_PATTERN = re.compile(
    r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$"
)
REMOTE_AGENT_JOB_NAME_PATTERN = re.compile(r"^ra-[0-9a-f]{24}$")
_SACCT_JOB_ID_PATTERN = re.compile(
    r"^[1-9][0-9]{0,19}(?:\.[A-Za-z0-9_.-]+)?$"
)
_SAFE_USER = re.compile(r"^[A-Za-z0-9_.-]{1,64}$")
_EXIT_CODE = re.compile(r"^(-?\d+):(-?\d+)$")
_SCONTROL_FIELD = re.compile(
    r"(?:^|\s)([A-Za-z][A-Za-z0-9_]*)=(.*?)"
    r"(?=(?:\s+[A-Za-z][A-Za-z0-9_]*=)|(?:\s*$))",
    re.DOTALL,
)
_SQUEUE_FORMAT = "%i|%T|%j|%N|%M"
_SACCT_FIELDS = (
    "JobIDRaw",
    "JobID",
    "JobName",
    "State",
    "ExitCode",
    "Elapsed",
    "AllocCPUS",
    "ReqMem",
    "Partition",
    "NodeList",
    "Submit",
    "Start",
    "End",
    "WorkDir",
)
_SACCT_FORMAT = ",".join(_SACCT_FIELDS)

_STATE_ALIASES: Mapping[str, str] = {
    "PENDING": "PENDING",
    "CONFIGURING": "PENDING",
    "REQUEUED": "PENDING",
    "RUNNING": "RUNNING",
    "COMPLETING": "RUNNING",
    "SUSPENDED": "RUNNING",
    "COMPLETED": "COMPLETED",
    "CANCELLED": "CANCELLED",
    "TIMEOUT": "TIMED_OUT",
    "FAILED": "FAILED",
    "OUT_OF_MEMORY": "FAILED",
    "NODE_FAIL": "FAILED",
    "BOOT_FAIL": "FAILED",
    "DEADLINE": "FAILED",
    "PREEMPTED": "FAILED",
    "REVOKED": "FAILED",
}


class SlurmClientError(RuntimeError):
    """Safe Slurm command failure with a stable error code."""

    def __init__(self, code: str, detail: str | None = None) -> None:
        self.code = code
        self.detail = detail
        super().__init__(code)


@dataclass(frozen=True)
class SlurmQueueJob:
    job_id: str
    raw_state: str
    state: str
    name: str
    node_list: str
    elapsed: str


@dataclass(frozen=True)
class SlurmAccounting:
    job_id: str
    job_name: str
    raw_state: str
    state: str
    exit_code_raw: str
    exit_status: int | None
    signal: int | None
    elapsed: str
    alloc_cpus: int | None
    req_mem: str
    partition: str
    node_list: str
    start: str
    end: str
    work_dir: str
    is_step: bool
    job_id_raw: str | None = None
    submit_time: datetime | None = None


@dataclass(frozen=True)
class SlurmJobDetails:
    job_id: str
    job_name: str
    work_dir: str
    command: str
    stdout_path: str
    stderr_path: str
    raw_state: str
    partition: str
    submit_time: datetime


def normalize_slurm_state(raw_state: str) -> str:
    """Map Slurm states (including 'CANCELLED by ...') to a stable state."""
    if not isinstance(raw_state, str) or not raw_state.strip():
        return "UNKNOWN"
    token = raw_state.strip().split()[0].upper()
    return _STATE_ALIASES.get(token, "UNKNOWN")


def parse_slurm_job_id(value: str) -> str:
    if not isinstance(value, str) or not SLURM_JOB_ID_PATTERN.fullmatch(
        value.strip()
    ):
        raise SlurmClientError("slurm_job_id_invalid")
    return value.strip()


def parse_sbatch_output(value: str) -> str:
    """Parse Slurm 21.08 `sbatch --parsable` output fail-closed."""
    if not isinstance(value, str):
        raise SlurmClientError("slurm_submit_result_unknown")
    lines = value.splitlines()
    if len(lines) != 1:
        raise SlurmClientError("slurm_submit_result_unknown")
    line = lines[0]
    if not line or line != line.strip():
        raise SlurmClientError("slurm_submit_result_unknown")
    fields = line.split(";")
    if len(fields) not in {1, 2}:
        raise SlurmClientError("slurm_submit_result_unknown")
    job_id = fields[0]
    if not SLURM_JOB_ID_PATTERN.fullmatch(job_id):
        raise SlurmClientError("slurm_submit_result_unknown")
    if len(fields) == 2 and fields[1] != SUSTECH_CLUSTER_NAME:
        raise SlurmClientError("slurm_submit_result_unknown")
    return job_id


def _parse_slurm_time(value: str) -> datetime | None:
    if not isinstance(value, str):
        return None
    normalized = value.strip()
    if not normalized or normalized.lower() in {
        "none",
        "unknown",
        "n/a",
    }:
        return None
    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=SUSTECH_TIMEZONE)
    return parsed.astimezone(UTC)


def _parse_exit_code(value: str) -> tuple[int | None, int | None]:
    match = _EXIT_CODE.fullmatch(value.strip())
    if match is None:
        return None, None
    return int(match.group(1)), int(match.group(2))


def _parse_scontrol_details(
    output: str,
    expected_job_id: str,
) -> SlurmJobDetails:
    fields: dict[str, str] = {}
    for key, value in _SCONTROL_FIELD.findall(output):
        if key in fields:
            raise SlurmClientError("slurm_inspect_output_invalid")
        fields[key] = value.strip()
    required = (
        "JobId",
        "JobName",
        "WorkDir",
        "Command",
        "StdOut",
        "StdErr",
        "JobState",
        "Partition",
        "SubmitTime",
    )
    if any(not fields.get(key) for key in required):
        raise SlurmClientError("slurm_inspect_output_invalid")
    if fields["JobId"] != expected_job_id:
        raise SlurmClientError("slurm_inspect_output_invalid")
    submit_time = _parse_slurm_time(fields["SubmitTime"])
    if submit_time is None:
        raise SlurmClientError("slurm_inspect_output_invalid")
    return SlurmJobDetails(
        job_id=fields["JobId"],
        job_name=fields["JobName"],
        work_dir=fields["WorkDir"],
        command=fields["Command"],
        stdout_path=fields["StdOut"],
        stderr_path=fields["StdErr"],
        raw_state=fields["JobState"],
        partition=fields["Partition"],
        submit_time=submit_time,
    )


def _parse_sacct_rows(output: str) -> list[SlurmAccounting]:
    rows: list[SlurmAccounting] = []
    for line in output.splitlines():
        if not line.strip():
            continue
        fields = line.split("|", len(_SACCT_FIELDS) - 1)
        if len(fields) != len(_SACCT_FIELDS):
            raise SlurmClientError("slurm_sacct_output_invalid")
        job_id_raw = fields[0].strip()
        job_id = fields[1].strip()
        if (
            not _SACCT_JOB_ID_PATTERN.fullmatch(job_id_raw)
            or not _SACCT_JOB_ID_PATTERN.fullmatch(job_id)
        ):
            raise SlurmClientError("slurm_sacct_output_invalid")
        raw_state = fields[3].strip()
        exit_code_raw = fields[4].strip()
        exit_status, signal = _parse_exit_code(exit_code_raw)
        alloc_cpus_raw = fields[6].strip()
        try:
            alloc_cpus = int(alloc_cpus_raw) if alloc_cpus_raw else None
        except ValueError as exc:
            raise SlurmClientError(
                "slurm_sacct_output_invalid"
            ) from exc
        rows.append(
            SlurmAccounting(
                job_id=job_id,
                job_id_raw=job_id_raw,
                job_name=fields[2].strip(),
                raw_state=raw_state,
                state=normalize_slurm_state(raw_state),
                exit_code_raw=exit_code_raw,
                exit_status=exit_status,
                signal=signal,
                elapsed=fields[5].strip(),
                alloc_cpus=alloc_cpus,
                req_mem=fields[7].strip(),
                partition=fields[8].strip(),
                node_list=fields[9].strip(),
                submit_time=_parse_slurm_time(fields[10]),
                start=fields[11].strip(),
                end=fields[12].strip(),
                work_dir=fields[13].strip(),
                is_step="." in job_id,
            )
        )
    return rows


class SlurmClient:
    """Fixed SUSTech Slurm operations; never accepts arbitrary shell text."""

    def __init__(
        self,
        transport,
        *,
        allowed_remote_root: str | None = None,
        user: str = SUSTECH_USER,
        partition: str = SUSTECH_PARTITION,
        ownership_guard: Callable[[str], bool] | None = None,
    ) -> None:
        if user != SUSTECH_USER or not _SAFE_USER.fullmatch(user):
            raise SlurmClientError("slurm_user_not_allowed")
        if partition != SUSTECH_PARTITION:
            raise SlurmClientError("slurm_partition_not_allowed")
        self.transport = transport
        self.user = user
        self.partition = partition
        self.allowed_remote_root = (
            allowed_remote_root
            if allowed_remote_root is not None
            else getattr(transport, "allowed_remote_root", None)
        )
        self.ownership_guard = ownership_guard

    def _run(self, program: str, args: tuple[str, ...]) -> SshCommandResult:
        try:
            return self.transport.run_command(program, args)
        except SshTransportError as exc:
            raise SlurmClientError(
                f"slurm_{program}_unavailable",
                exc.code,
            ) from exc

    def sinfo(self) -> str:
        result = self._run("sinfo", ("-s",))
        if result.exit_code != 0:
            raise SlurmClientError("slurm_sinfo_failed")
        return result.stdout

    def squeue(self) -> list[SlurmQueueJob]:
        result = self._run(
            "squeue",
            ("-u", self.user, "-h", "-o", _SQUEUE_FORMAT),
        )
        if result.exit_code != 0:
            raise SlurmClientError("slurm_squeue_failed")
        jobs: list[SlurmQueueJob] = []
        for line in result.stdout.splitlines():
            if not line.strip():
                continue
            fields = line.split("|")
            if len(fields) != 5:
                raise SlurmClientError("slurm_squeue_output_invalid")
            raw_state = fields[1].strip()
            jobs.append(
                SlurmQueueJob(
                    job_id=parse_slurm_job_id(fields[0]),
                    raw_state=raw_state,
                    state=normalize_slurm_state(raw_state),
                    name=fields[2].strip(),
                    node_list=fields[3].strip(),
                    elapsed=fields[4].strip(),
                )
            )
        return jobs

    def squeue_job(self, job_id: str) -> SlurmQueueJob | None:
        validated_id = parse_slurm_job_id(job_id)
        result = self._run(
            "squeue",
            ("-j", validated_id, "-h", "-o", _SQUEUE_FORMAT),
        )
        if result.exit_code != 0:
            raise SlurmClientError("slurm_squeue_failed")
        lines = [
            line for line in result.stdout.splitlines() if line.strip()
        ]
        if not lines:
            return None
        if len(lines) != 1:
            raise SlurmClientError("slurm_squeue_output_invalid")
        fields = lines[0].split("|")
        if len(fields) != 5:
            raise SlurmClientError("slurm_squeue_output_invalid")
        raw_state = fields[1].strip()
        return SlurmQueueJob(
            job_id=parse_slurm_job_id(fields[0]),
            raw_state=raw_state,
            state=normalize_slurm_state(raw_state),
            name=fields[2].strip(),
            node_list=fields[3].strip(),
            elapsed=fields[4].strip(),
        )

    def sacct(self, job_id: str) -> list[SlurmAccounting]:
        validated_id = parse_slurm_job_id(job_id)
        result = self._run(
            "sacct",
            (
                "-j",
                validated_id,
                f"--format={_SACCT_FORMAT}",
                "-P",
                "-n",
            ),
        )
        if result.exit_code != 0:
            raise SlurmClientError("slurm_sacct_failed")
        return _parse_sacct_rows(result.stdout)

    def sacct_by_name(
        self,
        job_name: str,
        *,
        lookback_days: int = 90,
    ) -> list[SlurmAccounting]:
        """Query recent accounting rows for one server-generated job name."""
        if (
            not isinstance(job_name, str)
            or not REMOTE_AGENT_JOB_NAME_PATTERN.fullmatch(job_name)
        ):
            raise SlurmClientError("slurm_service_job_name_invalid")
        if (
            isinstance(lookback_days, bool)
            or not isinstance(lookback_days, int)
            or not 1 <= lookback_days <= 3650
        ):
            raise SlurmClientError("slurm_sacct_window_invalid")
        result = self._run(
            "sacct",
            (
                f"--name={job_name}",
                f"--starttime=now-{lookback_days}days",
                f"--format={_SACCT_FORMAT}",
                "-P",
                "-n",
            ),
        )
        if result.exit_code != 0:
            raise SlurmClientError("slurm_sacct_failed")
        return _parse_sacct_rows(result.stdout)

    def inspect(self, job_id: str) -> str:
        validated_id = parse_slurm_job_id(job_id)
        result = self._run(
            "scontrol",
            ("show", "job", validated_id),
        )
        if result.exit_code != 0:
            raise SlurmClientError("slurm_inspect_failed")
        return result.stdout

    def inspect_job(self, job_id: str) -> SlurmJobDetails:
        validated_id = parse_slurm_job_id(job_id)
        return _parse_scontrol_details(
            self.inspect(validated_id),
            validated_id,
        )

    def submit(
        self,
        script_path: str,
        *,
        job_name: str | None = None,
        remote_workdir: str | None = None,
        stdout_path: str | None = None,
        stderr_path: str | None = None,
    ) -> str:
        """Submit one validated remote script path with `sbatch --parsable`."""
        try:
            normalized = validate_remote_path(
                script_path,
                self.allowed_remote_root,
            )
        except SshTransportError as exc:
            raise SlurmClientError(
                "slurm_script_path_invalid",
                exc.code,
            ) from exc
        metadata = (
            job_name,
            remote_workdir,
            stdout_path,
            stderr_path,
        )
        if any(value is not None for value in metadata):
            if any(value is None for value in metadata):
                raise SlurmClientError("slurm_submit_metadata_invalid")
            assert job_name is not None
            assert remote_workdir is not None
            assert stdout_path is not None
            assert stderr_path is not None
            if not SLURM_JOB_NAME_PATTERN.fullmatch(job_name):
                raise SlurmClientError("slurm_job_name_invalid")
            try:
                normalized_workdir = validate_remote_path(
                    remote_workdir,
                    self.allowed_remote_root,
                )
                normalized_stdout = validate_remote_path(
                    stdout_path,
                    self.allowed_remote_root,
                )
                normalized_stderr = validate_remote_path(
                    stderr_path,
                    self.allowed_remote_root,
                )
            except SshTransportError as exc:
                raise SlurmClientError(
                    "slurm_submit_metadata_invalid",
                    exc.code,
                ) from exc
        args = ["--parsable", f"--partition={self.partition}"]
        if job_name is not None:
            args.extend(
                (
                    f"--job-name={job_name}",
                    f"--chdir={normalized_workdir}",
                    f"--output={normalized_stdout}",
                    f"--error={normalized_stderr}",
                )
            )
        args.append(normalized)
        result = self._run(
            "sbatch",
            tuple(args),
        )
        if result.exit_code != 0:
            raise SlurmClientError("slurm_submit_rejected")
        return parse_sbatch_output(result.stdout)

    def cancel(self, job_id: str) -> SshCommandResult:
        """Cancel only a job explicitly verified as RemoteAgent-owned."""
        validated_id = parse_slurm_job_id(job_id)
        if self.ownership_guard is None:
            raise SlurmClientError("slurm_cancel_not_owned")
        if self.ownership_guard(validated_id) is not True:
            raise SlurmClientError("slurm_cancel_not_owned")
        result = self._run("scancel", (validated_id,))
        if result.exit_code != 0:
            raise SlurmClientError("slurm_cancel_failed")
        return result
