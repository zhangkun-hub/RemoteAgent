from datetime import UTC, datetime

import pytest

from backend.hpc.slurm_client import (
    SUSTECH_CLUSTER_NAME,
    SlurmClient,
    SlurmClientError,
    normalize_slurm_state,
    parse_sbatch_output,
)
from backend.hpc.ssh_transport import SshCommandResult, SshTransportError


class FakeTransport:
    allowed_remote_root = "/share/home/zhangkun/RemoteAgent"

    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = []

    def run_command(self, program, args=(), *, timeout=None):
        self.calls.append((program, tuple(args), timeout))
        if not self.responses:
            raise AssertionError(f"unexpected remote call {program} {args}")
        response = self.responses.pop(0)
        if isinstance(response, BaseException):
            raise response
        return response


def _result(program, stdout="", stderr="", exit_code=0):
    return SshCommandResult(
        program=program,
        args=(),
        stdout=stdout,
        stderr=stderr,
        exit_code=exit_code,
    )


def _client(responses, **kwargs):
    transport = FakeTransport(responses)
    client = SlurmClient(transport, **kwargs)
    return client, transport


def test_submit_parses_sbatch_job_id_and_uses_fixed_partition():
    client, transport = _client([_result("sbatch", "123456\n")])
    job_id = client.submit("/share/home/zhangkun/RemoteAgent/run.sbatch")
    assert job_id == "123456"
    assert transport.calls == [
        (
            "sbatch",
            (
                "--parsable",
                "--partition=256G56c",
                "/share/home/zhangkun/RemoteAgent/run.sbatch",
            ),
            None,
        )
    ]


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("123456", "123456"),
        ("123456\n", "123456"),
        (f"987654;{SUSTECH_CLUSTER_NAME}", "987654"),
        (f"987654;{SUSTECH_CLUSTER_NAME}\n", "987654"),
    ],
)
def test_parse_sbatch_output_accepts_digits_and_exact_cluster(
    raw,
    expected,
):
    assert parse_sbatch_output(raw) == expected


@pytest.mark.parametrize(
    "raw",
    [
        "",
        "\n",
        "0",
        "000123",
        "abc",
        "123;other",
        "123;PHYHPC",
        "123;phyhpc;extra",
        "123;phyhpc ",
        " 123456",
        "123456 ",
        "123456\n654321",
        "123456\n\n",
    ],
)
def test_parse_sbatch_output_rejects_ambiguous_or_invalid_values(raw):
    with pytest.raises(SlurmClientError) as error:
        parse_sbatch_output(raw)
    assert error.value.code == "slurm_submit_result_unknown"


def test_submit_rejects_unknown_remote_path_and_malformed_job_id():
    client, transport = _client([_result("sbatch", "123456\n")])
    with pytest.raises(SlurmClientError) as error:
        client.submit("/share/home/zhangkun/other/run.sbatch")
    assert error.value.code == "slurm_script_path_invalid"
    assert transport.calls == []

    client, _transport = _client([_result("sbatch", "12345;rm\n")])
    with pytest.raises(SlurmClientError) as error:
        client.submit("/share/home/zhangkun/RemoteAgent/run.sbatch")
    assert error.value.code == "slurm_submit_result_unknown"

    client, _transport = _client([_result("sbatch", "", exit_code=1)])
    with pytest.raises(SlurmClientError) as error:
        client.submit("/share/home/zhangkun/RemoteAgent/run.sbatch")
    assert error.value.code == "slurm_submit_rejected"

    client, _transport = _client([_result("sbatch", "123456;phyhpc\n")])
    assert client.submit(
        "/share/home/zhangkun/RemoteAgent/run.sbatch"
    ) == "123456"


def test_squeue_parses_jobs_and_uses_fixed_user():
    client, transport = _client(
        [
            _result(
                "squeue",
                "1226712|RUNNING|dmrg_com|c042|2-16:57:13\n"
                "1230943|PENDING|dmrg_wait|(Priority)|0:00\n",
            )
        ]
    )
    jobs = client.squeue()
    assert [(j.job_id, j.state, j.name) for j in jobs] == [
        ("1226712", "RUNNING", "dmrg_com"),
        ("1230943", "PENDING", "dmrg_wait"),
    ]
    assert transport.calls[0][0] == "squeue"
    assert transport.calls[0][1][0:3] == (
        "-u",
        "zhangkun",
        "-h",
    )


def test_squeue_job_returns_none_when_absent():
    client, _transport = _client([_result("squeue", "")])
    assert client.squeue_job("123456") is None
    with pytest.raises(SlurmClientError) as error:
        client.squeue_job("123;rm")
    assert error.value.code == "slurm_job_id_invalid"


def test_sacct_parses_state_exit_code_and_workdir():
    line = (
        "1065410|1065410|complex-runtime|COMPLETED|0:0|00:00:02|2|7800M|"
        "256G56c|c077|2026-11-07T10:33:32|2026-11-07T10:33:39|"
        "2026-11-07T10:33:41|"
        "/share/home/zhangkun"
    )
    client, transport = _client([_result("sacct", line + "\n")])
    rows = client.sacct("1065410")
    assert rows[0].state == "COMPLETED"
    assert rows[0].exit_status == 0
    assert rows[0].signal == 0
    assert rows[0].work_dir == "/share/home/zhangkun"
    assert rows[0].alloc_cpus == 2
    assert rows[0].job_id_raw == "1065410"
    assert rows[0].submit_time == datetime(
        2026,
        11,
        7,
        2,
        33,
        32,
        tzinfo=UTC,
    )
    assert rows[0].is_step is False
    assert transport.calls[0][0] == "sacct"
    assert transport.calls[0][1][0] == "-j"


def test_inspect_uses_scontrol_show_job():
    client, transport = _client([_result("scontrol", "JobId=123\n")])
    assert client.inspect("123") == "JobId=123\n"
    assert transport.calls[0] == (
        "scontrol",
        ("show", "job", "123"),
        None,
    )


def test_submit_includes_persisted_identity_paths_for_recovery():
    client, transport = _client([_result("sbatch", "123456\n")])
    job_id = client.submit(
        "/share/home/zhangkun/RemoteAgent/runs/job/run.sbatch",
        job_name="ra-0123456789abcdef01234567",
        remote_workdir="/share/home/zhangkun/RemoteAgent/runs/job",
        stdout_path="/share/home/zhangkun/RemoteAgent/runs/job/stdout.log",
        stderr_path="/share/home/zhangkun/RemoteAgent/runs/job/stderr.log",
    )
    assert job_id == "123456"
    assert transport.calls == [
        (
            "sbatch",
            (
                "--parsable",
                "--partition=256G56c",
                "--job-name=ra-0123456789abcdef01234567",
                "--chdir=/share/home/zhangkun/RemoteAgent/runs/job",
                "--output=/share/home/zhangkun/RemoteAgent/runs/job/stdout.log",
                "--error=/share/home/zhangkun/RemoteAgent/runs/job/stderr.log",
                "/share/home/zhangkun/RemoteAgent/runs/job/run.sbatch",
            ),
            None,
        )
    ]


def test_submit_rejects_incomplete_or_invalid_recovery_metadata():
    client, transport = _client([])
    with pytest.raises(SlurmClientError) as error:
        client.submit(
            "/share/home/zhangkun/RemoteAgent/run.sbatch",
            job_name="ra-job",
        )
    assert error.value.code == "slurm_submit_metadata_invalid"
    assert transport.calls == []

    client, transport = _client([])
    with pytest.raises(SlurmClientError) as error:
        client.submit(
            "/share/home/zhangkun/RemoteAgent/run.sbatch",
            job_name="ra job",
            remote_workdir="/share/home/zhangkun/RemoteAgent",
            stdout_path="/share/home/zhangkun/RemoteAgent/out.log",
            stderr_path="/share/home/zhangkun/RemoteAgent/err.log",
        )
    assert error.value.code == "slurm_job_name_invalid"
    assert transport.calls == []


def test_inspect_job_parses_all_recovery_identity_fields():
    raw = (
        "JobId=123456 JobName=ra-0123456789abcdef01234567 "
        "JobState=RUNNING WorkDir=/share/home/zhangkun/RemoteAgent/runs/job "
        "Partition=256G56c SubmitTime=2026-11-07T10:33:32 "
        "Command=/share/home/zhangkun/RemoteAgent/runs/job/run.sbatch "
        "StdOut=/share/home/zhangkun/RemoteAgent/runs/job/stdout.log "
        "StdErr=/share/home/zhangkun/RemoteAgent/runs/job/stderr.log\n"
    )
    client, transport = _client([_result("scontrol", raw)])
    details = client.inspect_job("123456")
    assert details.job_id == "123456"
    assert details.job_name == "ra-0123456789abcdef01234567"
    assert details.work_dir == "/share/home/zhangkun/RemoteAgent/runs/job"
    assert details.command.endswith("/run.sbatch")
    assert details.stdout_path.endswith("/stdout.log")
    assert details.stderr_path.endswith("/stderr.log")
    assert details.raw_state == "RUNNING"
    assert details.partition == "256G56c"
    assert details.submit_time == datetime(
        2026,
        11,
        7,
        2,
        33,
        32,
        tzinfo=UTC,
    )
    assert transport.calls == [
        ("scontrol", ("show", "job", "123456"), None)
    ]


def test_sacct_by_name_filters_base_and_step_rows_with_fixed_query():
    name = "ra-0123456789abcdef01234567"
    rows = [
        f"123456|123456|{name}|RUNNING|0:0|00:01:00|2|1G|256G56c|c077|"
        "2026-11-07T10:33:32|2026-11-07T10:33:39|Unknown|/tmp/run",
        f"123456.batch|123456.batch|batch|RUNNING|0:0|00:01:00|2|||c077|"
        "2026-11-07T10:33:32|2026-11-07T10:33:39|Unknown|",
        f"123456.0|123456.0|dmrg|RUNNING|0:0|00:01:00|2|||c077|"
        "2026-11-07T10:33:32|2026-11-07T10:33:39|Unknown|",
    ]
    client, transport = _client(
        [_result("sacct", "\n".join(rows) + "\n")]
    )
    parsed = client.sacct_by_name(name, lookback_days=90)
    assert [row.job_id for row in parsed] == [
        "123456",
        "123456.batch",
        "123456.0",
    ]
    assert [row.is_step for row in parsed] == [False, True, True]
    assert transport.calls == [
        (
            "sacct",
            (
                f"--name={name}",
                "--starttime=now-90days",
                "--format=JobIDRaw,JobID,JobName,State,ExitCode,Elapsed,"
                "AllocCPUS,ReqMem,Partition,NodeList,Submit,Start,End,WorkDir",
                "-P",
                "-n",
            ),
            None,
        )
    ]


def test_sacct_by_name_rejects_non_service_name_and_bad_window():
    client, transport = _client([])
    with pytest.raises(SlurmClientError) as error:
        client.sacct_by_name("dmrg-s8-pair")
    assert error.value.code == "slurm_service_job_name_invalid"

    valid_name = "ra-0123456789abcdef01234567"
    for invalid_days in (True, 0, -1, 3651, "90"):
        with pytest.raises(SlurmClientError) as error:
            client.sacct_by_name(
                valid_name,
                lookback_days=invalid_days,
            )
        assert error.value.code == "slurm_sacct_window_invalid"
    assert transport.calls == []


def test_sacct_by_name_rejects_malformed_row_shape():
    name = "ra-0123456789abcdef01234567"
    client, _transport = _client(
        [_result("sacct", "123456|123456|short|RUNNING\n")]
    )
    with pytest.raises(SlurmClientError) as error:
        client.sacct_by_name(name)
    assert error.value.code == "slurm_sacct_output_invalid"


def test_cancel_requires_ownership_guard_and_rejects_invalid_id():
    client, transport = _client([])
    with pytest.raises(SlurmClientError) as error:
        client.cancel("12345")
    assert error.value.code == "slurm_cancel_not_owned"
    assert transport.calls == []

    client, transport = _client(
        [_result("scancel")],
        ownership_guard=lambda job_id: job_id == "12345",
    )
    with pytest.raises(SlurmClientError) as error:
        client.cancel("12345;rm")
    assert error.value.code == "slurm_job_id_invalid"
    result = client.cancel("12345")
    assert result.exit_code == 0
    assert transport.calls == [("scancel", ("12345",), None)]


def test_slurm_command_errors_are_classified():
    client, _transport = _client(
        [SshTransportError("ssh_timeout")]
    )
    with pytest.raises(SlurmClientError) as error:
        client.squeue()
    assert error.value.code == "slurm_squeue_unavailable"

    client, _transport = _client(
        [_result("squeue", stderr="bad", exit_code=1)]
    )
    with pytest.raises(SlurmClientError) as error:
        client.squeue()
    assert error.value.code == "slurm_squeue_failed"


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("PENDING", "PENDING"),
        ("CONFIGURING", "PENDING"),
        ("RUNNING", "RUNNING"),
        ("COMPLETING", "RUNNING"),
        ("COMPLETED", "COMPLETED"),
        ("FAILED", "FAILED"),
        ("NODE_FAIL", "FAILED"),
        ("CANCELLED by 1000", "CANCELLED"),
        ("TIMEOUT", "TIMED_OUT"),
        ("NOT_A_STATE", "UNKNOWN"),
    ],
)
def test_state_normalization(raw, expected):
    assert normalize_slurm_state(raw) == expected


def test_fixed_user_and_partition_are_enforced():
    with pytest.raises(SlurmClientError) as error:
        _client([], user="other")
    assert error.value.code == "slurm_user_not_allowed"
    with pytest.raises(SlurmClientError) as error:
        _client([], partition="other")
    assert error.value.code == "slurm_partition_not_allowed"
