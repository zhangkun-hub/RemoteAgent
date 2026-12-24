from pathlib import Path
import subprocess
import sys
from uuid import uuid4

import pytest

from backend.hpc.ssh_transport import (
    DEFAULT_SSH_PATH,
    SUSTECH_ALIAS,
    ProcessOutput,
    SshTransport,
    SshTransportError,
    validate_remote_path,
)


def _transport(responses, **overrides):
    calls = []
    iterator = iter(responses)

    def runner(argv, timeout, max_output_bytes):
        calls.append((list(argv), timeout, max_output_bytes))
        response = next(iterator)
        if isinstance(response, BaseException):
            raise response
        return response

    transport = SshTransport(
        process_runner=runner,
        **overrides,
    )
    return transport, calls


def _ok(stdout: bytes = b"ok\n", stderr: bytes = b"") -> ProcessOutput:
    return ProcessOutput(
        stdout=stdout,
        stderr=stderr,
        exit_code=0,
    )


def test_transport_uses_system_openssh_and_rejects_shim_and_unknown_alias(
    tmp_path,
):
    with pytest.raises(SshTransportError) as alias_error:
        SshTransport(alias="other")
    assert alias_error.value.code == "ssh_alias_not_allowed"

    with pytest.raises(SshTransportError) as shim_error:
        SshTransport(
            ssh_path=r"C:\Users\ZhangKun\.sbx-denybin\ssh.bat",
            process_runner=lambda *_args: _ok(),
        )
    assert shim_error.value.code == "ssh_path_shim_forbidden"

    transport, calls = _transport([_ok(b"login1\n")])
    transport.run_command("hostname")
    argv, timeout, max_bytes = calls[0]
    assert Path(argv[0]).name.lower() == "ssh.exe"
    assert argv[0].lower().endswith("windows\\system32\\openssh\\ssh.exe")
    assert "--" not in argv
    assert "BatchMode=yes" in argv
    assert "ConnectTimeout=10" in argv
    assert "StrictHostKeyChecking=yes" in argv
    assert SUSTECH_ALIAS in argv
    assert argv[-1] == "hostname"
    assert timeout == 30.0
    assert max_bytes == 1024 * 1024


def test_identity_check_uses_three_read_only_commands():
    transport, calls = _transport(
        [
            _ok(b"login1.sharehpc.cn\n"),
            _ok(b"zhangkun\n"),
            _ok(b"/share/home/zhangkun\n"),
        ]
    )
    identity = transport.check_connection()
    assert identity.hostname == "login1.sharehpc.cn"
    assert identity.user == "zhangkun"
    assert identity.pwd == "/share/home/zhangkun"
    assert [call[0][-1] for call in calls] == [
        "hostname",
        "whoami",
        "pwd",
    ]


def test_output_truncation_flag_and_redaction():
    transport, _calls = _transport(
        [
            ProcessOutput(
                stdout=b"token=secret-value\nhello",
                stderr=b"password=other-secret",
                exit_code=0,
                stdout_truncated=True,
                stderr_truncated=True,
            )
        ]
    )
    result = transport.run_command("sinfo", ("-s",))
    assert result.stdout_truncated is True
    assert result.stderr_truncated is True
    assert "secret-value" not in result.stdout
    assert "[REDACTED]" in result.stdout
    assert "other-secret" not in result.stderr
    assert "[REDACTED]" in result.stderr


def test_real_subprocess_capture_is_bounded():
    transport = SshTransport(process_runner=None)
    output = transport._run_subprocess(
        [
            sys.executable,
            "-c",
            "import sys; sys.stdout.write('x' * 100); sys.stderr.write('y' * 100)",
        ],
        timeout=10,
        max_output_bytes=10,
    )
    assert output.exit_code == 0
    assert len(output.stdout) == 10
    assert len(output.stderr) == 10
    assert output.stdout_truncated is True
    assert output.stderr_truncated is True


@pytest.mark.parametrize(
    ("stderr", "code"),
    [
        (b"Host key verification failed.", "ssh_host_key_verification_failed"),
        (b"Permission denied (publickey).", "ssh_authentication_failed"),
        (b"Connection refused", "ssh_connection_failed"),
    ],
)
def test_connection_error_classification(stderr, code):
    transport, _calls = _transport(
        [
            ProcessOutput(
                stdout=b"",
                stderr=stderr,
                exit_code=255,
            )
        ]
    )
    with pytest.raises(SshTransportError) as error:
        transport.run_command("hostname")
    assert error.value.code == code


def test_timeout_and_program_allowlist():
    transport, _calls = _transport([SshTransportError("ssh_timeout")])
    with pytest.raises(SshTransportError) as error:
        transport.run_command("hostname")
    assert error.value.code == "ssh_timeout"

    with pytest.raises(SshTransportError) as error:
        transport.run_command("bash", ("-c", "id"))
    assert error.value.code == "remote_program_not_allowed"

    with pytest.raises(SshTransportError) as error:
        transport.run_command("hostname", ("unexpected",))
    assert error.value.code == "remote_argument_not_allowed"


def test_shell_metacharacters_are_quoted_not_executed():
    transport, calls = _transport([_ok(b"")])
    transport.run_command("squeue", ("-u", "zhangkun; touch /tmp/x"))
    remote_command = calls[0][0][-1]
    assert remote_command == "squeue -u 'zhangkun; touch /tmp/x'"


def test_remote_path_is_strictly_bounded():
    root = "/share/home/zhangkun/RemoteAgent"
    assert (
        validate_remote_path(
            "/share/home/zhangkun/RemoteAgent/runs/job-1/input.json",
            root,
        )
        == "/share/home/zhangkun/RemoteAgent/runs/job-1/input.json"
    )
    for path in (
        "/share/home/zhangkun/RemoteAgent/../other/file",
        "/share/home/zhangkun/RemoteAgent/../RemoteAgent2/file",
        "/share/home/zhangkun/other/file",
        "/share/home/zhangkun/RemoteAgent/file;rm",
        "relative/file",
        "/share/home/zhangkun/RemoteAgent/",
    ):
        with pytest.raises(SshTransportError):
            validate_remote_path(path, root)
    with pytest.raises(SshTransportError):
        validate_remote_path("/share/home/zhangkun/RemoteAgent/a", None)


def test_scp_uses_explicit_path_and_validates_remote_path(tmp_path):
    transport, calls = _transport(
        [_ok(b"")],
        allowed_remote_root="/share/home/zhangkun/RemoteAgent",
    )
    local = tmp_path / "input.txt"
    result = transport.copy_file(
        direction="upload",
        local_path=local,
        remote_path="/share/home/zhangkun/RemoteAgent/runs/input.txt",
    )
    assert result.exit_code == 0
    argv = calls[0][0]
    assert Path(argv[0]).name.lower() == "scp.exe"
    assert argv[0].lower().endswith("windows\\system32\\openssh\\scp.exe")
    assert "BatchMode=yes" in argv
    assert "StrictHostKeyChecking=yes" in argv
    assert argv[-2] == str(local)
    assert argv[-1] == "sustech:/share/home/zhangkun/RemoteAgent/runs/input.txt"

    with pytest.raises(SshTransportError):
        transport.copy_file(
            direction="upload",
            local_path=local,
            remote_path="/share/home/zhangkun/RemoteAgent/../escape",
        )


def test_default_ssh_path_constant_is_system_path():
    assert Path(DEFAULT_SSH_PATH).name.lower() == "ssh.exe"
    assert ".sbx-denybin" not in DEFAULT_SSH_PATH.lower()


def test_fixed_file_command_templates_are_allowed_under_remote_root():
    root = "/share/home/zhangkun/RemoteAgent"
    task = f"{root}/work/12345678-1234-5678-9234-567812345678"
    file_path = f"{task}/inputs/params.json"
    staged = f"{task}/inputs/.incoming-params.json-{uuid4()}"
    commands = [
        ("mkdir", ("-m", "700", task)),
        ("stat", ("-c", "%F|%s", file_path)),
        ("sha256sum", (file_path,)),
        ("tail", ("-c", "1024", file_path)),
        (
            "find",
            (
                "-mindepth",
                "1",
                "-maxdepth",
                "1",
                "-printf",
                "%y|%f|%s\\n",
                f"{task}/inputs",
            ),
        ),
        (
            "mv",
            (
                "--no-clobber",
                "--no-target-directory",
                staged,
                file_path,
            ),
        ),
    ]
    transport, calls = _transport(
        [_ok(b"") for _ in commands],
        allowed_remote_root=root,
    )
    for program, args in commands:
        transport.run_command(program, args)
    assert [call[0][-1].split()[0] for call in calls] == [
        program for program, _args in commands
    ]


@pytest.mark.parametrize(
    ("program", "args"),
    [
        ("mkdir", ("-p", "/share/home/zhangkun/RemoteAgent/work/task")),
        (
            "stat",
            ("-L", "-c", "%F|%s", "/share/home/zhangkun/RemoteAgent/a"),
        ),
        ("tail", ("-f", "/share/home/zhangkun/RemoteAgent/a")),
        (
            "tail",
            ("-c", "262145", "/share/home/zhangkun/RemoteAgent/a"),
        ),
        (
            "find",
            (
                "-mindepth",
                "1",
                "-maxdepth",
                "2",
                "-printf",
                "%y|%f|%s\\n",
                "/share/home/zhangkun/RemoteAgent/work/task",
            ),
        ),
        (
            "mv",
            (
                "-f",
                "/share/home/zhangkun/RemoteAgent/a",
                "/share/home/zhangkun/RemoteAgent/b",
            ),
        ),
        (
            "mv",
            (
                "--no-clobber",
                "--no-target-directory",
                "/share/home/zhangkun/RemoteAgent/a/one",
                "/share/home/zhangkun/RemoteAgent/b/two",
            ),
        ),
        ("sha256sum", ("/share/home/zhangkun/other/file",)),
    ],
)
def test_file_command_templates_reject_arbitrary_flags_and_paths(
    program,
    args,
):
    transport, _calls = _transport(
        [],
        allowed_remote_root="/share/home/zhangkun/RemoteAgent",
    )
    with pytest.raises(SshTransportError) as error:
        transport.run_command(program, args)
    assert error.value.code == "remote_argument_not_allowed"


def test_remote_file_operations_never_allow_shell_or_delete_programs():
    transport, _calls = _transport(
        [],
        allowed_remote_root="/share/home/zhangkun/RemoteAgent",
    )
    for program in ("bash", "sh", "rm", "unlink"):
        with pytest.raises(SshTransportError) as error:
            transport.run_command(program)
        assert error.value.code == "remote_program_not_allowed"
