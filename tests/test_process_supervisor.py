import os
import subprocess
import sys
import time
import ctypes
from pathlib import Path
from threading import Event
from uuid import uuid4

import pytest

from backend.process.identity import process_identity_matches, process_started_at
from backend.process.supervisor import ProcessSupervisor
from backend.process.stdio import (
    ExecutionSpool,
    OutputOverflow,
    SpoolStore,
    StdinController,
    StdioEndpoint,
    StreamBuffer,
)


pytestmark = pytest.mark.skipif(os.name != "nt", reason="Windows Job Object verification requires Windows")


def _wait_for(path: Path, timeout: float = 5) -> str:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if path.exists():
            return path.read_text(encoding="ascii")
        time.sleep(0.025)
    raise AssertionError("Child process did not write its marker")


def test_current_process_identity_uses_pid_and_creation_time():
    import os

    started_at = process_started_at(os.getpid())
    assert started_at is not None
    assert process_identity_matches(os.getpid(), started_at) is True
    assert process_identity_matches(os.getpid(), started_at.replace(year=started_at.year - 1)) is False
    assert process_identity_matches(0, started_at) is False


def test_supervisor_records_pid_and_terminates_child():
    supervisor = ProcessSupervisor()
    try:
        managed = supervisor.start([sys.executable, "-c", "import time; time.sleep(30)"])
        assert managed.process_id > 0
        assert managed.process_started_at is not None
        assert supervisor.is_alive(managed)
        assert supervisor.terminate(managed) != 0
        assert process_identity_matches(managed.process_id, managed.process_started_at) is False
    finally:
        supervisor.close()


def test_supervisor_reports_normal_exit_code():
    supervisor = ProcessSupervisor()
    try:
        managed = supervisor.start([sys.executable, "-c", "raise SystemExit(7)"])
        result = supervisor.wait(managed, timeout_seconds=5)
        assert result.state == "failed"
        assert result.exit_code == 7
    finally:
        supervisor.close()


def test_supervisor_timeout_and_cancel_are_confirmed():
    supervisor = ProcessSupervisor()
    try:
        timed = supervisor.start([sys.executable, "-c", "import time; time.sleep(30)"])
        result = supervisor.wait(timed, timeout_seconds=0.15)
        assert result.state == "timed_out"
        assert process_identity_matches(timed.process_id, timed.process_started_at) is False

        cancelled = supervisor.start([sys.executable, "-c", "import time; time.sleep(30)"])
        cancel = Event()
        cancel.set()
        result = supervisor.wait(cancelled, cancellation_requested=cancel)
        assert result.state == "cancelled"
        assert process_identity_matches(cancelled.process_id, cancelled.process_started_at) is False
    finally:
        supervisor.close()


def test_job_object_terminates_descendant_process_tree(tmp_path):
    supervisor = ProcessSupervisor()
    marker = tmp_path / "child.pid"
    child_script = "import subprocess,sys,time; p=subprocess.Popen([sys.executable,'-c','import time; time.sleep(30)']); open(sys.argv[1],'w').write(str(p.pid)); time.sleep(30)"
    managed = None
    try:
        managed = supervisor.start([sys.executable, "-c", child_script, str(marker)])
        child_pid = int(_wait_for(marker))
        child_started_at = process_started_at(child_pid)
        assert child_started_at is not None
        assert managed.job.active_processes() >= 2
        supervisor.terminate(managed)
        assert process_identity_matches(child_pid, child_started_at) is False
    finally:
        supervisor.close()


def test_global_job_can_be_reopened_and_duplicate_creation_is_rejected():
    supervisor = ProcessSupervisor()
    job_name = supervisor.create_job()
    assert job_name.startswith("Global\\RemoteAgent.")
    try:
        with pytest.raises(FileExistsError):
            ProcessSupervisor(job_name=job_name).create_job()
    finally:
        supervisor.close()


def test_named_job_reopen_terminates_and_confirms_empty():
    supervisor = ProcessSupervisor()
    try:
        managed = supervisor.start([sys.executable, "-c", "import time; time.sleep(30)"])
        assert managed.job.active_processes() == 1
        active = ProcessSupervisor.recover_named_job(supervisor.job_name, terminate=True, timeout=5)
        assert active == 0
        assert managed.process.poll() is not None
    finally:
        supervisor.close()


def test_job_list_failure_does_not_fall_back_to_assign(monkeypatch):
    supervisor = ProcessSupervisor()
    calls = []

    def unsupported(_job, handle_list=None):
        calls.append("job-list")
        raise OSError("PROC_THREAD_ATTRIBUTE_JOB_LIST unavailable")

    monkeypatch.setattr(ProcessSupervisor, "_startup_info_for_job", staticmethod(unsupported))
    try:
        with pytest.raises(OSError, match="JOB_LIST"):
            supervisor.start([sys.executable, "-c", "pass"])
        assert calls == ["job-list"]
    finally:
        supervisor.close()


def test_forced_supervisor_process_exit_closes_job_and_kills_child(tmp_path):
    marker = tmp_path / "orphan.pid"
    job_name = f"Global\\RemoteAgent.{uuid4()}"
    script = (
        "import os,sys,time; from backend.process.supervisor import ProcessSupervisor; "
        "s=ProcessSupervisor(job_name=sys.argv[1]); "
        "p=s.start([sys.executable,'-c','import time; time.sleep(60)']); "
        "open(sys.argv[2],'w',encoding='ascii').write(str(p.process_id)); time.sleep(60)"
    )
    host = subprocess.Popen(
        [sys.executable, "-c", script, job_name, str(marker)],
        cwd=str(Path(__file__).resolve().parents[1]),
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        creationflags=subprocess.CREATE_NEW_PROCESS_GROUP,
    )
    try:
        deadline = time.monotonic() + 10
        marker_contents = ""
        while time.monotonic() < deadline and not marker_contents:
            if marker.exists():
                marker_contents = marker.read_text(encoding="ascii")
            time.sleep(0.025)
        child_pid = int(marker_contents)
        child_started_at = process_started_at(child_pid)
        assert child_started_at is not None
        host.kill()
        host.wait(timeout=5)
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline and process_identity_matches(child_pid, child_started_at) is not False:
            time.sleep(0.025)
        assert process_identity_matches(child_pid, child_started_at) is False
    finally:
        if host.poll() is None:
            host.kill()
            host.wait(timeout=5)


def _make_endpoint(
    tmp_path,
    *,
    memory_limit=8 * 1024 * 1024,
    execution_limit=256 * 1024 * 1024,
    max_pending=32,
    overflow_callback=None,
    redaction_secrets=None,
):
    store = SpoolStore(tmp_path, global_limit=1024 * 1024 * 1024)
    quota = ExecutionSpool(execution_limit, store)
    stdout = StreamBuffer("stdout", tmp_path / "stdout.bin", memory_limit, quota)
    stderr = StreamBuffer("stderr", tmp_path / "stderr.bin", memory_limit, quota)
    stdin = StdinController(max_pending)
    return StdioEndpoint(
        stdout,
        stderr,
        stdin,
        overflow_callback=overflow_callback,
        redaction_secrets=redaction_secrets,
    )


def _drain(endpoint, stream):
    chunks = []
    sequence = 0
    while True:
        sequence, data, eof = endpoint.read_stream(stream, sequence, 1 << 20)
        if data:
            chunks.append(data)
        if eof:
            return b"".join(chunks)


def test_stdio_roundtrip_stdin_to_stdout(tmp_path):
    supervisor = ProcessSupervisor()
    endpoint = _make_endpoint(tmp_path)
    script = "import sys; d=sys.stdin.buffer.read(); sys.stdout.buffer.write(b'got:'+d); sys.stdout.buffer.flush()"
    try:
        managed = supervisor.start([sys.executable, "-c", script], stdio_endpoint=endpoint)
        assert endpoint.write_stdin(b"payload-123")
        endpoint.close_stdin()
        assert _drain(endpoint, "stdout") == b"got:payload-123"
        result = supervisor.wait(managed, timeout_seconds=10)
        assert result.state == "succeeded"
    finally:
        supervisor.close()


def test_stdio_flush_reports_written_bytes(tmp_path):
    supervisor = ProcessSupervisor()
    endpoint = _make_endpoint(tmp_path)
    script = "import sys; sys.stdin.buffer.read(); sys.stdout.buffer.write(b'ok'); sys.stdout.buffer.flush()"
    try:
        managed = supervisor.start([sys.executable, "-c", script], stdio_endpoint=endpoint)
        payload = b"hello-flush"
        assert endpoint.write_stdin(payload)
        status = endpoint.flush_stdin(timeout=5)
        assert status["flushed"] is True
        assert status["written_bytes"] == len(payload)
        endpoint.close_stdin()
        assert _drain(endpoint, "stdout") == b"ok"
        assert supervisor.wait(managed, timeout_seconds=10).state == "succeeded"
    finally:
        supervisor.close()


def test_stdio_flush_times_out_when_child_never_reads(tmp_path):
    supervisor = ProcessSupervisor()
    endpoint = _make_endpoint(tmp_path)
    script = "import time; time.sleep(60)"
    try:
        managed = supervisor.start([sys.executable, "-c", script], stdio_endpoint=endpoint)
        for _ in range(endpoint.stdin.max_pending):
            assert endpoint.write_stdin(b"Z" * 65536) is True
        status = endpoint.flush_stdin(timeout=0.2)
        assert status["flushed"] is False
        assert status["pending_bytes"] > 0
        supervisor.terminate(managed)
    finally:
        supervisor.close()


def test_stdio_separates_stdout_and_stderr(tmp_path):
    supervisor = ProcessSupervisor()
    endpoint = _make_endpoint(tmp_path)
    script = "import sys; sys.stdout.write('OUT'); sys.stdout.flush(); sys.stderr.write('ERR'); sys.stderr.flush()"
    try:
        managed = supervisor.start([sys.executable, "-c", script], stdio_endpoint=endpoint)
        assert _drain(endpoint, "stdout") == b"OUT"
        assert _drain(endpoint, "stderr") == b"ERR"
        result = supervisor.wait(managed, timeout_seconds=10)
        assert result.state == "succeeded"
    finally:
        supervisor.close()


def test_stdio_redacts_secret_before_ipc_and_spool(tmp_path):
    secret = "sk-test-remoteagent-123456789"
    secret_bytes = secret.encode("utf-8")
    endpoint = _make_endpoint(
        tmp_path,
        memory_limit=4096,
        execution_limit=1024 * 1024,
        redaction_secrets=(secret,),
    )
    script = """
import os
import sys
import time

secret = os.environ["DEEPSEEK_API_KEY"].encode("utf-8")
stdout_pad = b"A" * 7000
sys.stdout.buffer.write(
    b"prefix-" + stdout_pad[:2600] + b"DEEPSEEK_API_KEY=" + secret[:12]
)
sys.stdout.buffer.flush()
time.sleep(0.05)
sys.stdout.buffer.write(secret[12:] + b"\\n" + stdout_pad)
sys.stdout.buffer.flush()

stderr_pad = b"B" * 6000
sys.stderr.buffer.write(b"credential=" + secret[:9])
sys.stderr.buffer.flush()
time.sleep(0.05)
sys.stderr.buffer.write(secret[9:] + b"\\n" + stderr_pad)
sys.stderr.buffer.flush()
"""
    child_env = os.environ.copy()
    child_env["DEEPSEEK_API_KEY"] = secret
    supervisor = ProcessSupervisor()
    try:
        managed = supervisor.start(
            [sys.executable, "-c", script],
            env=child_env,
            stdio_endpoint=endpoint,
        )
        stdout = _drain(endpoint, "stdout")
        stderr = _drain(endpoint, "stderr")
        result = supervisor.wait(managed, timeout_seconds=10)

        assert result.state == "succeeded"
        assert secret_bytes not in stdout
        assert secret_bytes not in stderr
        assert b"DEEPSEEK_API_KEY=[REDACTED]" in stdout
        assert b"credential=[REDACTED]" in stderr

        stdout_spool = (tmp_path / "stdout.bin").read_bytes()
        stderr_spool = (tmp_path / "stderr.bin").read_bytes()
        assert stdout_spool
        assert stderr_spool
        assert secret_bytes not in stdout_spool
        assert secret_bytes not in stderr_spool
    finally:
        supervisor.close()


def test_stdio_high_volume_spools_and_preserves_bytes(tmp_path):
    supervisor = ProcessSupervisor()
    endpoint = _make_endpoint(tmp_path, memory_limit=64 * 1024, execution_limit=8 * 1024 * 1024)
    payload = (b"A" * 65536) + (b"B" * 65536) + (b"C" * 65536)
    script = "import sys; b=(b'A'*65536)+(b'B'*65536)+(b'C'*65536); sys.stdout.buffer.write(b); sys.stdout.buffer.flush()"
    try:
        managed = supervisor.start(
            [sys.executable, "-c", script],
            stdio_endpoint=endpoint,
        )
        assert _drain(endpoint, "stdout") == payload
        result = supervisor.wait(managed, timeout_seconds=10)
        assert result.state == "succeeded"
    finally:
        supervisor.close()


def test_stdio_output_overflow_terminates_job(tmp_path):
    supervisor = ProcessSupervisor()
    overflow = []
    endpoint = _make_endpoint(
        tmp_path,
        memory_limit=4096,
        execution_limit=4096,
        overflow_callback=lambda stream: overflow.append(stream),
    )
    script = "import sys; b=b'Z'*65536; [sys.stdout.buffer.write(b) for _ in range(100)]; sys.stdout.buffer.flush()"
    managed = None
    try:
        managed = supervisor.start([sys.executable, "-c", script], stdio_endpoint=endpoint)
        with pytest.raises(OutputOverflow):
            _drain(endpoint, "stdout")
        assert overflow == ["stdout"]
        # Overflow must have surfaced as a terminated, empty Job.
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline and supervisor.active_processes():
            time.sleep(0.025)
        assert supervisor.active_processes() == 0
        assert process_identity_matches(managed.process_id, managed.process_started_at) is False
    finally:
        supervisor.close()


def test_stdio_concurrent_processes_do_not_cross_handles(tmp_path):
    supervisor_a = ProcessSupervisor()
    supervisor_b = ProcessSupervisor()
    endpoint_a = _make_endpoint(tmp_path / "a")
    endpoint_b = _make_endpoint(tmp_path / "b")
    script = "import sys; sys.stdout.buffer.write(sys.argv[1].encode()); sys.stdout.buffer.flush()"
    try:
        managed_a = supervisor_a.start([sys.executable, "-c", script, "AAAA"], stdio_endpoint=endpoint_a)
        managed_b = supervisor_b.start([sys.executable, "-c", script, "BBBB"], stdio_endpoint=endpoint_b)
        assert _drain(endpoint_a, "stdout") == b"AAAA"
        assert _drain(endpoint_b, "stdout") == b"BBBB"
        assert supervisor_a.wait(managed_a, timeout_seconds=10).state == "succeeded"
        assert supervisor_b.wait(managed_b, timeout_seconds=10).state == "succeeded"
    finally:
        supervisor_a.close()
        supervisor_b.close()


def test_active_processes_reports_real_job_count(tmp_path):
    supervisor = ProcessSupervisor()
    marker = tmp_path / "child.pid"
    child_script = (
        "import subprocess,sys,time; p=subprocess.Popen([sys.executable,'-c','import time; time.sleep(30)']); "
        "open(sys.argv[1],'w').write(str(p.pid)); time.sleep(30)"
    )
    try:
        managed = supervisor.start([sys.executable, "-c", child_script, str(marker)])
        _wait_for(marker)
        assert supervisor.active_processes() >= 2
        supervisor.terminate(managed)
        assert supervisor.active_processes() == 0
    finally:
        supervisor.close()


def test_stdio_blocked_stdin_writer_exits_on_terminate(tmp_path):
    supervisor = ProcessSupervisor()
    endpoint = _make_endpoint(tmp_path)
    script = "import time; time.sleep(60)"
    try:
        managed = supervisor.start([sys.executable, "-c", script], stdio_endpoint=endpoint)
        for _ in range(endpoint.stdin.max_pending):
            assert endpoint.write_stdin(b"Z" * 65536) is True
        # The writer thread is alive (likely blocked on the full pipe) while
        # the control path remains usable.
        assert endpoint.stdin.writer_alive
        assert supervisor.active_processes() >= 1
        supervisor.terminate(managed)
        assert supervisor.active_processes() == 0
        endpoint.stdin.join(2)
        assert not endpoint.stdin.writer_alive
    finally:
        supervisor.close()


def test_stdio_repeated_launches_do_not_leak_handles(tmp_path):
    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel32.GetCurrentProcess.restype = ctypes.c_void_p
    kernel32.GetProcessHandleCount.argtypes = [ctypes.c_void_p, ctypes.POINTER(ctypes.c_ulong)]
    kernel32.GetProcessHandleCount.restype = ctypes.wintypes.BOOL

    def handle_count():
        count = ctypes.c_ulong()
        assert kernel32.GetProcessHandleCount(kernel32.GetCurrentProcess(), ctypes.byref(count))
        return count.value

    script = "import sys; sys.stdout.buffer.write(b'x'); sys.stdout.buffer.flush()"
    baseline = handle_count()
    for _ in range(50):
        supervisor = ProcessSupervisor()
        endpoint = _make_endpoint(tmp_path)
        managed = supervisor.start([sys.executable, "-c", script], stdio_endpoint=endpoint)
        assert _drain(endpoint, "stdout") == b"x"
        assert supervisor.wait(managed, timeout_seconds=10).state == "succeeded"
        supervisor.close()
    time.sleep(0.5)
    assert handle_count() <= baseline + 32


def test_stdio_concurrent_launches_are_isolated(tmp_path):
    from concurrent.futures import ThreadPoolExecutor

    script = "import sys; sys.stdout.buffer.write(sys.argv[1].encode()); sys.stdout.buffer.flush()"

    def run_once(index):
        supervisor = ProcessSupervisor()
        endpoint = _make_endpoint(tmp_path / f"c-{index}")
        payload = f"payload-{index}".encode()
        managed = supervisor.start(
            [sys.executable, "-c", script, f"payload-{index}"],
            stdio_endpoint=endpoint,
        )
        try:
            assert _drain(endpoint, "stdout") == payload
            assert supervisor.wait(managed, timeout_seconds=10).state == "succeeded"
        finally:
            supervisor.close()

    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(run_once, range(24)))
