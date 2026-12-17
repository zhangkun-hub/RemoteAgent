import os
import subprocess
import sys
import time
from pathlib import Path
from threading import Event
from uuid import uuid4

import pytest

from backend.process.identity import process_identity_matches, process_started_at
from backend.process.supervisor import ProcessSupervisor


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

    def unsupported(_job):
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
