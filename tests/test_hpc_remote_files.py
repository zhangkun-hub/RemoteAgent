from __future__ import annotations

from hashlib import sha256
from pathlib import Path
import posixpath
import threading
from uuid import UUID, uuid4

import pytest

from backend.hpc.dmrg_spec import (
    DmrgBinaryConfig,
    DmrgRunSpec,
    render_dmrg_artifacts,
)
from backend.hpc.remote_files import (
    MAX_LOG_TAIL_BYTES,
    RemoteFileClient,
    RemoteFileError,
    StagedRemoteArtifact,
)
from backend.hpc.ssh_transport import (
    SshCommandResult,
)


REMOTE_ROOT = "/share/home/zhangkun/RemoteAgent"
TASK_ID = UUID("12345678-1234-5678-9234-567812345678")


class FakeRemoteFileTransport:
    allowed_remote_root = REMOTE_ROOT

    def __init__(self):
        self.lock = threading.RLock()
        self.dirs: set[str] = {REMOTE_ROOT, f"{REMOTE_ROOT}/work"}
        self.files: dict[str, bytes] = {}
        self.symlinks: dict[str, str] = {}
        self.special: dict[str, str] = {}
        self.calls: list[tuple] = []
        self.upload_transform = None
        self.download_transform = None
        self.upload_error: BaseException | None = None
        self.download_error: BaseException | None = None
        self.copy_exit_code = 0
        self.mv_barrier: threading.Barrier | None = None

    def add_file(self, path: str, content: bytes) -> None:
        with self.lock:
            self.files[path] = content

    def add_symlink(self, path: str, target: str) -> None:
        with self.lock:
            self.symlinks[path] = target

    def add_special(self, path: str, type_code: str = "p") -> None:
        with self.lock:
            self.special[path] = type_code

    def _exists(self, path: str) -> bool:
        return (
            path in self.dirs
            or path in self.files
            or path in self.symlinks
            or path in self.special
        )

    def run_command(self, program, args=(), *, timeout=None):
        args = tuple(args)
        self.calls.append(("command", program, args))
        if program == "mv" and self.mv_barrier is not None:
            self.mv_barrier.wait(timeout=5)
        with self.lock:
            if program == "mkdir":
                assert args[:2] == ("-m", "700")
                path = args[2]
                if self._exists(path):
                    return self._result(
                        program,
                        args,
                        stderr="File exists\n",
                        exit_code=1,
                    )
                parent = posixpath.dirname(path)
                if parent not in self.dirs:
                    return self._result(
                        program,
                        args,
                        stderr="No such file or directory\n",
                        exit_code=1,
                    )
                self.dirs.add(path)
                return self._result(program, args)
            if program == "stat":
                assert args[:2] == ("-c", "%F|%s")
                path = args[2]
                if path in self.symlinks:
                    return self._result(
                        program,
                        args,
                        stdout=(
                            f"symbolic link|"
                            f"{len(self.symlinks[path])}\n"
                        ),
                    )
                if path in self.dirs:
                    return self._result(
                        program,
                        args,
                        stdout="directory|0\n",
                    )
                if path in self.files:
                    return self._result(
                        program,
                        args,
                        stdout=f"regular file|{len(self.files[path])}\n",
                    )
                if path in self.special:
                    return self._result(
                        program,
                        args,
                        stdout=f"{self.special[path]}|0\n",
                    )
                return self._result(
                    program,
                    args,
                    stderr=(
                        f"stat: cannot stat '{path}': "
                        "No such file or directory\n"
                    ),
                    exit_code=1,
                )
            if program == "sha256sum":
                assert len(args) == 1
                path = args[0]
                content = self.files.get(path)
                if content is None:
                    return self._result(
                        program,
                        args,
                        stderr="No such file or directory\n",
                        exit_code=1,
                    )
                digest = sha256(content).hexdigest()
                return self._result(
                    program,
                    args,
                    stdout=f"{digest}  {path}\n",
                )
            if program == "tail":
                assert args[0] == "-c" and args[1].isdigit()
                path = args[2]
                content = self.files.get(path)
                if content is None:
                    return self._result(
                        program,
                        args,
                        stderr="No such file or directory\n",
                        exit_code=1,
                    )
                limit = int(args[1])
                return self._result(
                    program,
                    args,
                    stdout=content[-limit:].decode(
                        "utf-8",
                        errors="replace",
                    ),
                )
            if program == "find":
                assert args[:6] == (
                    "-mindepth",
                    "1",
                    "-maxdepth",
                    "1",
                    "-printf",
                    "%y|%f|%s\\n",
                )
                path = args[6]
                if path not in self.dirs:
                    return self._result(
                        program,
                        args,
                        stderr="No such file or directory\n",
                        exit_code=1,
                    )
                rows = []
                prefix = path + "/"
                for child_dir in sorted(self.dirs):
                    if (
                        child_dir.startswith(prefix)
                        and "/" not in child_dir[len(prefix):]
                    ):
                        rows.append(
                            f"d|{posixpath.basename(child_dir)}|0"
                        )
                for child_file, content in sorted(self.files.items()):
                    if (
                        child_file.startswith(prefix)
                        and "/" not in child_file[len(prefix):]
                    ):
                        rows.append(
                            f"f|{posixpath.basename(child_file)}|"
                            f"{len(content)}"
                        )
                for child_link, target in sorted(self.symlinks.items()):
                    if (
                        child_link.startswith(prefix)
                        and "/" not in child_link[len(prefix):]
                    ):
                        rows.append(
                            f"l|{posixpath.basename(child_link)}|"
                            f"{len(target)}"
                        )
                for child_special, type_code in sorted(
                    self.special.items()
                ):
                    if (
                        child_special.startswith(prefix)
                        and "/" not in child_special[len(prefix):]
                    ):
                        rows.append(
                            f"{type_code}|"
                            f"{posixpath.basename(child_special)}|0"
                        )
                stdout = "\n".join(rows)
                if stdout:
                    stdout += "\n"
                return self._result(program, args, stdout=stdout)
            if program == "mv":
                assert args[:2] == (
                    "--no-clobber",
                    "--no-target-directory",
                )
                source, destination = args[2], args[3]
                content = self.files.get(source)
                if content is None:
                    return self._result(
                        program,
                        args,
                        stderr="No such file or directory\n",
                        exit_code=1,
                    )
                if self._exists(destination):
                    return self._result(program, args)
                self.files[destination] = content
                del self.files[source]
                return self._result(program, args)
            raise AssertionError(f"unexpected remote command {program}")

    def copy_file(
        self,
        *,
        direction,
        local_path,
        remote_path,
        timeout=None,
    ):
        local = Path(local_path)
        self.calls.append(
            ("scp", direction, str(local), remote_path)
        )
        if direction == "upload":
            if self.upload_error is not None:
                raise self.upload_error
            content = local.read_bytes()
            if self.upload_transform is not None:
                content = self.upload_transform(content)
            with self.lock:
                self.files[remote_path] = content
            return SshCommandResult(
                program="scp",
                args=(str(local), f"sustech:{remote_path}"),
                stdout="",
                stderr="",
                exit_code=self.copy_exit_code,
            )
        if direction == "download":
            if self.download_error is not None:
                raise self.download_error
            content = self.files.get(remote_path)
            if content is None:
                return SshCommandResult(
                    program="scp",
                    args=(f"sustech:{remote_path}", str(local)),
                    stdout="",
                    stderr="No such file or directory",
                    exit_code=1,
                )
            if self.download_transform is not None:
                content = self.download_transform(content)
            local.write_bytes(content)
            return SshCommandResult(
                program="scp",
                args=(f"sustech:{remote_path}", str(local)),
                stdout="",
                stderr="",
                exit_code=self.copy_exit_code,
            )
        raise AssertionError("invalid scp direction")

    @staticmethod
    def _result(
        program,
        args,
        *,
        stdout="",
        stderr="",
        exit_code=0,
    ):
        return SshCommandResult(
            program=program,
            args=tuple(args),
            stdout=stdout,
            stderr=stderr,
            exit_code=exit_code,
        )


def _client(
    transport,
    tmp_path,
    **overrides,
):
    return RemoteFileClient(
        transport,
        remote_root=REMOTE_ROOT,
        local_root=tmp_path / "local",
        **overrides,
    )


def _workspace(tmp_path, **overrides):
    transport = FakeRemoteFileTransport()
    client = _client(transport, tmp_path, **overrides)
    paths = client.create_task_workspace(TASK_ID)
    return transport, client, paths


def _publish(
    client,
    artifact_name,
    content,
):
    staged = client.upload_artifact(
        TASK_ID,
        artifact_name,
        content,
    )
    return client.publish_staged_artifact(staged)


def test_create_task_workspace_is_exclusive_and_task_derived(tmp_path):
    transport, client, paths = _workspace(tmp_path)
    assert paths.run_dir == f"{REMOTE_ROOT}/work/{TASK_ID}"
    assert paths.run_dir in transport.dirs
    assert paths.workdir in transport.dirs
    assert posixpath.dirname(paths.params_path) in transport.dirs
    assert posixpath.dirname(paths.run_log_path) in transport.dirs

    with pytest.raises(RemoteFileError) as error:
        client.create_task_workspace(TASK_ID)
    assert error.value.code == "remote_workspace_exists"

    other_id = UUID("87654321-4321-8765-8321-876543218765")
    other = client.create_task_workspace(other_id)
    assert other.run_dir != paths.run_dir


def test_remote_file_client_rejects_transport_root_mismatch(tmp_path):
    transport = FakeRemoteFileTransport()
    transport.allowed_remote_root = "/share/home/other"
    with pytest.raises(RemoteFileError) as error:
        _client(transport, tmp_path)
    assert error.value.code == "remote_root_transport_mismatch"


def test_workspace_parent_symlink_is_rejected(tmp_path):
    transport = FakeRemoteFileTransport()
    transport.dirs = {REMOTE_ROOT}
    transport.add_symlink(
        f"{REMOTE_ROOT}/work",
        "/share/home/other/work",
    )
    client = _client(transport, tmp_path)
    with pytest.raises(RemoteFileError) as error:
        client.create_task_workspace(TASK_ID)
    assert error.value.code == "remote_symlink_rejected"


def test_configured_remote_root_symlink_is_rejected(tmp_path):
    transport = FakeRemoteFileTransport()
    transport.dirs = set()
    transport.add_symlink(REMOTE_ROOT, "/share/home/other/root")
    client = _client(transport, tmp_path)
    with pytest.raises(RemoteFileError) as error:
        client.create_task_workspace(TASK_ID)
    assert error.value.code == "remote_symlink_rejected"


def test_ensure_workspace_resumes_partial_directory_layout(tmp_path):
    transport = FakeRemoteFileTransport()
    client = _client(transport, tmp_path)
    run_dir = f"{REMOTE_ROOT}/work/{TASK_ID}"
    transport.dirs.add(run_dir)
    with pytest.raises(RemoteFileError) as error:
        client.create_task_workspace(TASK_ID)
    assert error.value.code == "remote_workspace_exists"

    paths = client.ensure_task_workspace(TASK_ID)
    assert paths.run_dir == run_dir
    assert paths.workdir in transport.dirs
    assert posixpath.dirname(paths.params_path) in transport.dirs
    assert posixpath.dirname(paths.run_log_path) in transport.dirs


def test_upload_publish_and_idempotent_replay(tmp_path):
    transport, client, _paths = _workspace(tmp_path)
    content = b'{"CaseParams":{"Lx":8}}\n'
    digest = sha256(content).hexdigest()

    staged = client.upload_artifact(
        TASK_ID,
        "params.json",
        content,
        expected_sha256=digest,
    )
    assert staged.already_published is False
    assert staged.recovered is False
    assert staged.staged_relative_path.startswith(
        "inputs/.incoming-params.json-"
    )
    staged_abs = f"{REMOTE_ROOT}/work/{TASK_ID}/{staged.staged_relative_path}"
    assert transport.files[staged_abs] == content
    assert client.verify_remote_sha256(
        TASK_ID,
        staged.staged_relative_path,
    ) == digest

    record = client.publish_staged_artifact(staged)
    final_abs = f"{REMOTE_ROOT}/work/{TASK_ID}/inputs/params.json"
    assert record.relative_path == "inputs/params.json"
    assert record.already_published is False
    assert transport.files[final_abs] == content
    assert staged_abs not in transport.files
    assert not Path(staged.local_staging_path).exists()
    assert client.verify_remote_sha256(
        TASK_ID,
        "inputs/params.json",
    ) == digest

    uploads_before = len(
        [call for call in transport.calls if call[0] == "scp"]
    )
    replay = client.upload_artifact(
        TASK_ID,
        "params.json",
        content,
    )
    assert replay.already_published is True
    assert replay.staged_relative_path is None
    assert len(
        [call for call in transport.calls if call[0] == "scp"]
    ) == uploads_before


def test_uploaded_dmrg_artifacts_match_approval_ready_hashes(tmp_path):
    _transport, client, _paths = _workspace(tmp_path)
    artifacts = render_dmrg_artifacts(
        DmrgRunSpec(),
        binary=DmrgBinaryConfig(
            path="/share/home/zhangkun/DMRGtJModel/build/dmrg",
            sha256=(
                "b750ad64630f61ecf216188cf39690b051f46a6c574ab401bab20e7003d9c07d"
            ),
        ),
        remote_root=REMOTE_ROOT,
        task_id=TASK_ID,
    )
    expected = artifacts.artifact_sha256_map()
    _publish(client, "params.json", artifacts.params_bytes)
    _publish(client, "spec.json", artifacts.spec_bytes)
    _publish(client, "run.sbatch", artifacts.sbatch_text.encode("utf-8"))

    assert client.verify_remote_sha256(
        TASK_ID,
        "inputs/params.json",
    ) == expected["params.json"]
    assert client.verify_remote_sha256(
        TASK_ID,
        "inputs/spec.json",
    ) == expected["spec.json"]
    assert client.verify_remote_sha256(
        TASK_ID,
        "run.sbatch",
    ) == expected["run.sbatch"]


def test_partial_upload_is_recovered_without_blind_reupload(tmp_path):
    transport, client, _paths = _workspace(tmp_path)
    content = b"staged content"
    first = client.upload_artifact(
        TASK_ID,
        "spec.json",
        content,
    )
    uploads = [
        call for call in transport.calls if call[0] == "scp"
    ]

    recovered = client.upload_artifact(
        TASK_ID,
        "spec.json",
        content,
    )
    assert recovered.recovered is True
    assert recovered.staged_relative_path == first.staged_relative_path
    assert [
        call for call in transport.calls if call[0] == "scp"
    ] == uploads

    record = client.publish_staged_artifact(recovered)
    assert record.relative_path == "inputs/spec.json"
    assert first.local_staging_path is not None
    assert not Path(first.local_staging_path).exists()
    assert transport.files[
        f"{REMOTE_ROOT}/work/{TASK_ID}/inputs/spec.json"
    ] == content


def test_partial_upload_with_wrong_hash_fails_closed(tmp_path):
    transport, client, _paths = _workspace(tmp_path)
    staged = client.upload_artifact(
        TASK_ID,
        "spec.json",
        b"original",
    )
    staged_abs = f"{REMOTE_ROOT}/work/{TASK_ID}/{staged.staged_relative_path}"
    transport.files[staged_abs] = b"corrupted"
    uploads_before = len(
        [call for call in transport.calls if call[0] == "scp"]
    )
    with pytest.raises(RemoteFileError) as error:
        client.upload_artifact(
            TASK_ID,
            "spec.json",
            b"original",
        )
    assert error.value.code == "remote_partial_upload_conflict"
    assert len(
        [call for call in transport.calls if call[0] == "scp"]
    ) == uploads_before
    assert transport.files[staged_abs] == b"corrupted"


def test_upload_sha_mismatch_preserves_staging_files(tmp_path):
    transport, client, _paths = _workspace(tmp_path)
    transport.upload_transform = lambda value: value[:-1] + b"X"
    with pytest.raises(RemoteFileError) as error:
        client.upload_artifact(
            TASK_ID,
            "run.sbatch",
            b"#!/bin/bash\n",
        )
    assert error.value.code == "remote_sha256_mismatch"
    staged = [
        path
        for path in transport.files
        if path.startswith(
            f"{REMOTE_ROOT}/work/{TASK_ID}/.incoming-run.sbatch-"
        )
    ]
    assert len(staged) == 1
    assert transport.files[staged[0]] == b"#!/bin/bashX"
    local_staging = Path(tmp_path / "local" / ".staging" / str(TASK_ID))
    assert list(local_staging.glob("*.part"))
    assert not any(
        path.endswith("/run.sbatch") for path in transport.files
    )


def test_existing_final_file_is_never_overwritten(tmp_path):
    transport, client, paths = _workspace(tmp_path)
    final_abs = paths.params_path
    transport.files[final_abs] = b"existing"

    with pytest.raises(RemoteFileError) as error:
        client.upload_artifact(
            TASK_ID,
            "params.json",
            b"new content",
        )
    assert error.value.code == "remote_artifact_exists"
    assert transport.files[final_abs] == b"existing"


def test_concurrent_publish_does_not_overwrite(tmp_path):
    transport, client, _paths = _workspace(tmp_path)
    contents = [b"first content", b"second content"]
    staged_records = []
    for content in contents:
        token = uuid4()
        name = f".incoming-params.json-{token}"
        rel = f"inputs/{name}"
        abs_path = f"{REMOTE_ROOT}/work/{TASK_ID}/{rel}"
        transport.files[abs_path] = content
        staged_records.append(
            StagedRemoteArtifact(
                task_id=TASK_ID,
                artifact_name="params.json",
                final_relative_path="inputs/params.json",
                staged_relative_path=rel,
                sha256=sha256(content).hexdigest(),
                size_bytes=len(content),
                already_published=False,
                recovered=False,
                local_staging_path=None,
            )
        )

    transport.mv_barrier = threading.Barrier(2)
    outcomes = []

    def publish(staged):
        try:
            outcomes.append(
                ("ok", client.publish_staged_artifact(staged))
            )
        except RemoteFileError as exc:
            outcomes.append(("error", exc.code))

    threads = [
        threading.Thread(target=publish, args=(item,))
        for item in staged_records
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=5)
        assert not thread.is_alive()

    final = transport.files[
        f"{REMOTE_ROOT}/work/{TASK_ID}/inputs/params.json"
    ]
    assert final in contents
    assert sorted(kind for kind, _value in outcomes) == [
        "error",
        "ok",
    ]
    error_code = next(
        value
        for kind, value in outcomes
        if kind == "error"
    )
    assert error_code == "remote_publish_conflict"


def test_path_traversal_and_forged_staging_are_rejected(tmp_path):
    _transport, client, _paths = _workspace(tmp_path)
    for relative in (
        "../escape",
        "/share/home/zhangkun/RemoteAgent/escape",
        "inputs/../../escape",
        "inputs/./params.json",
        r"inputs\params.json",
    ):
        with pytest.raises(RemoteFileError) as error:
            client.verify_remote_sha256(TASK_ID, relative)
        assert error.value.code == "remote_path_invalid"

    forged = StagedRemoteArtifact(
        task_id=TASK_ID,
        artifact_name="params.json",
        final_relative_path="inputs/params.json",
        staged_relative_path="../escape",
        sha256="a" * 64,
        size_bytes=1,
        already_published=False,
        recovered=False,
        local_staging_path=None,
    )
    with pytest.raises(RemoteFileError):
        client.publish_staged_artifact(forged)


def test_symlink_and_nonregular_file_are_rejected(tmp_path):
    transport, client, paths = _workspace(tmp_path)
    transport.add_symlink(
        f"{REMOTE_ROOT}/work/{TASK_ID}/inputs/params.json",
        "/share/home/other",
    )
    with pytest.raises(RemoteFileError) as error:
        client.verify_remote_sha256(TASK_ID, "inputs/params.json")
    assert error.value.code == "remote_symlink_rejected"

    transport.add_special(
        f"{REMOTE_ROOT}/work/{TASK_ID}/inputs/spec.json"
    )
    with pytest.raises(RemoteFileError) as error:
        client.verify_remote_sha256(TASK_ID, "inputs/spec.json")
    assert error.value.code == "remote_file_not_regular"


def test_log_tail_is_bounded_and_rejects_nonregular_file(tmp_path):
    transport, client, paths = _workspace(tmp_path)
    content = b"a" * 100 + b"TAIL-12345"
    transport.files[paths.run_log_path] = content
    tail = client.read_log_tail(
        TASK_ID,
        "run",
        max_bytes=20,
    )
    assert tail.text == "a" * 10 + "TAIL-12345"
    assert tail.bytes_returned == 20
    assert tail.source_size_bytes == len(content)
    assert tail.truncated is True

    with pytest.raises(RemoteFileError) as error:
        client.read_log_tail(
            TASK_ID,
            "run",
            max_bytes=MAX_LOG_TAIL_BYTES + 1,
        )
    assert error.value.code == "remote_log_tail_limit_exceeded"

    transport.add_symlink(paths.stdout_path, "/share/home/other/log")
    with pytest.raises(RemoteFileError) as error:
        client.read_log_tail(TASK_ID, "stdout", max_bytes=100)
    assert error.value.code == "remote_symlink_rejected"

    transport.add_special(paths.stderr_path)
    with pytest.raises(RemoteFileError) as error:
        client.read_log_tail(TASK_ID, "stderr", max_bytes=100)
    assert error.value.code == "remote_file_not_regular"

    with pytest.raises(RemoteFileError) as error:
        client.read_log_tail(TASK_ID, "arbitrary", max_bytes=100)
    assert error.value.code == "remote_log_stream_invalid"


def _prepare_manifest_files(transport, client, paths):
    _publish(client, "params.json", b'{"CaseParams":{}}\n')
    _publish(client, "spec.json", b'{"schema_version":1}\n')
    _publish(client, "run.sbatch", b"#!/bin/bash\n")
    transport.files[paths.run_log_path] = b"run log\n"
    transport.files[paths.stdout_path] = b"stdout\n"
    transport.files[paths.stderr_path] = b"stderr\n"
    job_json = f"{REMOTE_ROOT}/work/{TASK_ID}/job/energy.json"
    transport.files[job_json] = b'{"energy":-1.0}\n'
    transport.dirs.add(paths.mps_path)
    transport.dirs.add(paths.temp_path)
    transport.files[paths.mps_path + "/mps_ten0.qlten"] = b"tensor0"
    transport.files[paths.mps_path + "/mps_ten1.qlten"] = b"tensor1"
    transport.files[paths.temp_path + "/temp_ten0.qlten"] = b"temp"


def test_manifest_lists_allowed_files_and_excludes_temp(tmp_path):
    transport, client, paths = _workspace(tmp_path)
    _prepare_manifest_files(transport, client, paths)
    manifest = client.build_artifact_manifest(TASK_ID)
    by_path = {
        artifact.relative_path: artifact
        for artifact in manifest.artifacts
    }
    assert {
        "inputs/params.json",
        "inputs/spec.json",
        "run.sbatch",
        "logs/run.log",
        "logs/stdout.log",
        "logs/stderr.log",
        "job/energy.json",
        "job/mps/mps_ten0.qlten",
        "job/mps/mps_ten1.qlten",
    } == set(by_path)
    assert all(".temp" not in path for path in by_path)
    assert by_path["job/energy.json"].downloadable is True
    assert by_path["job/energy.json"].sha256 is not None
    assert by_path["run.sbatch"].downloadable is False
    assert by_path["job/mps/mps_ten0.qlten"].downloadable is False
    assert by_path["job/mps/mps_ten0.qlten"].sha256 is None
    assert len(
        {artifact.artifact_id for artifact in manifest.artifacts}
    ) == len(manifest.artifacts)
    assert manifest.total_size_bytes == sum(
        artifact.size_bytes for artifact in manifest.artifacts
    )


def test_manifest_limits_raise_instead_of_truncating(tmp_path):
    transport, base_client, paths = _workspace(
        tmp_path / "base"
    )
    _prepare_manifest_files(transport, base_client, paths)

    low_count = _client(
        transport,
        tmp_path / "count",
        max_manifest_files=2,
    )
    with pytest.raises(RemoteFileError) as error:
        low_count.build_artifact_manifest(TASK_ID)
    assert error.value.code == "remote_manifest_file_limit_exceeded"

    low_file = _client(
        transport,
        tmp_path / "file",
        max_manifest_file_bytes=4,
    )
    with pytest.raises(RemoteFileError) as error:
        low_file.build_artifact_manifest(TASK_ID)
    assert error.value.code == "remote_manifest_file_size_exceeded"

    low_total = _client(
        transport,
        tmp_path / "total",
        max_manifest_total_bytes=5,
    )
    with pytest.raises(RemoteFileError) as error:
        low_total.build_artifact_manifest(TASK_ID)
    assert error.value.code == "remote_manifest_total_size_exceeded"


def test_manifest_rejects_symlinks_and_nonregular_mps(tmp_path):
    transport, client, paths = _workspace(tmp_path / "link")
    _prepare_manifest_files(transport, client, paths)
    transport.add_symlink(
        paths.mps_path + "/mps_ten2.qlten",
        "/share/home/other",
    )
    with pytest.raises(RemoteFileError) as error:
        client.build_artifact_manifest(TASK_ID)
    assert error.value.code == "remote_symlink_rejected"

    transport2, client2, paths2 = _workspace(tmp_path / "special")
    _prepare_manifest_files(transport2, client2, paths2)
    transport2.add_special(
        paths2.mps_path + "/mps_ten2.qlten",
        "p",
    )
    with pytest.raises(RemoteFileError) as error:
        client2.build_artifact_manifest(TASK_ID)
    assert error.value.code == "remote_file_not_regular"


def test_download_uses_server_generated_artifact_id_and_verifies_hash(
    tmp_path,
):
    transport, client, paths = _workspace(tmp_path)
    _prepare_manifest_files(transport, client, paths)
    manifest = client.build_artifact_manifest(TASK_ID)
    artifact = next(
        item
        for item in manifest.artifacts
        if item.relative_path == "inputs/params.json"
    )
    download_id = UUID("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee")
    downloaded = client.download_artifact(
        TASK_ID,
        artifact.artifact_id,
        download_id=download_id,
    )
    local_path = Path(downloaded.local_path)
    assert local_path.read_bytes() == b'{"CaseParams":{}}\n'
    assert sha256(local_path.read_bytes()).hexdigest() == artifact.sha256
    assert downloaded.download_id == download_id
    assert downloaded.relative_path == "inputs/params.json"

    mps_artifact = next(
        item
        for item in manifest.artifacts
        if item.kind == "mps_tensor"
    )
    with pytest.raises(RemoteFileError) as error:
        client.download_artifact(
            TASK_ID,
            mps_artifact.artifact_id,
        )
    assert error.value.code == "remote_artifact_download_forbidden"

    with pytest.raises(RemoteFileError) as error:
        client.download_artifact(
            TASK_ID,
            f"art-{uuid4().hex}",
        )
    assert error.value.code == "remote_artifact_unknown"


def test_download_rejects_existing_target_and_preserves_failed_temp(
    tmp_path,
):
    transport, client, paths = _workspace(tmp_path / "target")
    _prepare_manifest_files(transport, client, paths)
    manifest = client.build_artifact_manifest(TASK_ID)
    artifact = next(
        item
        for item in manifest.artifacts
        if item.relative_path == "inputs/params.json"
    )
    download_id = UUID("11111111-2222-3333-4444-555555555555")
    existing_dir = (
        tmp_path / "target" / "local" / str(TASK_ID) / str(download_id)
    )
    existing_dir.mkdir(parents=True)
    with pytest.raises(RemoteFileError) as error:
        client.download_artifact(
            TASK_ID,
            artifact.artifact_id,
            download_id=download_id,
        )
    assert error.value.code == "remote_download_target_exists"
    assert list(existing_dir.iterdir()) == []

    transport, client, paths = _workspace(tmp_path / "corrupt")
    _prepare_manifest_files(transport, client, paths)
    manifest = client.build_artifact_manifest(TASK_ID)
    artifact = next(
        item
        for item in manifest.artifacts
        if item.relative_path == "inputs/params.json"
    )
    download_id = UUID("22222222-3333-4444-5555-666666666666")
    transport.download_transform = (
        lambda value: bytes([value[0] ^ 1]) + value[1:]
    )
    with pytest.raises(RemoteFileError) as error:
        client.download_artifact(
            TASK_ID,
            artifact.artifact_id,
            download_id=download_id,
        )
    assert error.value.code == "remote_download_sha256_mismatch"
    target_dir = (
        tmp_path / "corrupt" / "local" / str(TASK_ID) / str(download_id)
    )
    assert not (target_dir / "params.json").exists()
    assert list(target_dir.glob(".download-*.part"))


def test_artifact_ids_are_stable_across_rebuild_and_new_client(
    tmp_path,
):
    transport, client, paths = _workspace(tmp_path)
    _prepare_manifest_files(transport, client, paths)
    first = client.build_artifact_manifest(TASK_ID)
    second = client.build_artifact_manifest(TASK_ID)
    assert [item.artifact_id for item in first.artifacts] == [
        item.artifact_id for item in second.artifacts
    ]
    artifact = next(
        item
        for item in first.artifacts
        if item.relative_path == "inputs/params.json"
    )
    restarted = _client(transport, tmp_path / "restarted")
    downloaded = restarted.download_artifact(
        TASK_ID,
        artifact.artifact_id,
        download_id=UUID("33333333-4444-5555-6666-777777777777"),
    )
    assert Path(downloaded.local_path).read_bytes() == b'{"CaseParams":{}}\n'


def test_all_remote_operations_use_fixed_non_destructive_programs(tmp_path):
    transport, client, paths = _workspace(tmp_path)
    _prepare_manifest_files(transport, client, paths)
    manifest = client.build_artifact_manifest(TASK_ID)
    artifact = next(
        item
        for item in manifest.artifacts
        if item.kind == "measurement_json"
    )
    client.download_artifact(
        TASK_ID,
        artifact.artifact_id,
        download_id=uuid4(),
    )

    programs = {
        call[1]
        for call in transport.calls
        if call[0] == "command"
    }
    assert programs <= {
        "mkdir",
        "stat",
        "sha256sum",
        "tail",
        "find",
        "mv",
    }
    assert "rm" not in programs
    assert "bash" not in programs
