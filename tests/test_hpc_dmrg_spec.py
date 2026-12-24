from __future__ import annotations

import json
from hashlib import sha256
import shutil
import subprocess
from uuid import UUID, uuid4

from pydantic import ValidationError
import pytest

from backend.hpc.dmrg_spec import (
    DMRG_COMPILER_LIB_DIR,
    DMRG_GCC12_LIB_DIR,
    DMRG_LD_LIBRARY_PATH,
    DMRG_MKL_LIB_DIR,
    DMRG_MPI_LIB_DIR,
    DMRG_MPI_RELEASE_LIB_DIR,
    DMRG_MPI_ROOT,
    DmrgBinaryConfig,
    DmrgConfigurationError,
    DmrgRunSpec,
    _render_binary_integrity_guard,
    build_dmrg_run_paths,
    render_dmrg_artifacts,
)
from backend.hpc.ssh_transport import SshTransportError
from backend.settings import Settings


REMOTE_ROOT = "/share/home/zhangkun/RemoteAgent"
BINARY_PATH = "/share/home/zhangkun/DMRGtJModel/build/dmrg"
BINARY_SHA256 = (
    "b750ad64630f61ecf216188cf39690b051f46a6c574ab401bab20e7003d9c07d"
)
TASK_ID = UUID("12345678-1234-5678-9234-567812345678")


def _binary():
    return DmrgBinaryConfig(
        path=BINARY_PATH,
        sha256=BINARY_SHA256,
    )


def test_default_spec_serializes_exact_case_params_json():
    spec = DmrgRunSpec()
    payload = json.loads(spec.params_json())
    assert set(payload) == {"CaseParams"}
    params = payload["CaseParams"]
    assert set(params) == {
        "Geometry",
        "Lx",
        "Ly",
        "t",
        "t2",
        "J",
        "J2",
        "phi",
        "mu",
        "NumHole",
        "Sweeps",
        "Dmin",
        "Dmax",
        "CutOff",
        "LanczErr",
        "MaxLanczIter",
        "Threads",
        "noise",
        "Perturbation",
        "BondSingletPairPerturbation",
        "wavelength",
    }
    assert params["Geometry"] == "HoneycombXC"
    assert params["Lx"] == 8
    assert params["Ly"] == 4
    assert params["NumHole"] == 2
    assert params["Sweeps"] == 1
    assert params["Dmin"] == params["Dmax"] == 10
    assert params["Threads"] == 1
    assert params["phi"] == 0.0
    assert params["mu"] == 0.0
    assert params["noise"] == [
        1e-4,
        1e-5,
        1e-6,
        1e-7,
        1e-8,
        1e-9,
        1e-10,
        0.0,
    ]
    assert spec.params_json().endswith("\n")


def test_canonical_params_json_is_byte_stable():
    first = DmrgRunSpec(
        t=0.3,
        j=0.1,
        complex_init_eps=0.05,
        complex_init_seed=12345,
    )
    second = DmrgRunSpec(
        complex_init_seed=12345,
        complex_init_eps=0.05,
        j=0.1,
        t=0.3,
    )
    assert first.params_bytes() == second.params_bytes()
    assert first.params_sha256() == second.params_sha256()


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("geometry", "SquareOBC"),
        ("lx", 1),
        ("lx", 65),
        ("ly", 1),
        ("ly", 13),
        ("t", float("nan")),
        ("t", float("inf")),
        ("t", "0.3"),
        ("t", True),
        ("t", 11.0),
        ("j", -0.1),
        ("phi", 0.1),
        ("mu", 1.0),
        ("num_hole", 64),
        ("sweeps", 0),
        ("sweeps", 33),
        ("dmin", 0),
        ("dmax", 2049),
        ("cutoff", 0.0),
        ("cutoff", 0.2),
        ("cutoff", float("nan")),
        ("lanczos_error", 0.0),
        ("max_lanczos_iter", 0),
        ("threads", 2),
        ("noise", ()),
        ("noise", (-0.1,)),
        ("noise", (1.1,)),
        ("noise", (float("nan"),)),
        ("noise", ("1e-4",)),
        ("perturbation", 1.1),
        ("bond_singlet_pair_perturbation", -1.1),
        ("wavelength", 0),
        ("complex_init_eps", -0.1),
        ("complex_init_eps", 1.1),
        ("complex_init_eps", float("inf")),
        ("complex_init_seed", -1),
        ("complex_init_seed", 2**32),
        ("bond_dimensions", (10, 10)),
        ("bond_dimensions", (10, 5)),
        ("bond_dimensions", (0, 10)),
        ("partition", "other"),
        ("nodes", 2),
        ("ntasks", 0),
        ("ntasks", 3),
        ("cpus_per_task", 2),
        ("memory_gb", 0),
        ("time_minutes", 0),
        ("time_minutes", 11),
    ],
)
def test_spec_rejects_out_of_range_or_invalid_types(field, value):
    with pytest.raises(ValidationError):
        DmrgRunSpec(**{field: value})


def test_spec_rejects_cross_field_errors_and_extra_fields():
    with pytest.raises(ValidationError):
        DmrgRunSpec(dmin=20, dmax=10)
    with pytest.raises(ValidationError):
        DmrgRunSpec(description="; rm -rf /")


def test_dmrg_flags_are_generated_only_from_validated_fields():
    baseline = DmrgRunSpec()
    assert baseline.dmrg_flags() == ()
    complex_spec = DmrgRunSpec(
        complex_init_eps=0.05,
        complex_init_seed=42,
        bond_dimensions=(64, 128, 256),
    )
    assert complex_spec.dmrg_flags() == (
        "--complex-init-eps=0.05",
        "--complex-init-seed=42",
        "--D=64,128,256",
    )


def test_spec_accepts_json_array_inputs_but_normalizes_to_tuples():
    spec = DmrgRunSpec(
        noise=[1e-4, 0.0],
        bond_dimensions=[64, 128],
    )
    assert spec.noise == (1e-4, 0.0)
    assert spec.bond_dimensions == (64, 128)
    with pytest.raises(ValidationError):
        DmrgRunSpec(noise=["1e-4"])
    with pytest.raises(ValidationError):
        DmrgRunSpec(bond_dimensions=[64, True])


def test_binary_config_is_explicit_and_settings_default_to_unconfigured():
    unconfigured = Settings(
        _env_file=None,
        hpc_dmrg_binary_path=None,
        hpc_dmrg_binary_sha256=None,
    )
    assert unconfigured.hpc_dmrg_binary_path is None
    assert unconfigured.hpc_dmrg_binary_sha256 is None
    with pytest.raises(DmrgConfigurationError) as error:
        DmrgBinaryConfig.from_settings(unconfigured)
    assert str(error.value) == "hpc_dmrg_binary_not_configured"

    configured = Settings(
        _env_file=None,
        hpc_dmrg_binary_path=BINARY_PATH,
        hpc_dmrg_binary_sha256=BINARY_SHA256,
    )
    assert DmrgBinaryConfig.from_settings(configured) == _binary()


def test_settings_reject_partial_or_invalid_binary_configuration():
    with pytest.raises(ValidationError):
        Settings(
            _env_file=None,
            hpc_dmrg_binary_path=BINARY_PATH,
            hpc_dmrg_binary_sha256=None,
        )
    with pytest.raises(ValidationError):
        Settings(
            _env_file=None,
            hpc_dmrg_binary_path=None,
            hpc_dmrg_binary_sha256=BINARY_SHA256,
        )
    with pytest.raises(ValidationError):
        Settings(
            _env_file=None,
            hpc_dmrg_binary_path="/share/dmrg;rm",
            hpc_dmrg_binary_sha256=BINARY_SHA256,
        )
    with pytest.raises(ValidationError):
        Settings(
            _env_file=None,
            hpc_dmrg_binary_path=BINARY_PATH,
            hpc_dmrg_binary_sha256="A" * 64,
        )


@pytest.mark.parametrize(
    ("path", "digest"),
    [
        ("relative/dmrg", BINARY_SHA256),
        ("/share/../dmrg", BINARY_SHA256),
        ("/share/dmrg;rm", BINARY_SHA256),
        (BINARY_PATH, "a" * 63),
        (BINARY_PATH, "A" * 64),
    ],
)
def test_binary_config_rejects_unsafe_path_or_digest(path, digest):
    with pytest.raises(DmrgConfigurationError):
        DmrgBinaryConfig(path=path, sha256=digest)


def test_artifacts_derive_unique_paths_and_do_not_reuse_task_directories():
    spec = DmrgRunSpec(
        complex_init_eps=0.05,
        complex_init_seed=12345,
    )
    first = render_dmrg_artifacts(
        spec,
        binary=_binary(),
        remote_root=REMOTE_ROOT,
        task_id=TASK_ID,
    )
    second_id = UUID("87654321-4321-8765-8321-876543218765")
    second = render_dmrg_artifacts(
        spec,
        binary=_binary(),
        remote_root=REMOTE_ROOT,
        task_id=second_id,
    )
    assert first.paths.task_id == TASK_ID
    assert first.paths.job_name == "ra-123456781234567892345678"
    assert first.paths.run_dir == (
        "/share/home/zhangkun/RemoteAgent/work/"
        "12345678-1234-5678-9234-567812345678"
    )
    assert first.paths.params_path.endswith("/inputs/params.json")
    assert first.paths.script_path.endswith("/run.sbatch")
    assert first.paths.workdir.endswith("/job")
    assert first.paths.mps_path.endswith("/job/mps")
    assert first.paths.temp_path.endswith("/job/.temp")
    assert first.paths.run_dir != second.paths.run_dir
    assert first.paths.job_name != second.paths.job_name
    assert first.spec_bytes != second.spec_bytes


def test_artifacts_golden_sbatch_template_and_hashes():
    spec = DmrgRunSpec(
        complex_init_eps=0.05,
        complex_init_seed=12345,
    )
    artifacts = render_dmrg_artifacts(
        spec,
        binary=_binary(),
        remote_root=REMOTE_ROOT,
        task_id=TASK_ID,
    )
    expected = (
        "#!/bin/bash\n"
        "#SBATCH --job-name=ra-123456781234567892345678\n"
        "#SBATCH --partition=256G56c\n"
        "#SBATCH --nodes=1\n"
        "#SBATCH --ntasks=2\n"
        "#SBATCH --cpus-per-task=1\n"
        "#SBATCH --mem=8G\n"
        "#SBATCH --time=00:05:00\n"
        "#SBATCH --chdir=/share/home/zhangkun/RemoteAgent/work/"
        "12345678-1234-5678-9234-567812345678/job\n"
        "#SBATCH --output=/share/home/zhangkun/RemoteAgent/work/"
        "12345678-1234-5678-9234-567812345678/logs/stdout.log\n"
        "#SBATCH --error=/share/home/zhangkun/RemoteAgent/work/"
        "12345678-1234-5678-9234-567812345678/logs/stderr.log\n"
        "#SBATCH --export=NONE\n"
        "\n"
        "set -euo pipefail\n"
        "umask 077\n"
        "\n"
        "export LD_LIBRARY_PATH="
        "/share/software/gcc/12.1.0/lib64:"
        "/share/intel/2022.2.0/compiler/2023.2.0/linux/compiler/lib/intel64_lin:"
        "/share/intel/2022.2.0/mkl/2023.2.0/lib/intel64:"
        "/share/intel/2022.2.0/mpi/2021.10.0/lib/release:"
        "/share/intel/2022.2.0/mpi/2021.10.0/lib\n"
        "export I_MPI_ROOT=/share/intel/2022.2.0/mpi/2021.10.0\n"
        "export I_MPI_PMI_LIBRARY=/lib64/libpmi2.so.0\n"
        "export I_MPI_FABRICS=shm\n"
        "export OMP_NUM_THREADS=1\n"
        "export MKL_NUM_THREADS=1\n"
        "export OMP_DYNAMIC=FALSE\n"
        "export MKL_DYNAMIC=FALSE\n"
        "\n"
        "readonly DMRG_BINARY=/share/home/zhangkun/DMRGtJModel/build/dmrg\n"
        "readonly EXPECTED_DMRG_SHA256="
        "b750ad64630f61ecf216188cf39690b051f46a6c574ab401bab20e7003d9c07d\n"
        'if [[ ! -f "$DMRG_BINARY" ]]; then\n'
        '    echo "DMRG binary verification failed: binary not found" >&2\n'
        "    exit 91\n"
        "fi\n"
        'if ! command -v sha256sum >/dev/null 2>&1; then\n'
        '    echo "DMRG binary verification failed: sha256sum unavailable" '
        ">&2\n"
        "    exit 92\n"
        "fi\n"
        'if ! binary_sha256_output="$(sha256sum -- "$DMRG_BINARY")"; then\n'
        '    echo "DMRG binary verification failed: sha256sum execution '
        'failed" >&2\n'
        "    exit 93\n"
        "fi\n"
        'if [[ "$binary_sha256_output" == *$\'\\n\'* ]]; then\n'
        '    echo "DMRG binary verification failed: invalid sha256sum '
        'output" >&2\n'
        "    exit 94\n"
        "fi\n"
        'read -r actual_binary_sha256 ignored <<< '
        '"$binary_sha256_output"\n'
        'if [[ ! "$actual_binary_sha256" =~ ^[0-9a-f]{64}$ ]]; then\n'
        '    echo "DMRG binary verification failed: invalid sha256sum '
        'output" >&2\n'
        "    exit 94\n"
        "fi\n"
        'if [[ "$actual_binary_sha256" != "$EXPECTED_DMRG_SHA256" ]]; then\n'
        '    echo "DMRG binary SHA256 mismatch: '
        "expected=$EXPECTED_DMRG_SHA256 "
        'actual=$actual_binary_sha256" >&2\n'
        "    exit 95\n"
        "fi\n"
        "\n"
        "cd /share/home/zhangkun/RemoteAgent/work/"
        "12345678-1234-5678-9234-567812345678/job\n"
        "if [[ -e mps || -e .temp || -e "
        "/share/home/zhangkun/RemoteAgent/work/"
        "12345678-1234-5678-9234-567812345678/logs/run.log ]]; then\n"
        '    echo "refusing to reuse an existing DMRG output directory" >&2\n'
        "    exit 90\n"
        "fi\n"
        "\n"
        "/usr/bin/srun --mpi=pmi2 \\\n"
        "    --ntasks=2 \\\n"
        "    --cpus-per-task=1 \\\n"
        "    --kill-on-bad-exit=1 \\\n"
        "    --label \\\n"
        f"    {BINARY_PATH} \\\n"
        "    /share/home/zhangkun/RemoteAgent/work/"
        "12345678-1234-5678-9234-567812345678/inputs/params.json \\\n"
        "    --complex-init-eps=0.05 \\\n"
        "    --complex-init-seed=12345 \\\n"
        "    > /share/home/zhangkun/RemoteAgent/work/"
        "12345678-1234-5678-9234-567812345678/logs/run.log 2>&1\n"
    )
    assert artifacts.sbatch_text == expected
    assert artifacts.params_sha256 == spec.params_sha256()
    assert len(artifacts.sbatch_sha256) == 64
    assert len(artifacts.spec_sha256) == 64
    spec_doc = json.loads(artifacts.spec_bytes)
    assert spec_doc["job_name"] == artifacts.paths.job_name
    assert spec_doc["binary"] == {
        "path": BINARY_PATH,
        "sha256": BINARY_SHA256,
    }
    assert spec_doc["hashes"] == {
        "params_sha256": artifacts.params_sha256,
        "sbatch_sha256": artifacts.sbatch_sha256,
    }
    assert spec_doc["dmrg_argv"] == list(artifacts.dmrg_argv)


def _run_binary_guard(script_body: str):
    bash = shutil.which("bash")
    if bash is None:
        pytest.skip("Bash is unavailable for the offline shell guard test")
    wrapped = (
        "set +e\n"
        "(\n"
        f"{script_body}\n"
        ")\n"
        "guard_rc=$?\n"
        "printf '\\n__RA_GUARD_RC__=%s\\n' \"$guard_rc\"\n"
    )
    result = subprocess.run(
        [bash],
        input=wrapped.encode("utf-8"),
        capture_output=True,
        check=False,
    )
    assert result.returncode == 0
    marker = b"__RA_GUARD_RC__="
    marker_line = next(
        line
        for line in result.stdout.splitlines()
        if line.startswith(marker)
    )
    return (
        int(marker_line.removeprefix(marker)),
        result.stdout,
        result.stderr,
    )


def _guard_script(
    binary: DmrgBinaryConfig,
    *,
    create_binary: bool,
    setup: str = "",
) -> str:
    create_line = (
        f"printf '%s' 'binary-content' > {binary.path}\n"
        if create_binary
        else ""
    )
    guard = "\n".join(_render_binary_integrity_guard(binary))
    return (
        "set -euo pipefail\n"
        f"{setup}"
        f"{create_line}"
        f"{guard}\n"
        "printf DMRG_STARTED\n"
    )


def test_binary_guard_allows_matching_sha256_and_starts():
    binary_path = f"/tmp/ra-dmrg-{uuid4().hex}"
    binary = DmrgBinaryConfig(
        path=binary_path,
        sha256=sha256(b"binary-content").hexdigest(),
    )
    returncode, stdout, _stderr = _run_binary_guard(
        _guard_script(binary, create_binary=True)
    )
    assert returncode == 0
    assert b"DMRG_STARTED" in stdout


def test_binary_guard_rejects_mismatch_and_never_starts_dmrg():
    binary_path = f"/tmp/ra-dmrg-{uuid4().hex}"
    binary = DmrgBinaryConfig(
        path=binary_path,
        sha256="0" * 64,
    )
    returncode, stdout, stderr = _run_binary_guard(
        _guard_script(binary, create_binary=True)
    )
    assert returncode == 95
    assert b"DMRG binary SHA256 mismatch" in stderr
    assert b"DMRG_STARTED" not in stdout


def test_binary_guard_rejects_missing_binary_without_starting_dmrg():
    binary_path = f"/tmp/ra-dmrg-missing-{uuid4().hex}"
    binary = DmrgBinaryConfig(
        path=binary_path,
        sha256="0" * 64,
    )
    returncode, stdout, stderr = _run_binary_guard(
        _guard_script(binary, create_binary=False)
    )
    assert returncode == 91
    assert b"binary not found" in stderr
    assert b"DMRG_STARTED" not in stdout


def test_binary_guard_fails_closed_without_sha256sum():
    binary_path = f"/tmp/ra-dmrg-{uuid4().hex}"
    empty_bin = f"/tmp/ra-empty-bin-{uuid4().hex}"
    binary = DmrgBinaryConfig(
        path=binary_path,
        sha256="0" * 64,
    )
    setup = (
        f"mkdir -p {empty_bin}\n"
        f"PATH={empty_bin}\n"
    )
    returncode, stdout, stderr = _run_binary_guard(
        _guard_script(
            binary,
            create_binary=True,
            setup=setup,
        )
    )
    assert returncode == 92
    assert b"sha256sum unavailable" in stderr
    assert b"DMRG_STARTED" not in stdout


def test_template_uses_only_fixed_runtime_libraries_and_no_personal_oneapi():
    artifacts = render_dmrg_artifacts(
        DmrgRunSpec(),
        binary=_binary(),
        remote_root=REMOTE_ROOT,
        task_id=TASK_ID,
    )
    text = artifacts.sbatch_text
    assert DMRG_GCC12_LIB_DIR in text
    assert DMRG_COMPILER_LIB_DIR in text
    assert DMRG_MKL_LIB_DIR in text
    assert DMRG_MPI_RELEASE_LIB_DIR in text
    assert DMRG_MPI_LIB_DIR in text
    assert DMRG_LD_LIBRARY_PATH == (
        f"{DMRG_GCC12_LIB_DIR}:{DMRG_COMPILER_LIB_DIR}:"
        f"{DMRG_MKL_LIB_DIR}:{DMRG_MPI_RELEASE_LIB_DIR}:"
        f"{DMRG_MPI_LIB_DIR}"
    )
    assert f"I_MPI_ROOT={DMRG_MPI_ROOT}" in text
    assert "#SBATCH --export=NONE" in text
    assert f"readonly DMRG_BINARY={BINARY_PATH}" in text
    assert f"readonly EXPECTED_DMRG_SHA256={BINARY_SHA256}" in text
    assert text.index("readonly DMRG_BINARY=") > text.index(
        "#SBATCH --export=NONE"
    )
    assert "/usr/bin/srun --mpi=pmi2" in text
    assert "/share/home/zhangkun/intel/oneapi" not in text
    assert "2025.2" not in text
    assert "--complex-init-eps" not in text
    assert "--D=" not in text


def test_run_paths_reject_invalid_root_and_non_uuid_identity():
    with pytest.raises(SshTransportError):
        build_dmrg_run_paths(
            "/share/home/zhangkun/RemoteAgent/../other",
            TASK_ID,
        )
    with pytest.raises(DmrgConfigurationError):
        build_dmrg_run_paths(REMOTE_ROOT, "not-a-uuid")  # type: ignore[arg-type]


def test_same_spec_and_task_produce_identical_artifacts():
    spec = DmrgRunSpec(complex_init_eps=0.05, complex_init_seed=7)
    first = render_dmrg_artifacts(
        spec,
        binary=_binary(),
        remote_root=REMOTE_ROOT,
        task_id=TASK_ID,
    )
    second = render_dmrg_artifacts(
        DmrgRunSpec(complex_init_seed=7, complex_init_eps=0.05),
        binary=_binary(),
        remote_root=REMOTE_ROOT,
        task_id=TASK_ID,
    )
    assert first == second
    assert first.spec_sha256 == second.spec_sha256


def test_frozen_artifacts_round_trip_and_tamper_rejection():
    original = render_dmrg_artifacts(
        DmrgRunSpec(complex_init_eps=0.05, complex_init_seed=7),
        binary=_binary(),
        remote_root=REMOTE_ROOT,
        task_id=TASK_ID,
    )
    frozen = original.frozen_metadata()
    restored = original.__class__.from_frozen_metadata(frozen)
    assert restored == original
    assert restored.frozen_metadata() == frozen

    tampered = {
        **frozen,
        "artifact_hex": {
            **frozen["artifact_hex"],
            "params.json": "00",
        },
    }
    with pytest.raises(DmrgConfigurationError) as error:
        original.__class__.from_frozen_metadata(tampered)
    assert str(error.value) == "hpc_dmrg_frozen_metadata_invalid"
