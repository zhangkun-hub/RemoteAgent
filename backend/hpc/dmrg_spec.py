"""Validated DMRG run specification and deterministic Slurm artifacts."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from hashlib import sha256
import json
import posixpath
import re
import shlex
from typing import Annotated, Any, Literal
from uuid import UUID

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    field_validator,
    model_validator,
)

from backend.hpc.ssh_transport import validate_remote_path


DMRG_SCHEMA_VERSION = 1
DMRG_PARTITION = "256G56c"
DMRG_GCC12_LIB_DIR = "/share/software/gcc/12.1.0/lib64"
DMRG_COMPILER_LIB_DIR = (
    "/share/intel/2022.2.0/compiler/2023.2.0/linux/compiler/lib/intel64_lin"
)
DMRG_MKL_LIB_DIR = "/share/intel/2022.2.0/mkl/2023.2.0/lib/intel64"
DMRG_MPI_ROOT = "/share/intel/2022.2.0/mpi/2021.10.0"
DMRG_MPI_RELEASE_LIB_DIR = f"{DMRG_MPI_ROOT}/lib/release"
DMRG_MPI_LIB_DIR = f"{DMRG_MPI_ROOT}/lib"
DMRG_LD_LIBRARY_PATH = ":".join(
    (
        DMRG_GCC12_LIB_DIR,
        DMRG_COMPILER_LIB_DIR,
        DMRG_MKL_LIB_DIR,
        DMRG_MPI_RELEASE_LIB_DIR,
        DMRG_MPI_LIB_DIR,
    )
)

_SAFE_BINARY_PATH = re.compile(r"^/[A-Za-z0-9._/@+:=,-]+$")
_SHA256 = re.compile(r"^[0-9a-f]{64}$")
_UINT32_MAX = 4_294_967_295

_FiniteFloat = Annotated[float, Field(allow_inf_nan=False)]
_NoiseValue = Annotated[float, Field(ge=0.0, le=1.0, allow_inf_nan=False)]
_BondDimension = Annotated[int, Field(ge=1, le=2048)]


class DmrgConfigurationError(ValueError):
    """Server-side DMRG runtime configuration is incomplete or unsafe."""


class DmrgRunSpec(BaseModel):
    """Restricted first-version Honeycomb t-J DMRG parameter model."""

    model_config = ConfigDict(
        strict=True,
        extra="forbid",
        frozen=True,
        allow_inf_nan=False,
    )

    schema_version: Literal[1] = DMRG_SCHEMA_VERSION
    geometry: Literal["HoneycombXC", "HoneycombYC"] = "HoneycombXC"
    lx: int = Field(default=8, ge=2, le=64)
    ly: int = Field(default=4, ge=2, le=12)
    t: _FiniteFloat = Field(default=0.3, ge=-10.0, le=10.0)
    t2: _FiniteFloat = Field(default=0.01, ge=-5.0, le=5.0)
    j: _FiniteFloat = Field(default=0.1, ge=0.0, le=10.0)
    j2: _FiniteFloat = Field(default=0.01, ge=-5.0, le=5.0)
    phi: _FiniteFloat = Field(default=0.0, ge=-6.283185307179586, le=6.283185307179586)
    mu: _FiniteFloat = Field(default=0.0, ge=-20.0, le=20.0)
    num_hole: int = Field(default=2, ge=0)
    sweeps: int = Field(default=1, ge=1, le=32)
    dmin: int = Field(default=10, ge=1, le=256)
    dmax: int = Field(default=10, ge=1, le=2048)
    cutoff: _FiniteFloat = Field(default=1e-9, gt=0.0, le=0.1)
    lanczos_error: _FiniteFloat = Field(default=1e-9, gt=0.0, le=0.1)
    max_lanczos_iter: int = Field(default=70, ge=1, le=500)
    threads: Literal[1] = 1
    noise: tuple[_NoiseValue, ...] = Field(
        default=(1e-4, 1e-5, 1e-6, 1e-7, 1e-8, 1e-9, 1e-10, 0.0),
        min_length=1,
        max_length=32,
    )
    perturbation: _FiniteFloat = Field(default=0.0, ge=-1.0, le=1.0)
    bond_singlet_pair_perturbation: _FiniteFloat = Field(
        default=0.0,
        ge=-1.0,
        le=1.0,
    )
    wavelength: int = Field(default=4, ge=1, le=64)
    complex_init_eps: _FiniteFloat = Field(default=0.0, ge=0.0, le=1.0)
    complex_init_seed: int = Field(default=12345, ge=0, le=_UINT32_MAX)
    bond_dimensions: (
        tuple[_BondDimension, ...] | None
    ) = Field(default=None, min_length=1, max_length=32)
    partition: Literal["256G56c"] = DMRG_PARTITION
    nodes: Literal[1] = 1
    ntasks: int = Field(default=2, ge=1, le=2)
    cpus_per_task: Literal[1] = 1
    memory_gb: int = Field(default=8, ge=1, le=32)
    time_minutes: int = Field(default=5, ge=1, le=10)

    @field_validator("noise", "bond_dimensions", mode="before")
    @classmethod
    def _normalize_json_sequence(cls, value):
        if isinstance(value, list):
            return tuple(value)
        return value

    @field_validator("bond_dimensions")
    @classmethod
    def _validate_bond_dimensions(
        cls,
        value: tuple[int, ...] | None,
    ) -> tuple[int, ...] | None:
        if value is None:
            return value
        if any(
            left >= right
            for left, right in zip(value, value[1:])
        ):
            raise ValueError(
                "bond_dimensions must be strictly increasing"
            )
        return value

    @model_validator(mode="after")
    def _validate_cross_field_constraints(self):
        site_count = self.lx * self.ly * 2
        if self.num_hole >= site_count:
            raise ValueError(
                "num_hole must be less than the number of lattice sites"
            )
        if self.dmin > self.dmax:
            raise ValueError("dmin must not exceed dmax")
        if self.phi != 0.0:
            raise ValueError(
                "phi must be 0 for the first Honeycomb workflow"
            )
        if self.mu != 0.0:
            raise ValueError(
                "mu must be 0 for the current higher-symmetry build"
            )
        return self

    def case_params_payload(self) -> dict[str, Any]:
        """Return the exact JSON object read by CaseParams."""
        def finite(value: float) -> float:
            return 0.0 if value == 0.0 else float(value)

        return {
            "Geometry": self.geometry,
            "Lx": self.lx,
            "Ly": self.ly,
            "t": finite(self.t),
            "t2": finite(self.t2),
            "J": finite(self.j),
            "J2": finite(self.j2),
            "phi": 0.0,
            "mu": 0.0,
            "NumHole": self.num_hole,
            "Sweeps": self.sweeps,
            "Dmin": self.dmin,
            "Dmax": self.dmax,
            "CutOff": finite(self.cutoff),
            "LanczErr": finite(self.lanczos_error),
            "MaxLanczIter": self.max_lanczos_iter,
            "Threads": self.threads,
            "noise": [finite(value) for value in self.noise],
            "Perturbation": finite(self.perturbation),
            "BondSingletPairPerturbation": finite(
                self.bond_singlet_pair_perturbation
            ),
            "wavelength": self.wavelength,
        }

    def params_json(self) -> str:
        """Serialize deterministic canonical JSON accepted by the DMRG binary."""
        return _canonical_json(
            {"CaseParams": self.case_params_payload()}
        )

    def params_bytes(self) -> bytes:
        return self.params_json().encode("utf-8")

    def params_sha256(self) -> str:
        return sha256(self.params_bytes()).hexdigest()

    def dmrg_flags(self) -> tuple[str, ...]:
        flags: list[str] = []
        if self.complex_init_eps > 0.0:
            flags.extend(
                (
                    f"--complex-init-eps={self.complex_init_eps}",
                    f"--complex-init-seed={self.complex_init_seed}",
                )
            )
        if self.bond_dimensions is not None:
            flags.append(
                "--D=" + ",".join(
                    str(value) for value in self.bond_dimensions
                )
            )
        return tuple(flags)


@dataclass(frozen=True)
class DmrgBinaryConfig:
    path: str
    sha256: str

    def __post_init__(self) -> None:
        if (
            not isinstance(self.path, str)
            or not _SAFE_BINARY_PATH.fullmatch(self.path)
            or "//" in self.path
            or ".." in self.path.split("/")
        ):
            raise DmrgConfigurationError("hpc_dmrg_binary_path_invalid")
        if (
            not isinstance(self.sha256, str)
            or not _SHA256.fullmatch(self.sha256)
        ):
            raise DmrgConfigurationError(
                "hpc_dmrg_binary_sha256_invalid"
            )

    @classmethod
    def from_settings(cls, settings: object) -> "DmrgBinaryConfig":
        path = getattr(settings, "hpc_dmrg_binary_path", None)
        digest = getattr(settings, "hpc_dmrg_binary_sha256", None)
        if path is None and digest is None:
            raise DmrgConfigurationError(
                "hpc_dmrg_binary_not_configured"
            )
        if path is None or digest is None:
            raise DmrgConfigurationError(
                "hpc_dmrg_binary_config_incomplete"
            )
        return cls(path=path, sha256=digest)


@dataclass(frozen=True)
class DmrgRunPaths:
    task_id: UUID
    job_name: str
    run_dir: str
    params_path: str
    spec_path: str
    script_path: str
    workdir: str
    stdout_path: str
    stderr_path: str
    run_log_path: str
    mps_path: str
    temp_path: str


@dataclass(frozen=True)
class DmrgArtifacts:
    paths: DmrgRunPaths
    binary: DmrgBinaryConfig
    run_spec: DmrgRunSpec
    params_bytes: bytes
    spec_bytes: bytes
    sbatch_text: str
    dmrg_argv: tuple[str, ...]
    params_sha256: str
    spec_sha256: str
    sbatch_sha256: str

    def artifact_sha256_map(self) -> dict[str, str]:
        """Hashes that Approval, TaskEvent, and upload verification must share."""
        return {
            "params.json": self.params_sha256,
            "spec.json": self.spec_sha256,
            "run.sbatch": self.sbatch_sha256,
        }

    def approval_context(self) -> dict[str, Any]:
        """Immutable metadata bound into Approval request_details."""
        return {
            "schema_version": DMRG_SCHEMA_VERSION,
            "task_id": str(self.paths.task_id),
            "job_name": self.paths.job_name,
            "remote_root": posixpath.dirname(
                posixpath.dirname(self.paths.run_dir)
            ),
            "binary": {
                "path": self.binary.path,
                "sha256": self.binary.sha256,
            },
            "paths": {
                "run_dir": self.paths.run_dir,
                "params": self.paths.params_path,
                "spec": self.paths.spec_path,
                "script": self.paths.script_path,
                "workdir": self.paths.workdir,
                "stdout": self.paths.stdout_path,
                "stderr": self.paths.stderr_path,
                "run_log": self.paths.run_log_path,
                "mps": self.paths.mps_path,
                "temp": self.paths.temp_path,
            },
            "resources": _resource_payload(self.run_spec),
            "run_spec": self.run_spec.model_dump(mode="json"),
            "dmrg_argv": list(self.dmrg_argv),
            "artifact_sha256": self.artifact_sha256_map(),
        }

    def frozen_metadata(self) -> dict[str, Any]:
        """TaskEvent payload containing exact approved artifact bytes."""
        payload = self.approval_context()
        payload["artifact_hex"] = {
            "params.json": self.params_bytes.hex(),
            "spec.json": self.spec_bytes.hex(),
            "run.sbatch": self.sbatch_text.encode("utf-8").hex(),
        }
        return payload

    @classmethod
    def from_frozen_metadata(
        cls,
        payload: Mapping[str, Any],
    ) -> "DmrgArtifacts":
        """Validate and reconstruct the immutable approved artifact bytes."""
        try:
            if not isinstance(payload, Mapping):
                raise ValueError
            if payload.get("schema_version") != DMRG_SCHEMA_VERSION:
                raise ValueError
            task_id = UUID(str(payload["task_id"]))
            job_name = payload["job_name"]
            remote_root = payload["remote_root"]
            binary_payload = payload["binary"]
            paths_payload = payload["paths"]
            resources_payload = payload["resources"]
            run_spec_payload = payload["run_spec"]
            dmrg_argv = payload["dmrg_argv"]
            artifact_sha = payload["artifact_sha256"]
            artifact_hex = payload["artifact_hex"]
            if not all(
                isinstance(value, Mapping)
                for value in (
                    binary_payload,
                    paths_payload,
                    resources_payload,
                    run_spec_payload,
                    artifact_sha,
                    artifact_hex,
                )
            ):
                raise ValueError
            if not isinstance(job_name, str) or not isinstance(
                remote_root, str
            ):
                raise ValueError
            if not isinstance(dmrg_argv, list) or not all(
                isinstance(value, str) for value in dmrg_argv
            ):
                raise ValueError
            binary = DmrgBinaryConfig(
                path=str(binary_payload["path"]),
                sha256=str(binary_payload["sha256"]),
            )
            run_spec = DmrgRunSpec.model_validate(run_spec_payload)
            paths = build_dmrg_run_paths(remote_root, task_id)
            expected_paths = _paths_payload(paths)
            if (
                paths.job_name != job_name
                or dict(paths_payload) != expected_paths
                or dict(resources_payload) != _resource_payload(run_spec)
            ):
                raise ValueError

            expected_hashes = {
                "params.json",
                "spec.json",
                "run.sbatch",
            }
            if set(artifact_sha) != expected_hashes or set(
                artifact_hex
            ) != expected_hashes:
                raise ValueError
            artifact_bytes: dict[str, bytes] = {}
            for name in expected_hashes:
                encoded = artifact_hex[name]
                declared = artifact_sha[name]
                if (
                    not isinstance(encoded, str)
                    or not isinstance(declared, str)
                ):
                    raise ValueError
                raw = bytes.fromhex(encoded)
                if sha256(raw).hexdigest() != declared:
                    raise ValueError
                artifact_bytes[name] = raw

            params_bytes = artifact_bytes["params.json"]
            spec_bytes = artifact_bytes["spec.json"]
            sbatch_bytes = artifact_bytes["run.sbatch"]
            spec_doc = json.loads(spec_bytes.decode("utf-8"))
            if not isinstance(spec_doc, dict):
                raise ValueError
            if _canonical_json(spec_doc).encode("utf-8") != spec_bytes:
                raise ValueError
            if (
                spec_doc.get("task_id") != str(task_id)
                or spec_doc.get("job_name") != job_name
                or spec_doc.get("binary") != dict(binary_payload)
                or spec_doc.get("paths") != expected_paths
                or spec_doc.get("dmrg_argv") != dmrg_argv
                or spec_doc.get("run_spec")
                != run_spec.model_dump(mode="json")
                or spec_doc.get("hashes")
                != {
                    "params_sha256": artifact_sha["params.json"],
                    "sbatch_sha256": artifact_sha["run.sbatch"],
                }
            ):
                raise ValueError
            sbatch_text = sbatch_bytes.decode("utf-8")
            params_sha = sha256(params_bytes).hexdigest()
            spec_sha = sha256(spec_bytes).hexdigest()
            sbatch_sha = sha256(sbatch_bytes).hexdigest()
            if (
                artifact_sha["params.json"] != params_sha
                or artifact_sha["spec.json"] != spec_sha
                or artifact_sha["run.sbatch"] != sbatch_sha
            ):
                raise ValueError
            return cls(
                paths=paths,
                binary=binary,
                run_spec=run_spec,
                params_bytes=params_bytes,
                spec_bytes=spec_bytes,
                sbatch_text=sbatch_text,
                dmrg_argv=tuple(dmrg_argv),
                params_sha256=params_sha,
                spec_sha256=spec_sha,
                sbatch_sha256=sbatch_sha,
            )
        except (
            KeyError,
            TypeError,
            ValueError,
            UnicodeError,
            DmrgConfigurationError,
        ) as exc:
            if (
                isinstance(exc, DmrgConfigurationError)
                and str(exc) == "hpc_dmrg_frozen_metadata_invalid"
            ):
                raise
            raise DmrgConfigurationError(
                "hpc_dmrg_frozen_metadata_invalid"
            ) from exc


def build_dmrg_run_paths(
    remote_root: str,
    task_id: UUID,
) -> DmrgRunPaths:
    """Derive an exclusive run directory solely from the Task UUID."""
    if not isinstance(task_id, UUID):
        raise DmrgConfigurationError("hpc_dmrg_task_id_invalid")
    if not isinstance(remote_root, str) or not remote_root.strip():
        raise DmrgConfigurationError("hpc_remote_root_not_configured")
    root = remote_root.rstrip("/")
    run_dir = validate_remote_path(
        f"{root}/work/{task_id}",
        root,
    )
    job_name = f"ra-{task_id.hex[:24]}"
    paths = DmrgRunPaths(
        task_id=task_id,
        job_name=job_name,
        run_dir=run_dir,
        params_path=f"{run_dir}/inputs/params.json",
        spec_path=f"{run_dir}/inputs/spec.json",
        script_path=f"{run_dir}/run.sbatch",
        workdir=f"{run_dir}/job",
        stdout_path=f"{run_dir}/logs/stdout.log",
        stderr_path=f"{run_dir}/logs/stderr.log",
        run_log_path=f"{run_dir}/logs/run.log",
        mps_path=f"{run_dir}/job/mps",
        temp_path=f"{run_dir}/job/.temp",
    )
    for value in (
        paths.params_path,
        paths.spec_path,
        paths.script_path,
        paths.workdir,
        paths.stdout_path,
        paths.stderr_path,
        paths.run_log_path,
        paths.mps_path,
        paths.temp_path,
    ):
        validate_remote_path(value, root)
    return paths


def render_dmrg_artifacts(
    spec: DmrgRunSpec,
    *,
    binary: DmrgBinaryConfig,
    remote_root: str,
    task_id: UUID,
) -> DmrgArtifacts:
    """Render params.json, spec.json, and the fixed sbatch script."""
    if not isinstance(spec, DmrgRunSpec):
        raise DmrgConfigurationError("hpc_dmrg_spec_invalid")
    if not isinstance(binary, DmrgBinaryConfig):
        raise DmrgConfigurationError("hpc_dmrg_binary_invalid")
    paths = build_dmrg_run_paths(remote_root, task_id)
    params_bytes = spec.params_bytes()
    dmrg_argv = (
        binary.path,
        paths.params_path,
        *spec.dmrg_flags(),
    )
    sbatch_text = _render_sbatch(
        spec,
        binary,
        paths,
        dmrg_argv,
    )
    sbatch_bytes = sbatch_text.encode("utf-8")
    sbatch_sha256 = sha256(sbatch_bytes).hexdigest()
    params_sha256 = sha256(params_bytes).hexdigest()
    spec_payload = {
        "schema_version": DMRG_SCHEMA_VERSION,
        "task_id": str(task_id),
        "job_name": paths.job_name,
        "binary": {
            "path": binary.path,
            "sha256": binary.sha256,
        },
        "paths": {
            **_paths_payload(paths)
        },
        "dmrg_argv": list(dmrg_argv),
        "run_spec": spec.model_dump(mode="json"),
        "hashes": {
            "params_sha256": params_sha256,
            "sbatch_sha256": sbatch_sha256,
        },
    }
    spec_bytes = _canonical_json(spec_payload).encode("utf-8")
    return DmrgArtifacts(
        paths=paths,
        binary=binary,
        run_spec=spec,
        params_bytes=params_bytes,
        spec_bytes=spec_bytes,
        sbatch_text=sbatch_text,
        dmrg_argv=dmrg_argv,
        params_sha256=params_sha256,
        spec_sha256=sha256(spec_bytes).hexdigest(),
        sbatch_sha256=sbatch_sha256,
    )


def _render_sbatch(
    spec: DmrgRunSpec,
    binary: DmrgBinaryConfig,
    paths: DmrgRunPaths,
    dmrg_argv: tuple[str, ...],
) -> str:
    walltime = f"00:{spec.time_minutes:02d}:00"
    lines = [
        "#!/bin/bash",
        f"#SBATCH --job-name={paths.job_name}",
        f"#SBATCH --partition={spec.partition}",
        f"#SBATCH --nodes={spec.nodes}",
        f"#SBATCH --ntasks={spec.ntasks}",
        f"#SBATCH --cpus-per-task={spec.cpus_per_task}",
        f"#SBATCH --mem={spec.memory_gb}G",
        f"#SBATCH --time={walltime}",
        f"#SBATCH --chdir={paths.workdir}",
        f"#SBATCH --output={paths.stdout_path}",
        f"#SBATCH --error={paths.stderr_path}",
        "#SBATCH --export=NONE",
        "",
        "set -euo pipefail",
        "umask 077",
        "",
        f"export LD_LIBRARY_PATH={shlex.quote(DMRG_LD_LIBRARY_PATH)}",
        f"export I_MPI_ROOT={shlex.quote(DMRG_MPI_ROOT)}",
        "export I_MPI_PMI_LIBRARY=/lib64/libpmi2.so.0",
        "export I_MPI_FABRICS=shm",
        "export OMP_NUM_THREADS=1",
        "export MKL_NUM_THREADS=1",
        "export OMP_DYNAMIC=FALSE",
        "export MKL_DYNAMIC=FALSE",
        "",
        *_render_binary_integrity_guard(binary),
        "",
        f"cd {shlex.quote(paths.workdir)}",
        "if [[ -e mps || -e .temp || -e "
        f"{shlex.quote(paths.run_log_path)} ]]; then",
        '    echo "refusing to reuse an existing DMRG output directory" >&2',
        "    exit 90",
        "fi",
        "",
        "/usr/bin/srun --mpi=pmi2 \\",
        f"    --ntasks={spec.ntasks} \\",
        "    --cpus-per-task=1 \\",
        "    --kill-on-bad-exit=1 \\",
        "    --label \\",
    ]
    for argument in dmrg_argv:
        lines.append(f"    {shlex.quote(argument)} \\")
    lines.append(
        f"    > {shlex.quote(paths.run_log_path)} 2>&1"
    )
    lines.append("")
    return "\n".join(lines)


def _render_binary_integrity_guard(
    binary: DmrgBinaryConfig,
) -> list[str]:
    """Verify the frozen compute-node binary before starting DMRG."""
    return [
        f"readonly DMRG_BINARY={shlex.quote(binary.path)}",
        "readonly EXPECTED_DMRG_SHA256="
        f"{shlex.quote(binary.sha256)}",
        'if [[ ! -f "$DMRG_BINARY" ]]; then',
        '    echo "DMRG binary verification failed: binary not found" >&2',
        "    exit 91",
        "fi",
        'if ! command -v sha256sum >/dev/null 2>&1; then',
        '    echo "DMRG binary verification failed: sha256sum unavailable" '
        ">&2",
        "    exit 92",
        "fi",
        'if ! binary_sha256_output="$(sha256sum -- "$DMRG_BINARY")"; then',
        '    echo "DMRG binary verification failed: sha256sum execution '
        'failed" >&2',
        "    exit 93",
        "fi",
        'if [[ "$binary_sha256_output" == *$\'\\n\'* ]]; then',
        '    echo "DMRG binary verification failed: invalid sha256sum '
        'output" >&2',
        "    exit 94",
        "fi",
        'read -r actual_binary_sha256 ignored <<< '
        '"$binary_sha256_output"',
        'if [[ ! "$actual_binary_sha256" =~ ^[0-9a-f]{64}$ ]]; then',
        '    echo "DMRG binary verification failed: invalid sha256sum '
        'output" >&2',
        "    exit 94",
        "fi",
        'if [[ "$actual_binary_sha256" != "$EXPECTED_DMRG_SHA256" ]]; then',
        '    echo "DMRG binary SHA256 mismatch: '
        'expected=$EXPECTED_DMRG_SHA256 '
        'actual=$actual_binary_sha256" >&2',
        "    exit 95",
        "fi",
    ]


def _canonical_json(payload: Any) -> str:
    return (
        json.dumps(
            payload,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
            allow_nan=False,
        )
        + "\n"
    )


def _paths_payload(paths: DmrgRunPaths) -> dict[str, str]:
    return {
        "run_dir": paths.run_dir,
        "params": paths.params_path,
        "spec": paths.spec_path,
        "script": paths.script_path,
        "workdir": paths.workdir,
        "stdout": paths.stdout_path,
        "stderr": paths.stderr_path,
        "run_log": paths.run_log_path,
        "mps": paths.mps_path,
        "temp": paths.temp_path,
    }


def _resource_payload(spec: DmrgRunSpec) -> dict[str, Any]:
    return {
        "partition": spec.partition,
        "nodes": spec.nodes,
        "ntasks": spec.ntasks,
        "cpus_per_task": spec.cpus_per_task,
        "memory_gb": spec.memory_gb,
        "time_minutes": spec.time_minutes,
    }
