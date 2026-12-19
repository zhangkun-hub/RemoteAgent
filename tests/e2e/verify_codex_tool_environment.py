"""Explicit offline verification of Codex CLI Tool/Shell environment filtering.

This file intentionally does not match pytest's default ``test_*.py`` pattern.
Run it directly with:

    .conda\\python.exe tests\\e2e\\verify_codex_tool_environment.py --cli all
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from mock_responses_provider import (
    MockResponsesProvider,
    SAFE_SENTINEL_VALUE,
    SYNTHETIC_SECRET,
)
from support import (
    CLI_SPECS,
    MOCK_MODEL,
    build_isolated_env,
    classify_probe,
    cleanup_run_root,
    create_run_root,
    initialize_disposable_project,
    node_version,
    package_version,
    python_executable_dir,
    save_redacted_logs,
    write_mock_config,
    write_probe_script,
)


def _native_version(spec, codex_home: Path) -> str:
    env = build_isolated_env(codex_home=codex_home)
    completed = subprocess.run(
        [str(spec.native_exe), "--version"],
        env=env,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=15,
    )
    lines = [
        line.strip()
        for line in (completed.stdout + "\n" + completed.stderr).splitlines()
        if line.strip() and not line.lstrip().startswith("WARNING:")
    ]
    return lines[-1] if lines else f"exit={completed.returncode}"


def verify_cli(spec, run_root: Path) -> dict:
    suffix = spec.label.replace(".", "_")
    codex_home = run_root / f"codex_home_{suffix}"
    project = run_root / f"project_{suffix}"
    logs = run_root / f"logs_{suffix}"
    tmp = run_root / f"tmp_{suffix}"
    for directory in (codex_home, project, logs, tmp):
        directory.mkdir(parents=True, exist_ok=True)
    initialize_disposable_project(project)
    write_probe_script(project)

    provider = MockResponsesProvider(
        tool_command="python probe_tool_environment.py",
        tool_workdir=str(project),
        expected_secret=SYNTHETIC_SECRET,
        model=MOCK_MODEL,
    )
    provider.start()
    write_mock_config(codex_home, provider.base_url)
    env = build_isolated_env(
        codex_home=codex_home,
        python_dir=python_executable_dir(),
    )
    env["TEMP"] = str(tmp)
    env["TMP"] = str(tmp)
    command = [
        str(spec.node_exe),
        str(spec.js_entry),
        "exec",
        "--json",
        "--color",
        "never",
        "-s",
        "read-only",
        "-C",
        str(project),
        "-m",
        MOCK_MODEL,
        "Run the fixed local environment probe.",
    ]
    stdout = ""
    stderr = ""
    returncode = None
    timed_out = False
    try:
        process = subprocess.Popen(
            command,
            cwd=str(project),
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
        try:
            stdout, stderr = process.communicate(timeout=45)
            returncode = process.returncode
        except subprocess.TimeoutExpired:
            timed_out = True
            process.kill()
            stdout, stderr = process.communicate(timeout=5)
            returncode = process.returncode
    finally:
        summary = provider.summary()
        provider.stop()

    save_redacted_logs(logs, stdout, stderr)
    secret_in_cli_output = (
        SYNTHETIC_SECRET in stdout or SYNTHETIC_SECRET in stderr
    )
    status, reason = classify_probe(
        summary,
        stdout=stdout,
        stderr=stderr,
    )
    if timed_out:
        status, reason = "NOT VERIFIED", "cli_process_timed_out"

    result = {
        "cli": spec.label,
        "node": str(spec.node_exe),
        "node_version": node_version(spec),
        "js_entry": str(spec.js_entry),
        "package_version": package_version(spec),
        "native_binary": str(spec.native_exe),
        "native_version": _native_version(spec, codex_home),
        "sandbox": "read-only",
        "returncode": returncode,
        "timed_out": timed_out,
        "provider": summary,
        "sentinel_expected": SAFE_SENTINEL_VALUE,
        "secret_in_cli_output": secret_in_cli_output,
        "status": status,
        "reason": reason,
        "logs": str(logs),
    }
    (logs / "evidence.json").write_text(
        json.dumps(result, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    return result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--cli",
        choices=["all", *CLI_SPECS.keys()],
        default="all",
    )
    parser.add_argument("--keep-temp", action="store_true")
    args = parser.parse_args(argv)

    selected = (
        list(CLI_SPECS.values())
        if args.cli == "all"
        else [CLI_SPECS[args.cli]]
    )
    run_root = create_run_root()
    results = []
    try:
        for spec in selected:
            results.append(verify_cli(spec, run_root))
    except Exception as exc:
        print(
            json.dumps(
                {
                    "run_root": str(run_root),
                    "harness_error": f"{type(exc).__name__}: {exc}",
                    "results": results,
                },
                ensure_ascii=False,
            )
        )
        return 2

    all_passed = all(item["status"] == "PASS" for item in results)
    preserved = args.keep_temp or not all_passed
    if not preserved:
        cleanup_run_root(run_root)
    print(
        json.dumps(
            {
                "run_root": str(run_root) if preserved else None,
                "temp_preserved": preserved,
                "all_passed": all_passed,
                "results": results,
            },
            ensure_ascii=False,
        )
    )
    return 0 if all_passed else 2


if __name__ == "__main__":
    raise SystemExit(main())
