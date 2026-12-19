from __future__ import annotations

import sys
import urllib.error
import urllib.request
from pathlib import Path

import pytest


E2E_DIR = Path(__file__).resolve().parent
if str(E2E_DIR) not in sys.path:
    sys.path.insert(0, str(E2E_DIR))

from verify_codex_e1_preconditions import (  # noqa: E402
    CASES,
    NetworkTrap,
)


def test_e1_precondition_cases_cover_tools_and_both_retry_layers():
    by_name = {case["name"]: case for case in CASES}

    assert set(by_name) == {
        "tool_disable",
        "http_retry_zero",
        "http_retry_control_one",
        "stream_retry_zero",
        "stream_retry_control_one",
    }
    assert by_name["http_retry_zero"]["expected_requests"] == 1
    assert by_name["http_retry_control_one"]["expected_requests"] == 2
    assert by_name["stream_retry_zero"]["expected_requests"] == 1
    assert by_name["stream_retry_control_one"]["expected_requests"] == 2


def test_network_trap_records_only_connection_counts():
    trap = NetworkTrap().start()
    try:
        with pytest.raises(urllib.error.HTTPError):
            urllib.request.urlopen(trap.url + "/probe", timeout=5)
        summary = trap.summary()
    finally:
        trap.stop()

    assert summary["http_attempts"] == 1
    assert summary["connect_attempts"] == 0
    assert summary["total_connections"] == 1
    assert len(summary["http_hosts"]) == 1


def test_precondition_config_generation_stays_loopback_only():
    source = Path(
        E2E_DIR / "verify_codex_e1_preconditions.py"
    ).read_text(encoding="utf-8")

    assert "api.deepseek.com" not in source
    assert "api.openai.com" not in source
    assert "CredentialManager" not in source
    assert "auth.json" not in source
