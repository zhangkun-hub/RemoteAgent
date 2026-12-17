import os
from uuid import uuid4

import pytest

from backend.security.credential_store import (
    CredentialNotFoundError,
    InMemoryCredentialStore,
    WindowsCredentialStore,
    credential_target,
)


def test_inmemory_store_roundtrip():
    store = InMemoryCredentialStore()
    store.set("target-a", "secret-value")
    assert store.get("target-a") == "secret-value"
    assert store.exists("target-a") is True
    assert store.delete("target-a") is True
    assert store.exists("target-a") is False


def test_inmemory_store_missing_raises():
    store = InMemoryCredentialStore()
    with pytest.raises(CredentialNotFoundError):
        store.get("missing")


def test_credential_target_is_stable():
    assert credential_target("deepseek") == "RemoteAgent/Codex/deepseek"
    assert credential_target("openai") == "RemoteAgent/Codex/openai"


@pytest.mark.skipif(os.name != "nt", reason="Windows Credential Manager is Windows-only")
def test_windows_store_reads_missing_target_without_leaking():
    store = WindowsCredentialStore()
    bogus = f"RemoteAgent/Codex/TestNonexistent-{uuid4().hex}"
    with pytest.raises(CredentialNotFoundError):
        store.get(bogus)
    assert store.exists(bogus) is False
