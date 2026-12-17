"""Minimal Windows Credential Manager backed secret store.

API keys are never written to config files, source code, logs, or task events.
They live in the current user's Windows Credential Manager (CRED_TYPE_GENERIC)
and are read only when a Codex child process needs that specific provider key.

An :class:`InMemoryCredentialStore` is provided for offline unit tests so no
test ever touches the real credential vault.
"""

from __future__ import annotations

import ctypes
from ctypes import wintypes
from typing import Protocol


class CredentialNotFoundError(RuntimeError):
    """The requested credential does not exist in the store."""


class CredentialStore(Protocol):
    def get(self, target: str) -> str: ...

    def set(self, target: str, secret: str) -> None: ...

    def delete(self, target: str) -> bool: ...

    def exists(self, target: str) -> bool: ...


class InMemoryCredentialStore:
    """Test double; never used in production."""

    def __init__(self, values: dict[str, str] | None = None):
        self._values = dict(values or {})

    def get(self, target: str) -> str:
        if target not in self._values:
            raise CredentialNotFoundError(f"No credential for target {target!r}")
        return self._values[target]

    def set(self, target: str, secret: str) -> None:
        self._values[target] = secret

    def delete(self, target: str) -> bool:
        return self._values.pop(target, None) is not None

    def exists(self, target: str) -> bool:
        return target in self._values


class _Credential(ctypes.Structure):
    _fields_ = [
        ("flags", wintypes.DWORD),
        ("type", wintypes.DWORD),
        ("target_name", wintypes.LPWSTR),
        ("comment", wintypes.LPWSTR),
        ("last_written", wintypes.FILETIME),
        ("blob_size", wintypes.DWORD),
        ("blob", ctypes.POINTER(ctypes.c_ubyte)),
        ("persist", wintypes.DWORD),
        ("attribute_count", wintypes.DWORD),
        ("attributes", ctypes.c_void_p),
        ("target_alias", wintypes.LPWSTR),
        ("user_name", wintypes.LPWSTR),
    ]


class WindowsCredentialStore:
    CRED_TYPE_GENERIC = 1
    CRED_PERSIST_LOCAL_MACHINE = 2
    ERROR_NOT_FOUND = 1168

    def __init__(self):
        self.advapi32 = ctypes.WinDLL("advapi32", use_last_error=True)
        self.advapi32.CredReadW.argtypes = [
            wintypes.LPCWSTR,
            wintypes.DWORD,
            wintypes.DWORD,
            ctypes.POINTER(ctypes.POINTER(_Credential)),
        ]
        self.advapi32.CredReadW.restype = wintypes.BOOL
        self.advapi32.CredWriteW.argtypes = [ctypes.POINTER(_Credential), wintypes.DWORD]
        self.advapi32.CredWriteW.restype = wintypes.BOOL
        self.advapi32.CredDeleteW.argtypes = [wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD]
        self.advapi32.CredDeleteW.restype = wintypes.BOOL
        self.advapi32.CredFree.argtypes = [ctypes.c_void_p]

    def get(self, target: str) -> str:
        creds = ctypes.POINTER(_Credential)()
        if not self.advapi32.CredReadW(target, self.CRED_TYPE_GENERIC, 0, ctypes.byref(creds)):
            error = ctypes.get_last_error()
            if error == self.ERROR_NOT_FOUND:
                raise CredentialNotFoundError(f"No credential for target {target!r}")
            raise ctypes.WinError(error)
        try:
            size = creds.contents.blob_size
            if size == 0:
                return ""
            return ctypes.string_at(creds.contents.blob, size).decode("utf-8")
        finally:
            self.advapi32.CredFree(creds)

    def set(self, target: str, secret: str) -> None:
        secret_bytes = secret.encode("utf-8")
        buffer = ctypes.create_string_buffer(secret_bytes)
        cred = _Credential()
        cred.flags = 0
        cred.type = self.CRED_TYPE_GENERIC
        cred.target_name = target
        cred.blob_size = len(secret_bytes)
        cred.blob = ctypes.cast(buffer, ctypes.POINTER(ctypes.c_ubyte))
        cred.persist = self.CRED_PERSIST_LOCAL_MACHINE
        if not self.advapi32.CredWriteW(ctypes.byref(cred), 0):
            raise ctypes.WinError(ctypes.get_last_error())

    def delete(self, target: str) -> bool:
        if not self.advapi32.CredDeleteW(target, self.CRED_TYPE_GENERIC, 0):
            error = ctypes.get_last_error()
            if error == self.ERROR_NOT_FOUND:
                return False
            raise ctypes.WinError(error)
        return True

    def exists(self, target: str) -> bool:
        try:
            self.get(target)
            return True
        except CredentialNotFoundError:
            return False


_STORE: WindowsCredentialStore | None = None


def get_credential_store() -> WindowsCredentialStore:
    global _STORE
    if _STORE is None:
        _STORE = WindowsCredentialStore()
    return _STORE


def credential_target(provider: str) -> str:
    """Stable Credential Manager target name for a Codex provider."""
    return f"RemoteAgent/Codex/{provider}"


def main(argv: list[str] | None = None) -> None:
    import argparse
    import getpass

    parser = argparse.ArgumentParser(
        prog="python -m backend.security.credential_store",
        description="Manage a Codex provider API key in Windows Credential Manager.",
    )
    parser.add_argument("action", choices=["set", "delete", "exists"])
    parser.add_argument("--provider", default="deepseek", help="provider name (default: deepseek)")
    args = parser.parse_args(argv)

    target = credential_target(args.provider)
    store = WindowsCredentialStore()
    if args.action == "set":
        secret = getpass.getpass(f"Enter API key for provider {args.provider!r} (input hidden): ").strip()
        if not secret:
            raise SystemExit("Refusing to store an empty API key")
        store.set(target, secret)
        print(f"Stored credential target {target!r}")
    elif args.action == "delete":
        print("Deleted" if store.delete(target) else "Not present")
    else:
        print(store.exists(target))


if __name__ == "__main__":
    main()
