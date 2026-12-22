"""Offline protocol adapter for WeCom self-built application callbacks."""

from __future__ import annotations

import base64
import binascii
from dataclasses import dataclass, field
from enum import StrEnum
import hashlib
import hmac
import re
import xml.etree.ElementTree as ElementTree

from cryptography.hazmat.primitives.ciphers import (
    Cipher,
    algorithms,
    modes,
)


MAX_CALLBACK_XML_BYTES = 128 * 1024
MAX_ENCRYPTED_TEXT_BYTES = 128 * 1024
MAX_MESSAGE_BYTES = 64 * 1024
MAX_RECEIVE_ID_BYTES = 256

_ENCODING_AES_KEY = re.compile(r"[A-Za-z0-9]{43}\Z")
_SIGNATURE = re.compile(r"[0-9a-f]{40}\Z")
_TIMESTAMP = re.compile(r"[0-9]{1,20}\Z")
_NONCE = re.compile(r"[^\x00-\x1f\x7f]{1,128}\Z")
_XML_DECLARATION = re.compile(
    br"<!\s*(?:DOCTYPE|ENTITY)\b",
    re.IGNORECASE,
)
_XML_ROOT_START = re.compile(br"<xml(?:\s|>)")
_DECIMAL_UINT = re.compile(r"[1-9][0-9]*\Z")
_PROJECT_MESSAGE_ID = re.compile(r"[1-9][0-9]{0,18}\Z")
_SAFE_MESSAGE_TYPE = re.compile(r"[a-z][a-z0-9_]{0,31}\Z")
_MAX_PROJECT_MESSAGE_ID = (1 << 63) - 1


class WeComAppProtocolErrorCode(StrEnum):
    INVALID_TOKEN = "invalid_token"
    INVALID_TIMESTAMP = "invalid_timestamp"
    INVALID_NONCE = "invalid_nonce"
    INVALID_SIGNATURE = "invalid_signature"
    INVALID_ENCODING_AES_KEY = "invalid_encoding_aes_key"
    INVALID_BASE64 = "invalid_base64"
    INVALID_CIPHERTEXT_LENGTH = "invalid_ciphertext_length"
    INVALID_PADDING = "invalid_padding"
    INVALID_PAYLOAD = "invalid_payload"
    INVALID_MESSAGE_LENGTH = "invalid_message_length"
    PAYLOAD_TOO_LARGE = "payload_too_large"
    RECEIVE_ID_MISMATCH = "receive_id_mismatch"
    XML_TOO_LARGE = "xml_too_large"
    XML_UNSAFE = "xml_unsafe"
    INVALID_XML = "invalid_xml"
    INVALID_MESSAGE = "invalid_message"
    INVALID_MESSAGE_ID = "invalid_message_id"
    CORP_ID_MISMATCH = "corp_id_mismatch"
    AGENT_ID_MISMATCH = "agent_id_mismatch"


class WeComAppProtocolError(ValueError):
    """Fixed-code protocol failure that never retains source data."""

    def __init__(self, code: WeComAppProtocolErrorCode) -> None:
        self.code = code
        super().__init__(code.value)


@dataclass(frozen=True, slots=True, repr=False)
class WeComAppDecryptedPayload:
    message: bytes = field(repr=False)
    receive_id: str

    def __repr__(self) -> str:
        return (
            "WeComAppDecryptedPayload("
            f"receive_id={self.receive_id!r}, message=<redacted>)"
        )


@dataclass(frozen=True, slots=True, repr=False)
class WeComAppTextMessage:
    corp_id: str
    agent_id: int | None
    platform_message_id: str
    platform_user_id: str
    text: str

    def __repr__(self) -> str:
        return (
            "WeComAppTextMessage("
            f"corp_id={self.corp_id!r}, agent_id={self.agent_id}, "
            "platform_message_id=<redacted>, "
            "platform_user_id=<redacted>, text=<redacted>)"
        )


@dataclass(frozen=True, slots=True, repr=False)
class WeComAppUnsupportedMessage:
    corp_id: str
    agent_id: int | None
    message_type: str

    def __repr__(self) -> str:
        return (
            "WeComAppUnsupportedMessage("
            f"corp_id={self.corp_id!r}, agent_id={self.agent_id}, "
            f"message_type={self.message_type!r})"
        )


WeComAppCallbackResult = WeComAppTextMessage | WeComAppUnsupportedMessage


@dataclass(frozen=True, slots=True, repr=False)
class _EncryptedEnvelope:
    to_user_name: str
    agent_id: int | None
    encrypted: str = field(repr=False)


def _fail(code: WeComAppProtocolErrorCode):
    raise WeComAppProtocolError(code)


def _require_string(
    value: object,
    *,
    code: WeComAppProtocolErrorCode,
    maximum_length: int,
) -> str:
    if (
        not isinstance(value, str)
        or not value
        or len(value) > maximum_length
    ):
        _fail(code)
    return value


def _validate_signature_parameters(
    *,
    token: str,
    timestamp: str,
    nonce: str,
    encrypted: str,
) -> tuple[str, str, str, str]:
    token = _require_string(
        token,
        code=WeComAppProtocolErrorCode.INVALID_TOKEN,
        maximum_length=128,
    )
    if (
        not isinstance(timestamp, str)
        or _TIMESTAMP.fullmatch(timestamp) is None
    ):
        _fail(WeComAppProtocolErrorCode.INVALID_TIMESTAMP)
    if not isinstance(nonce, str) or _NONCE.fullmatch(nonce) is None:
        _fail(WeComAppProtocolErrorCode.INVALID_NONCE)
    if not isinstance(encrypted, str) or not encrypted:
        _fail(WeComAppProtocolErrorCode.INVALID_BASE64)
    if len(encrypted) > MAX_ENCRYPTED_TEXT_BYTES:
        _fail(WeComAppProtocolErrorCode.PAYLOAD_TOO_LARGE)
    return token, timestamp, nonce, encrypted


def compute_wecom_app_signature(
    *,
    token: str,
    timestamp: str,
    nonce: str,
    encrypted: str,
) -> str:
    token, timestamp, nonce, encrypted = (
        _validate_signature_parameters(
            token=token,
            timestamp=timestamp,
            nonce=nonce,
            encrypted=encrypted,
        )
    )
    ordered = "".join(sorted((token, timestamp, nonce, encrypted)))
    return hashlib.sha1(ordered.encode("utf-8")).hexdigest()


def verify_wecom_app_signature(
    *,
    token: str,
    timestamp: str,
    nonce: str,
    encrypted: str,
    msg_signature: str,
) -> None:
    if (
        not isinstance(msg_signature, str)
        or _SIGNATURE.fullmatch(msg_signature) is None
    ):
        _fail(WeComAppProtocolErrorCode.INVALID_SIGNATURE)
    expected = compute_wecom_app_signature(
        token=token,
        timestamp=timestamp,
        nonce=nonce,
        encrypted=encrypted,
    )
    if not hmac.compare_digest(expected, msg_signature):
        _fail(WeComAppProtocolErrorCode.INVALID_SIGNATURE)


def _decode_aes_key(encoding_aes_key: str) -> bytes:
    if (
        not isinstance(encoding_aes_key, str)
        or _ENCODING_AES_KEY.fullmatch(encoding_aes_key) is None
    ):
        _fail(WeComAppProtocolErrorCode.INVALID_ENCODING_AES_KEY)
    try:
        key = base64.b64decode(
            encoding_aes_key + "=",
            validate=True,
        )
    except (binascii.Error, ValueError):
        raise WeComAppProtocolError(
            WeComAppProtocolErrorCode.INVALID_ENCODING_AES_KEY
        ) from None
    if len(key) != 32:
        _fail(WeComAppProtocolErrorCode.INVALID_ENCODING_AES_KEY)
    return key


def _decode_base64(encrypted: str) -> bytes:
    if len(encrypted) > MAX_ENCRYPTED_TEXT_BYTES:
        _fail(WeComAppProtocolErrorCode.PAYLOAD_TOO_LARGE)
    try:
        decoded = base64.b64decode(encrypted, validate=True)
    except (binascii.Error, ValueError):
        raise WeComAppProtocolError(
            WeComAppProtocolErrorCode.INVALID_BASE64
        ) from None
    if not decoded or len(decoded) % 32 != 0:
        _fail(WeComAppProtocolErrorCode.INVALID_CIPHERTEXT_LENGTH)
    return decoded


def _unpad_pkcs7_block32(padded: bytes) -> bytes:
    if not padded or len(padded) % 32 != 0:
        _fail(WeComAppProtocolErrorCode.INVALID_PADDING)
    padding_length = padded[-1]
    if (
        padding_length < 1
        or padding_length > 32
        or padding_length > len(padded)
        or padded[-padding_length:]
        != bytes([padding_length]) * padding_length
    ):
        _fail(WeComAppProtocolErrorCode.INVALID_PADDING)
    return padded[:-padding_length]


def _decrypt_payload(
    *,
    encrypted: str,
    encoding_aes_key: str,
    expected_corp_id: str,
) -> WeComAppDecryptedPayload:
    expected_corp_id = _require_string(
        expected_corp_id,
        code=WeComAppProtocolErrorCode.RECEIVE_ID_MISMATCH,
        maximum_length=MAX_RECEIVE_ID_BYTES,
    )
    key = _decode_aes_key(encoding_aes_key)
    ciphertext = _decode_base64(encrypted)
    decryptor = Cipher(
        algorithms.AES(key),
        modes.CBC(key[:16]),
    ).decryptor()
    padded = decryptor.update(ciphertext) + decryptor.finalize()
    plaintext = _unpad_pkcs7_block32(padded)
    if len(plaintext) < 20:
        _fail(WeComAppProtocolErrorCode.INVALID_PAYLOAD)

    message_length = int.from_bytes(
        plaintext[16:20],
        byteorder="big",
        signed=False,
    )
    if message_length > MAX_MESSAGE_BYTES:
        _fail(WeComAppProtocolErrorCode.INVALID_MESSAGE_LENGTH)
    message_end = 20 + message_length
    if message_end > len(plaintext):
        _fail(WeComAppProtocolErrorCode.INVALID_MESSAGE_LENGTH)

    message = plaintext[20:message_end]
    receive_bytes = plaintext[message_end:]
    if not receive_bytes or len(receive_bytes) > MAX_RECEIVE_ID_BYTES:
        _fail(WeComAppProtocolErrorCode.INVALID_PAYLOAD)
    try:
        receive_id = receive_bytes.decode("utf-8")
    except UnicodeDecodeError:
        raise WeComAppProtocolError(
            WeComAppProtocolErrorCode.INVALID_PAYLOAD
        ) from None
    if not hmac.compare_digest(
        receive_id.encode("utf-8"),
        expected_corp_id.encode("utf-8"),
    ):
        _fail(WeComAppProtocolErrorCode.RECEIVE_ID_MISMATCH)
    return WeComAppDecryptedPayload(
        message=message,
        receive_id=receive_id,
    )


def verify_wecom_app_url(
    *,
    msg_signature: str,
    timestamp: str,
    nonce: str,
    echostr: str,
    token: str,
    encoding_aes_key: str,
    expected_corp_id: str,
) -> str:
    verify_wecom_app_signature(
        token=token,
        timestamp=timestamp,
        nonce=nonce,
        encrypted=echostr,
        msg_signature=msg_signature,
    )
    payload = _decrypt_payload(
        encrypted=echostr,
        encoding_aes_key=encoding_aes_key,
        expected_corp_id=expected_corp_id,
    )
    try:
        return payload.message.decode("utf-8")
    except UnicodeDecodeError:
        raise WeComAppProtocolError(
            WeComAppProtocolErrorCode.INVALID_PAYLOAD
        ) from None


def _parse_xml(data: bytes):
    if not isinstance(data, bytes):
        _fail(WeComAppProtocolErrorCode.INVALID_XML)
    if len(data) > MAX_CALLBACK_XML_BYTES:
        _fail(WeComAppProtocolErrorCode.XML_TOO_LARGE)
    root_start = _XML_ROOT_START.search(data)
    prolog = data[: root_start.start()] if root_start is not None else data
    if b"\x00" in data or _XML_DECLARATION.search(prolog) is not None:
        _fail(WeComAppProtocolErrorCode.XML_UNSAFE)
    try:
        root = ElementTree.fromstring(data)
    except ElementTree.ParseError:
        raise WeComAppProtocolError(
            WeComAppProtocolErrorCode.INVALID_XML
        ) from None
    if root.tag != "xml":
        _fail(WeComAppProtocolErrorCode.INVALID_XML)
    return root


def _single_text(
    root,
    name: str,
    *,
    required: bool,
) -> str | None:
    values = [
        element.text or ""
        for element in list(root)
        if element.tag == name
    ]
    if not values:
        if required:
            _fail(WeComAppProtocolErrorCode.INVALID_MESSAGE)
        return None
    if len(values) != 1:
        _fail(WeComAppProtocolErrorCode.INVALID_MESSAGE)
    return values[0]


def _parse_agent_id(value: str | None, *, required: bool) -> int | None:
    if value is None:
        if required:
            _fail(WeComAppProtocolErrorCode.INVALID_MESSAGE)
        return None
    if _DECIMAL_UINT.fullmatch(value) is None:
        _fail(WeComAppProtocolErrorCode.INVALID_MESSAGE)
    try:
        agent_id = int(value)
    except ValueError:
        raise WeComAppProtocolError(
            WeComAppProtocolErrorCode.INVALID_MESSAGE
        ) from None
    if agent_id <= 0:
        _fail(WeComAppProtocolErrorCode.INVALID_MESSAGE)
    return agent_id


def _parse_envelope(data: bytes) -> _EncryptedEnvelope:
    root = _parse_xml(data)
    to_user_name = _single_text(
        root,
        "ToUserName",
        required=True,
    )
    encrypted = _single_text(root, "Encrypt", required=True)
    agent_id = _parse_agent_id(
        _single_text(root, "AgentID", required=False),
        required=False,
    )
    assert to_user_name is not None
    assert encrypted is not None
    return _EncryptedEnvelope(
        to_user_name=to_user_name,
        agent_id=agent_id,
        encrypted=encrypted,
    )


def _project_message_id(value: str) -> str:
    # The platform documents a 64-bit integer. Phase 4B deliberately applies
    # this stricter positive, signed-range business contract before storage.
    if (
        _PROJECT_MESSAGE_ID.fullmatch(value) is None
        or int(value) > _MAX_PROJECT_MESSAGE_ID
    ):
        _fail(WeComAppProtocolErrorCode.INVALID_MESSAGE_ID)
    return value


def decode_wecom_app_callback(
    *,
    body: bytes,
    msg_signature: str,
    timestamp: str,
    nonce: str,
    token: str,
    encoding_aes_key: str,
    expected_corp_id: str,
    expected_agent_id: int | None = None,
) -> WeComAppCallbackResult:
    """Authenticate, decrypt and normalize one WeCom app callback."""
    expected_corp_id = _require_string(
        expected_corp_id,
        code=WeComAppProtocolErrorCode.CORP_ID_MISMATCH,
        maximum_length=MAX_RECEIVE_ID_BYTES,
    )
    envelope = _parse_envelope(body)

    # Decryption must never run before the platform signature succeeds.
    verify_wecom_app_signature(
        token=token,
        timestamp=timestamp,
        nonce=nonce,
        encrypted=envelope.encrypted,
        msg_signature=msg_signature,
    )
    if not hmac.compare_digest(
        envelope.to_user_name.encode("utf-8"),
        expected_corp_id.encode("utf-8"),
    ):
        _fail(WeComAppProtocolErrorCode.CORP_ID_MISMATCH)
    if (
        expected_agent_id is not None
        and envelope.agent_id is not None
        and envelope.agent_id != expected_agent_id
    ):
        _fail(WeComAppProtocolErrorCode.AGENT_ID_MISMATCH)

    payload = _decrypt_payload(
        encrypted=envelope.encrypted,
        encoding_aes_key=encoding_aes_key,
        expected_corp_id=expected_corp_id,
    )
    message_root = _parse_xml(payload.message)
    message_corp_id = _single_text(
        message_root,
        "ToUserName",
        required=True,
    )
    assert message_corp_id is not None
    if not hmac.compare_digest(
        message_corp_id.encode("utf-8"),
        expected_corp_id.encode("utf-8"),
    ):
        _fail(WeComAppProtocolErrorCode.CORP_ID_MISMATCH)

    message_agent_id = _parse_agent_id(
        _single_text(message_root, "AgentID", required=False),
        required=expected_agent_id is not None,
    )
    if envelope.agent_id is not None and (
        message_agent_id is None
        or message_agent_id != envelope.agent_id
    ):
        _fail(WeComAppProtocolErrorCode.AGENT_ID_MISMATCH)
    if (
        expected_agent_id is not None
        and message_agent_id != expected_agent_id
    ):
        _fail(WeComAppProtocolErrorCode.AGENT_ID_MISMATCH)

    message_type = _single_text(
        message_root,
        "MsgType",
        required=True,
    )
    assert message_type is not None
    if message_type != "text":
        safe_type = (
            message_type
            if _SAFE_MESSAGE_TYPE.fullmatch(message_type) is not None
            else "unknown"
        )
        return WeComAppUnsupportedMessage(
            corp_id=message_corp_id,
            agent_id=message_agent_id,
            message_type=safe_type,
        )

    platform_user_id = _single_text(
        message_root,
        "FromUserName",
        required=True,
    )
    platform_message_id = _single_text(
        message_root,
        "MsgId",
        required=True,
    )
    text = _single_text(message_root, "Content", required=True)
    assert platform_user_id is not None
    assert platform_message_id is not None
    assert text is not None
    if not platform_user_id or len(platform_user_id) > 255:
        _fail(WeComAppProtocolErrorCode.INVALID_MESSAGE)
    return WeComAppTextMessage(
        corp_id=message_corp_id,
        agent_id=message_agent_id,
        platform_message_id=_project_message_id(platform_message_id),
        platform_user_id=platform_user_id,
        text=text,
    )


__all__ = [
    "MAX_CALLBACK_XML_BYTES",
    "MAX_ENCRYPTED_TEXT_BYTES",
    "MAX_MESSAGE_BYTES",
    "WeComAppCallbackResult",
    "WeComAppDecryptedPayload",
    "WeComAppProtocolError",
    "WeComAppProtocolErrorCode",
    "WeComAppTextMessage",
    "WeComAppUnsupportedMessage",
    "compute_wecom_app_signature",
    "decode_wecom_app_callback",
    "verify_wecom_app_signature",
    "verify_wecom_app_url",
]
