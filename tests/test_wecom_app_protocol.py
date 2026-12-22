import base64
import hashlib

import pytest
from cryptography.hazmat.primitives.ciphers import (
    Cipher,
    algorithms,
    modes,
)

from backend.channels.wecom_app_protocol import (
    MAX_CALLBACK_XML_BYTES,
    MAX_ENCRYPTED_TEXT_BYTES,
    WeComAppProtocolError,
    WeComAppProtocolErrorCode,
    WeComAppTextMessage,
    WeComAppUnsupportedMessage,
    compute_wecom_app_signature,
    decode_wecom_app_callback,
    verify_wecom_app_signature,
    verify_wecom_app_url,
)


TOKEN = "QDG6eK"
ENCODING_AES_KEY = "jWmYm7qr5nMoAUwZRjGtBxmz3KA1tkAj3ykkR6q2B2C"
CORP_ID = "wx5823bf96d3bd56c7"
OFFICIAL_TIMESTAMP = "1409659813"
OFFICIAL_NONCE = "1372623149"
OFFICIAL_SIGNATURE = "477715d11cdb4164915debcba66cb864d751f3e6"
OFFICIAL_AGENT_ID = 218
OFFICIAL_CIPHERTEXT = (
    "RypEvHKD8QQKFhvQ6QleEB4J58tiPdvo+rtK1I9qca6aM/wvqnLSV5zEPeusUiX5L5X/"
    "0lWfrf0QADHHhGd3QczcdCUpj911L3vg3W/sYYvuJTs3TUUkSUXxaccAS0qhxchrRYt66w"
    "iSpGLYL42aM6A8dTT+6k4aSknmPj48kzJs8qLjvd4Xgpue06DOdnLxAUHzM6+kDZ+HMZfJ"
    "YuR+LtwGc2hgf5gsijff0ekUNXZiqATP7PF5mZxZ3Izoun1s4zG4LUMnvw2r+KqCKIw+3I"
    "QH03v+BCA9nMELNqbSf6tiWSrXJB3LAVGUcallcrw8V2t9EL4EhzJWrQUax5wLVMNS0+rU"
    "PA3k22Ncx4XXZS9o0MBH27Bo6BpNelZpS+/uh9KsNlY6bHCmJU9p8g7m3fVKn28H3KDYA5"
    "Pl/T8Z1ptDAVe0lXdQ2YoyyH2uyPIGHBZZIs2pDBS8R07+qN+E7Q=="
)


def _independent_signature(
    token,
    timestamp,
    nonce,
    encrypted,
):
    ordered = "".join(sorted([token, timestamp, nonce, encrypted]))
    return hashlib.sha1(ordered.encode("utf-8")).hexdigest()


def _independent_encrypt(
    message,
    *,
    receive_id=CORP_ID,
    encoding_aes_key=ENCODING_AES_KEY,
    random_bytes=b"0123456789abcdef",
    message_length=None,
    padding_byte=None,
):
    key = base64.b64decode(encoding_aes_key + "=")
    length = len(message) if message_length is None else message_length
    content = (
        random_bytes
        + length.to_bytes(4, byteorder="big", signed=False)
        + message
        + receive_id.encode("utf-8")
    )
    pad = 32 - (len(content) % 32)
    padding = (
        bytes([pad]) * pad
        if padding_byte is None
        else bytes([padding_byte]) * pad
    )
    encryptor = Cipher(
        algorithms.AES(key),
        modes.CBC(key[:16]),
    ).encryptor()
    encrypted = (
        encryptor.update(content + padding) + encryptor.finalize()
    )
    return base64.b64encode(encrypted).decode("ascii")


def _outer_xml(encrypted, *, corp_id=CORP_ID, agent_id=OFFICIAL_AGENT_ID):
    agent = (
        ""
        if agent_id is None
        else f"<AgentID><![CDATA[{agent_id}]]></AgentID>"
    )
    return (
        "<xml>"
        f"<ToUserName><![CDATA[{corp_id}]]></ToUserName>"
        f"<Encrypt><![CDATA[{encrypted}]]></Encrypt>"
        f"{agent}"
        "</xml>"
    ).encode("utf-8")


def _text_xml(
    *,
    msg_id="4561255354251345929",
    content="hello",
    msg_type="text",
    user="mycreate",
    corp_id=CORP_ID,
    agent_id=OFFICIAL_AGENT_ID,
):
    fields = [
        f"<ToUserName><![CDATA[{corp_id}]]></ToUserName>",
        f"<FromUserName><![CDATA[{user}]]></FromUserName>",
        "<CreateTime>1409659813</CreateTime>",
        f"<MsgType><![CDATA[{msg_type}]]></MsgType>",
        f"<Content><![CDATA[{content}]]></Content>",
        f"<MsgId>{msg_id}</MsgId>",
    ]
    if agent_id is not None:
        fields.append(f"<AgentID>{agent_id}</AgentID>")
    return ("<xml>" + "".join(fields) + "</xml>").encode("utf-8")


def _decode_generated(
    message,
    *,
    token=TOKEN,
    timestamp="1700000000",
    nonce="12345",
    expected_corp_id=CORP_ID,
    expected_agent_id=OFFICIAL_AGENT_ID,
    outer_corp_id=CORP_ID,
    outer_agent_id=OFFICIAL_AGENT_ID,
    encrypted=None,
    encoding_aes_key=ENCODING_AES_KEY,
):
    ciphertext = encrypted or _independent_encrypt(message)
    body = _outer_xml(
        ciphertext,
        corp_id=outer_corp_id,
        agent_id=outer_agent_id,
    )
    signature = _independent_signature(
        token,
        timestamp,
        nonce,
        ciphertext,
    )
    return decode_wecom_app_callback(
        body=body,
        msg_signature=signature,
        timestamp=timestamp,
        nonce=nonce,
        token=token,
        encoding_aes_key=encoding_aes_key,
        expected_corp_id=expected_corp_id,
        expected_agent_id=expected_agent_id,
    )


def _assert_code(operation, code):
    with pytest.raises(WeComAppProtocolError) as error:
        operation()
    assert error.value.code is code
    assert str(error.value) == code.value
    return error.value


def test_official_vector_decrypts_and_extracts_text_message():
    body = _outer_xml(OFFICIAL_CIPHERTEXT)

    result = decode_wecom_app_callback(
        body=body,
        msg_signature=OFFICIAL_SIGNATURE,
        timestamp=OFFICIAL_TIMESTAMP,
        nonce=OFFICIAL_NONCE,
        token=TOKEN,
        encoding_aes_key=ENCODING_AES_KEY,
        expected_corp_id=CORP_ID,
        expected_agent_id=OFFICIAL_AGENT_ID,
    )

    assert isinstance(result, WeComAppTextMessage)
    assert result.corp_id == CORP_ID
    assert result.agent_id == OFFICIAL_AGENT_ID
    assert result.platform_user_id == "mycreate"
    assert result.platform_message_id == "4561255354251345929"
    assert result.text == "hello"
    assert compute_wecom_app_signature(
        token=TOKEN,
        timestamp=OFFICIAL_TIMESTAMP,
        nonce=OFFICIAL_NONCE,
        encrypted=OFFICIAL_CIPHERTEXT,
    ) == OFFICIAL_SIGNATURE

    rendered = repr(result)
    assert "hello" not in rendered
    assert "mycreate" not in rendered
    assert "4561255354251345929" not in rendered


@pytest.mark.parametrize(
    ("timestamp", "nonce", "encrypted", "signature"),
    [
        (
            "1409659814",
            OFFICIAL_NONCE,
            OFFICIAL_CIPHERTEXT,
            OFFICIAL_SIGNATURE,
        ),
        (
            OFFICIAL_TIMESTAMP,
            "1372623150",
            OFFICIAL_CIPHERTEXT,
            OFFICIAL_SIGNATURE,
        ),
        (
            OFFICIAL_TIMESTAMP,
            OFFICIAL_NONCE,
            OFFICIAL_CIPHERTEXT[:-2] + "AA",
            OFFICIAL_SIGNATURE,
        ),
        (
            OFFICIAL_TIMESTAMP,
            OFFICIAL_NONCE,
            OFFICIAL_CIPHERTEXT,
            "0" * 40,
        ),
    ],
)
def test_signature_rejects_tampered_parameters(
    timestamp,
    nonce,
    encrypted,
    signature,
):
    _assert_code(
        lambda: verify_wecom_app_signature(
            token=TOKEN,
            timestamp=timestamp,
            nonce=nonce,
            encrypted=encrypted,
            msg_signature=signature,
        ),
        WeComAppProtocolErrorCode.INVALID_SIGNATURE,
    )


def test_signature_is_checked_before_decryption():
    _assert_code(
        lambda: decode_wecom_app_callback(
            body=_outer_xml("not-valid-base64"),
            msg_signature="0" * 40,
            timestamp=OFFICIAL_TIMESTAMP,
            nonce=OFFICIAL_NONCE,
            token=TOKEN,
            encoding_aes_key=ENCODING_AES_KEY,
            expected_corp_id=CORP_ID,
            expected_agent_id=OFFICIAL_AGENT_ID,
        ),
        WeComAppProtocolErrorCode.INVALID_SIGNATURE,
    )


def test_url_verification_returns_exact_echo_plaintext():
    echo = "echo-plain-123"
    encrypted = _independent_encrypt(echo.encode("utf-8"))
    timestamp = "1700000001"
    nonce = "nonce-1"
    signature = _independent_signature(
        TOKEN,
        timestamp,
        nonce,
        encrypted,
    )

    result = verify_wecom_app_url(
        msg_signature=signature,
        timestamp=timestamp,
        nonce=nonce,
        echostr=encrypted,
        token=TOKEN,
        encoding_aes_key=ENCODING_AES_KEY,
        expected_corp_id=CORP_ID,
    )

    assert result == echo
    assert not result.startswith("\ufeff")
    assert not result.endswith("\n")


@pytest.mark.parametrize(
    "encoding_key",
    [
        "A" * 42,
        "A" * 44,
        "!" + "A" * 42,
        "",
        None,
    ],
)
def test_invalid_encoding_aes_key_rejected(encoding_key):
    encrypted = _independent_encrypt(b"hello")
    signature = _independent_signature(
        TOKEN,
        "1700000000",
        "12345",
        encrypted,
    )
    _assert_code(
        lambda: decode_wecom_app_callback(
            body=_outer_xml(encrypted),
            msg_signature=signature,
            timestamp="1700000000",
            nonce="12345",
            token=TOKEN,
            encoding_aes_key=encoding_key,
            expected_corp_id=CORP_ID,
            expected_agent_id=OFFICIAL_AGENT_ID,
        ),
        WeComAppProtocolErrorCode.INVALID_ENCODING_AES_KEY,
    )


def test_invalid_base64_and_truncated_ciphertext_rejected():
    for encrypted, code in (
        ("not-valid-base64", WeComAppProtocolErrorCode.INVALID_BASE64),
        (
            base64.b64encode(b"x" * 16).decode("ascii"),
            WeComAppProtocolErrorCode.INVALID_CIPHERTEXT_LENGTH,
        ),
    ):
        signature = _independent_signature(
            TOKEN,
            "1700000000",
            "12345",
            encrypted,
        )
        _assert_code(
            lambda encrypted=encrypted, signature=signature: (
                decode_wecom_app_callback(
                    body=_outer_xml(encrypted),
                    msg_signature=signature,
                    timestamp="1700000000",
                    nonce="12345",
                    token=TOKEN,
                    encoding_aes_key=ENCODING_AES_KEY,
                    expected_corp_id=CORP_ID,
                    expected_agent_id=OFFICIAL_AGENT_ID,
                )
            ),
            code,
        )


def test_invalid_padding_and_receive_id_mismatch_rejected():
    bad_padding = _independent_encrypt(
        _text_xml(),
        padding_byte=33,
    )
    _assert_code(
        lambda: _decode_generated(
            _text_xml(),
            encrypted=bad_padding,
        ),
        WeComAppProtocolErrorCode.INVALID_PADDING,
    )

    wrong_receiver = _independent_encrypt(
        _text_xml(),
        receive_id="another-corp",
    )
    _assert_code(
        lambda: _decode_generated(
            _text_xml(),
            encrypted=wrong_receiver,
        ),
        WeComAppProtocolErrorCode.RECEIVE_ID_MISMATCH,
    )

    wrong_key = base64.b64encode(bytes(range(32))).decode("ascii").rstrip(
        "="
    )
    wrong_key_ciphertext = _independent_encrypt(
        _text_xml(),
        encoding_aes_key=wrong_key,
    )
    with pytest.raises(WeComAppProtocolError) as wrong_key_error:
        _decode_generated(
            _text_xml(),
            encrypted=wrong_key_ciphertext,
        )
    assert wrong_key_error.value.code in {
        WeComAppProtocolErrorCode.INVALID_PADDING,
        WeComAppProtocolErrorCode.INVALID_PAYLOAD,
        WeComAppProtocolErrorCode.RECEIVE_ID_MISMATCH,
    }


def test_truncated_length_field_and_short_payload_rejected():
    invalid_length = _independent_encrypt(
        b"x",
        message_length=100,
        receive_id=CORP_ID,
    )
    _assert_code(
        lambda: _decode_generated(
            b"x",
            encrypted=invalid_length,
        ),
        WeComAppProtocolErrorCode.INVALID_MESSAGE_LENGTH,
    )

    key = base64.b64decode(ENCODING_AES_KEY + "=")
    short_content = b"short"
    padding = bytes([32 - len(short_content)]) * (
        32 - len(short_content)
    )
    encryptor = Cipher(
        algorithms.AES(key),
        modes.CBC(key[:16]),
    ).encryptor()
    short_ciphertext = base64.b64encode(
        encryptor.update(short_content + padding)
        + encryptor.finalize()
    ).decode("ascii")
    _assert_code(
        lambda: _decode_generated(
            b"x",
            encrypted=short_ciphertext,
        ),
        WeComAppProtocolErrorCode.INVALID_PAYLOAD,
    )


def test_unsafe_oversized_and_malformed_xml_rejected():
    dtd = b'<!DOCTYPE xml [<!ENTITY x "boom">]><xml>&x;</xml>'
    _assert_code(
        lambda: decode_wecom_app_callback(
            body=dtd,
            msg_signature="0" * 40,
            timestamp="1700000000",
            nonce="12345",
            token=TOKEN,
            encoding_aes_key=ENCODING_AES_KEY,
            expected_corp_id=CORP_ID,
        ),
        WeComAppProtocolErrorCode.XML_UNSAFE,
    )

    entity_message = b'<!DOCTYPE xml [<!ENTITY x "boom">]><xml>&x;</xml>'
    entity_ciphertext = _independent_encrypt(entity_message)
    _assert_code(
        lambda: _decode_generated(
            entity_message,
            encrypted=entity_ciphertext,
        ),
        WeComAppProtocolErrorCode.XML_UNSAFE,
    )

    oversized = b"x" * (MAX_CALLBACK_XML_BYTES + 1)
    _assert_code(
        lambda: decode_wecom_app_callback(
            body=oversized,
            msg_signature="0" * 40,
            timestamp="1700000000",
            nonce="12345",
            token=TOKEN,
            encoding_aes_key=ENCODING_AES_KEY,
            expected_corp_id=CORP_ID,
        ),
        WeComAppProtocolErrorCode.XML_TOO_LARGE,
    )

    _assert_code(
        lambda: decode_wecom_app_callback(
            body=b"<xml><Encrypt>",
            msg_signature="0" * 40,
            timestamp="1700000000",
            nonce="12345",
            token=TOKEN,
            encoding_aes_key=ENCODING_AES_KEY,
            expected_corp_id=CORP_ID,
        ),
        WeComAppProtocolErrorCode.INVALID_XML,
    )
    _assert_code(
        lambda: verify_wecom_app_signature(
            token=TOKEN,
            timestamp="1700000000",
            nonce="12345",
            encrypted="A" * (MAX_ENCRYPTED_TEXT_BYTES + 1),
            msg_signature="0" * 40,
        ),
        WeComAppProtocolErrorCode.PAYLOAD_TOO_LARGE,
    )


def test_unsupported_message_type_is_distinct_from_text():
    message = _text_xml(msg_type="image")
    result = _decode_generated(message)

    assert isinstance(result, WeComAppUnsupportedMessage)
    assert not isinstance(result, WeComAppTextMessage)
    assert result.corp_id == CORP_ID
    assert result.agent_id == OFFICIAL_AGENT_ID
    assert result.message_type == "image"


def test_cdata_text_containing_xml_markup_wording_is_not_a_dtd():
    content = "ordinary <!DOCTYPE text"
    result = _decode_generated(_text_xml(content=content))
    assert isinstance(result, WeComAppTextMessage)
    assert result.text == content


@pytest.mark.parametrize("message_id", ["1", str((1 << 63) - 1)])
def test_project_message_id_upper_and_lower_bounds_accepted(message_id):
    result = _decode_generated(_text_xml(msg_id=message_id))
    assert isinstance(result, WeComAppTextMessage)
    assert result.platform_message_id == message_id


@pytest.mark.parametrize(
    "message_id",
    [
        "0",
        "01",
        "-1",
        "+1",
        "abc",
        str(1 << 63),
    ],
)
def test_invalid_project_message_id_rejected(message_id):
    _assert_code(
        lambda: _decode_generated(_text_xml(msg_id=message_id)),
        WeComAppProtocolErrorCode.INVALID_MESSAGE_ID,
    )


def test_outer_and_inner_identifiers_must_match_connector():
    _assert_code(
        lambda: _decode_generated(
            _text_xml(),
            outer_corp_id="other-corp",
        ),
        WeComAppProtocolErrorCode.CORP_ID_MISMATCH,
    )
    _assert_code(
        lambda: _decode_generated(
            _text_xml(agent_id=219),
            expected_agent_id=218,
        ),
        WeComAppProtocolErrorCode.AGENT_ID_MISMATCH,
    )
    _assert_code(
        lambda: _decode_generated(
            _text_xml(corp_id="other-inner-corp"),
        ),
        WeComAppProtocolErrorCode.CORP_ID_MISMATCH,
    )


def test_protocol_errors_do_not_embed_sensitive_inputs():
    secret_content = "private-message-body"
    ciphertext = _independent_encrypt(_text_xml(content=secret_content))
    errors = [
        _assert_code(
            lambda: decode_wecom_app_callback(
                body=_outer_xml(ciphertext),
                msg_signature="0" * 40,
                timestamp="1700000000",
                nonce="12345",
                token=TOKEN,
                encoding_aes_key=ENCODING_AES_KEY,
                expected_corp_id=CORP_ID,
            ),
            WeComAppProtocolErrorCode.INVALID_SIGNATURE,
        ),
        _assert_code(
            lambda: decode_wecom_app_callback(
                body=_outer_xml("not-base64"),
                msg_signature=_independent_signature(
                    TOKEN,
                    "1700000000",
                    "12345",
                    "not-base64",
                ),
                timestamp="1700000000",
                nonce="12345",
                token=TOKEN,
                encoding_aes_key=ENCODING_AES_KEY,
                expected_corp_id=CORP_ID,
            ),
            WeComAppProtocolErrorCode.INVALID_BASE64,
        ),
    ]
    for error in errors:
        rendered = f"{error!s} {error!r}"
        for sensitive in (
            TOKEN,
            ENCODING_AES_KEY,
            ciphertext,
            secret_content,
        ):
            assert sensitive not in rendered
