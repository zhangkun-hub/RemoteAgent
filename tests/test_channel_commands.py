import inspect
import json
from uuid import uuid4

import pytest

from backend.channels.commands import CommandParseError, parse_command


def _text(project_id=None, session_id=None, template_id="fixed-template"):
    return f"/run {project_id or uuid4()} {session_id or uuid4()} {template_id}"


def test_parse_command_returns_exact_inbox_schema():
    project_id = uuid4()
    session_id = uuid4()
    result = parse_command(_text(project_id, session_id, "inspect_project"))
    assert result == {
        "name": "run",
        "version": 1,
        "project_id": str(project_id),
        "session_id": str(session_id),
        "template_id": "inspect_project",
    }
    assert list(result) == [
        "name",
        "version",
        "project_id",
        "session_id",
        "template_id",
    ]
    assert "body" not in inspect.signature(parse_command).parameters


def test_uuid_hex_case_is_accepted_and_always_canonical_lowercase():
    project = "ABCDEF01-2345-6789-ABCD-EF0123456789"
    session = "0FEDCBA9-8765-4321-FEDC-BA9876543210"
    result = parse_command(f"/run {project} {session} fixed-template")
    assert result["project_id"] == project.lower()
    assert result["session_id"] == session.lower()


def test_parse_status_command_returns_exact_inbox_schema():
    task_id = "ABCDEF01-2345-6789-ABCD-EF0123456789"
    result = parse_command(f"/status {task_id}")
    assert result == {
        "name": "status",
        "version": 1,
        "task_id": task_id.lower(),
    }
    assert list(result) == ["name", "version", "task_id"]


def test_parse_task_and_approval_commands_returns_exact_schema():
    assert parse_command("/approvals") == {
        "name": "approval_list",
        "version": 1,
    }
    assert parse_command("/tasks") == {
        "name": "task_list",
        "version": 1,
    }
    approval_id = "ABCDEF01-2345-6789-ABCD-EF0123456789"
    assert parse_command(f"/approve {approval_id}") == {
        "name": "approval_decide",
        "version": 1,
        "approval_id": approval_id.lower(),
        "approve": True,
    }
    assert parse_command(f"/reject {approval_id}") == {
        "name": "approval_decide",
        "version": 1,
        "approval_id": approval_id.lower(),
        "approve": False,
    }


@pytest.mark.parametrize(
    "command",
    [
        "/approvals extra",
        "/approvals ",
        "/tasks extra",
        "/approve",
        "/approve not-a-uuid",
        "/approve {" + str(uuid4()) + "}",
        "/approve " + str(uuid4()) + " extra",
        "/reject",
        "/reject not-a-uuid",
        "/reject " + str(uuid4()) + " extra",
        "/APPROVE " + str(uuid4()),
    ],
)
def test_invalid_task_and_approval_commands_are_rejected(command):
    with pytest.raises(CommandParseError) as error:
        parse_command(command)
    assert error.value.error_code == "invalid_command"


def test_template_limits_follow_inbox_service_policy():
    result = parse_command(_text(template_id="a" + "b" * 127))
    assert len(result["template_id"]) == 128
    for template_id in (
        "",
        "-leading",
        ".leading",
        "Upper",
        "with/slash",
        "with_中文",
        "a" * 129,
    ):
        with pytest.raises(CommandParseError) as error:
            parse_command(_text(template_id=template_id))
        assert error.value.error_code == "invalid_command"


@pytest.mark.parametrize(
    "command",
    [
        "",
        "   ",
        "/run",
        "/run only-one",
        "/run p s",
        "/run p s t extra",
        "/status",
        "/status not-a-uuid",
        "/status "
        + str(uuid4())
        + " extra",
        "/STATUS "
        + str(uuid4()),
        "/RUN p s t",
        "/shell p s t",
        "run p s t",
    ],
)
def test_invalid_token_counts_and_unknown_commands_are_rejected(command):
    with pytest.raises(CommandParseError):
        parse_command(command)


@pytest.mark.parametrize(
    "project,session",
    [
        ("not-a-uuid", str(uuid4())),
        (str(uuid4()), "not-a-uuid"),
        ("a" * 32, str(uuid4())),
        ("{" + str(uuid4()) + "}", str(uuid4())),
        ("12345678-1234-1234-1234-12345678923z", str(uuid4())),
    ],
)
def test_uuid_must_be_hyphenated_hex(project, session):
    with pytest.raises(CommandParseError):
        parse_command(f"/run {project} {session} fixed-template")


@pytest.mark.parametrize(
    "text",
    [
        " /run " + str(uuid4()) + " " + str(uuid4()) + " fixed-template",
        "/run  " + str(uuid4()) + " " + str(uuid4()) + " fixed-template",
        "/run\t" + str(uuid4()) + " " + str(uuid4()) + " fixed-template",
        "/run " + str(uuid4()) + " " + str(uuid4()) + " fixed-template\n",
        "/run " + str(uuid4()) + " " + str(uuid4()) + " fixed-template\x00",
    ],
)
def test_whitespace_control_and_outer_space_are_not_silently_normalized(text):
    with pytest.raises(CommandParseError):
        parse_command(text)


def test_long_input_and_parse_errors_do_not_echo_message_text():
    marker = "SECRET_MESSAGE_BODY"
    text = "/run " + marker + " " + marker + " " + "x" * 600
    with pytest.raises(CommandParseError) as error:
        parse_command(text)
    assert error.value.error_code == "invalid_command"
    assert str(error.value) == "invalid_command"
    assert marker not in str(error.value)
    assert error.value.__cause__ is None


def test_parser_does_not_accept_structured_override_fields():
    with pytest.raises(CommandParseError):
        parse_command(
            '{"name":"run","description":"prompt","agent_type":"codex"}'
        )


@pytest.mark.parametrize(
    "text",
    [
        "/run " + "\ud800" + " x y",
        json.loads('"/run \\ud800 x y"'),
    ],
)
def test_lone_surrogate_is_uniform_safe_parse_error(text):
    with pytest.raises(CommandParseError) as error:
        parse_command(text)
    assert error.value.error_code == "invalid_command"
    assert str(error.value) == "invalid_command"
    assert error.value.__cause__ is None
