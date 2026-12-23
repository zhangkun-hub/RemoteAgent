from __future__ import annotations

import os
from types import SimpleNamespace
from uuid import uuid4

import pytest
from pydantic import ValidationError
from sqlalchemy import func, select

from backend.channels.task_intent import (
    FakeTaskIntentInterpreter,
    MAX_SESSION_HINT_CHARACTERS,
    MAX_TASK_INTENT_PROMPT_CHARACTERS,
    TaskIntent,
    TaskIntentErrorCode,
    TaskIntentInterpreterError,
    TaskIntentValidationError,
    TaskTargetResolutionCode,
    TaskTargetResolver,
    validate_task_intent,
)
from backend.settings import Settings
from backend.storage.models import Project, SessionRecord


def _intent(
    *,
    project_hint: str | None = "Alpha",
    session_hint: str | None = None,
) -> TaskIntent:
    return TaskIntent(
        intent="submit_task",
        prompt="Inspect the selected project for potential problems.",
        project_hint=project_hint,
        session_hint=session_hint,
    )


def _add_project(
    db,
    owner,
    *,
    name: str,
    root_path: str,
    status: str = "active",
) -> Project:
    project = Project(
        owner_id=owner.id,
        name=name,
        root_path=root_path,
        project_type="mapped",
        status=status,
    )
    db.add(project)
    db.commit()
    return project


def _add_session(
    db,
    owner,
    project,
    *,
    title: str | None,
    status: str = "active",
) -> SessionRecord:
    session = SessionRecord(
        user_id=owner.id,
        project_id=project.id,
        title=title,
        status=status,
    )
    db.add(session)
    db.commit()
    return session


def _resolver(
    db,
    *,
    project_service=None,
    session_service=None,
) -> TaskTargetResolver:
    return TaskTargetResolver(
        db,
        Settings(_env_file=None),
        project_service=project_service,
        session_service=session_service,
    )


def test_valid_task_intent_is_strict_and_round_trips():
    intent = validate_task_intent(
        {
            "intent": "submit_task",
            "prompt": "Inspect the project.",
            "project_hint": r"D:\DMRG-data-processing",
            "session_hint": "main",
        }
    )

    assert isinstance(intent, TaskIntent)
    assert intent.intent == "submit_task"
    assert intent.prompt == "Inspect the project."
    assert intent.project_hint == r"D:\DMRG-data-processing"
    assert intent.session_hint == "main"


@pytest.mark.parametrize(
    ("payload", "expected"),
    [
        (
            {"intent": "submit_task", "prompt": ""},
            TaskIntentErrorCode.EMPTY_PROMPT,
        ),
        (
            {"intent": "submit_task", "prompt": "   "},
            TaskIntentErrorCode.EMPTY_PROMPT,
        ),
        (
            {
                "intent": "submit_task",
                "prompt": "x" * (MAX_TASK_INTENT_PROMPT_CHARACTERS + 1),
            },
            TaskIntentErrorCode.PROMPT_TOO_LONG,
        ),
        (
            {"intent": "cancel_task", "prompt": "Cancel the task."},
            TaskIntentErrorCode.UNSUPPORTED_INTENT,
        ),
        (
            {"intent": "submit_task"},
            TaskIntentErrorCode.INVALID_OUTPUT_STRUCTURE,
        ),
        (
            {"intent": "submit_task", "prompt": 42},
            TaskIntentErrorCode.INVALID_OUTPUT_STRUCTURE,
        ),
        (
            {
                "intent": "submit_task",
                "prompt": "Inspect.",
                "project_hint": 42,
            },
            TaskIntentErrorCode.INVALID_PROJECT_HINT,
        ),
        (
            {
                "intent": "submit_task",
                "prompt": "Inspect.",
                "project_hint": "",
            },
            TaskIntentErrorCode.INVALID_PROJECT_HINT,
        ),
        (
            {
                "intent": "submit_task",
                "prompt": "Inspect.",
                "session_hint": ["main"],
            },
            TaskIntentErrorCode.INVALID_SESSION_HINT,
        ),
        (
            {
                "intent": "submit_task",
                "prompt": "Inspect.",
                "session_hint": "x" * (MAX_SESSION_HINT_CHARACTERS + 1),
            },
            TaskIntentErrorCode.INVALID_SESSION_HINT,
        ),
        (
            ["submit_task", "Inspect."],
            TaskIntentErrorCode.INVALID_OUTPUT_STRUCTURE,
        ),
    ],
)
def test_task_intent_rejects_invalid_shapes_with_fixed_codes(
    payload,
    expected,
):
    with pytest.raises(TaskIntentValidationError) as raised:
        validate_task_intent(payload)

    assert raised.value.code is expected
    assert str(raised.value) == expected.value


@pytest.mark.parametrize(
    "field_name",
    [
        "user_id",
        "owner_id",
        "project_id",
        "session_id",
        "approval",
        "policy",
        "agent_type",
        "adapter",
        "execution_profile",
        "credential",
        "timeout",
        "priority",
    ],
)
def test_task_intent_rejects_authority_and_execution_fields(field_name):
    marker = "UNTRUSTED_VALUE_MUST_NOT_APPEAR"
    payload = {
        "intent": "submit_task",
        "prompt": "Inspect.",
        field_name: marker,
    }

    with pytest.raises(TaskIntentValidationError) as raised:
        validate_task_intent(payload)

    assert raised.value.code is TaskIntentErrorCode.UNKNOWN_FIELD
    assert marker not in str(raised.value)


def test_task_intent_maximum_prompt_length_is_accepted():
    intent = validate_task_intent(
        {
            "intent": "submit_task",
            "prompt": "x" * MAX_TASK_INTENT_PROMPT_CHARACTERS,
        }
    )

    assert len(intent.prompt) == MAX_TASK_INTENT_PROMPT_CHARACTERS


def test_model_construct_instance_is_revalidated_and_rejected():
    forged = TaskIntent.model_construct(
        intent="delete_task",
        prompt="",
        project_hint="Alpha",
    )

    with pytest.raises(TaskIntentValidationError) as raised:
        validate_task_intent(forged)

    assert raised.value.code is TaskIntentErrorCode.UNSUPPORTED_INTENT


def test_model_copy_update_is_revalidated_and_rejected():
    valid = _intent(project_hint="Alpha")
    forged = valid.model_copy(
        update={
            "intent": "delete_task",
            "prompt": "",
        }
    )

    with pytest.raises(TaskIntentValidationError) as raised:
        validate_task_intent(forged)

    assert raised.value.code is TaskIntentErrorCode.UNSUPPORTED_INTENT


def test_model_copy_unexpected_field_is_not_silently_discarded():
    valid = _intent(project_hint="Alpha")
    forged = valid.model_copy(update={"unexpected": "value"})

    with pytest.raises(TaskIntentValidationError) as raised:
        validate_task_intent(forged)

    assert raised.value.code is TaskIntentErrorCode.UNKNOWN_FIELD
    assert "unexpected" not in str(raised.value)
    assert "value" not in str(raised.value)


def test_valid_task_intent_instance_returns_independent_frozen_copy():
    valid = _intent(project_hint="Alpha", session_hint="main")

    validated = validate_task_intent(valid)

    assert validated == valid
    assert validated is not valid
    with pytest.raises(ValidationError):
        validated.prompt = "modified"


def test_fake_interpreter_returns_stable_validated_intents():
    raw = {
        "intent": "submit_task",
        "prompt": "Inspect the project.",
        "project_hint": r"D:\Project",
        "session_hint": None,
    }
    interpreter = FakeTaskIntentInterpreter({"inspect": raw})
    raw["prompt"] = "mutated after construction"

    first = interpreter.interpret("inspect")
    second = interpreter.interpret("inspect")

    assert isinstance(first, TaskIntent)
    assert first == second
    assert first is not second
    assert first.prompt == "Inspect the project."


def test_fake_interpreter_rejects_forged_task_intent_presets():
    valid = _intent(project_hint="Alpha")
    forged_values = [
        TaskIntent.model_construct(
            intent="delete_task",
            prompt="",
            project_hint="Alpha",
        ),
        valid.model_copy(
            update={
                "intent": "delete_task",
                "prompt": "",
            }
        ),
        valid.model_copy(update={"unexpected": "value"}),
    ]

    for forged in forged_values:
        interpreter = FakeTaskIntentInterpreter({"input": forged})
        with pytest.raises(TaskIntentValidationError):
            interpreter.interpret("input")


@pytest.mark.parametrize(
    ("response", "expected"),
    [
        (
            {"intent": "submit_task"},
            TaskIntentErrorCode.INVALID_OUTPUT_STRUCTURE,
        ),
        (
            {"intent": "delete_task", "prompt": "Delete."},
            TaskIntentErrorCode.UNSUPPORTED_INTENT,
        ),
    ],
)
def test_fake_interpreter_uses_the_shared_validation_entry(
    response,
    expected,
):
    interpreter = FakeTaskIntentInterpreter({"input": response})

    with pytest.raises(TaskIntentValidationError) as raised:
        interpreter.interpret("input")

    assert raised.value.code is expected


def test_fake_interpreter_simulates_timeout_and_parse_failure():
    timeout = FakeTaskIntentInterpreter(
        {"slow": TaskIntentErrorCode.INTERPRETER_TIMEOUT}
    )
    unavailable = FakeTaskIntentInterpreter(
        {"broken": TaskIntentErrorCode.INTERPRETER_UNAVAILABLE}
    )

    with pytest.raises(TaskIntentInterpreterError) as timeout_error:
        timeout.interpret("slow")
    with pytest.raises(TaskIntentInterpreterError) as parse_error:
        unavailable.interpret("broken")
    with pytest.raises(TaskIntentInterpreterError) as unknown_error:
        unavailable.interpret("not-preset")

    assert timeout_error.value.code is TaskIntentErrorCode.INTERPRETER_TIMEOUT
    assert parse_error.value.code is TaskIntentErrorCode.INTERPRETER_UNAVAILABLE
    assert unknown_error.value.code is TaskIntentErrorCode.INTERPRETER_UNAVAILABLE


@pytest.mark.parametrize(
    "error_code",
    [
        TaskIntentErrorCode.EMPTY_PROMPT,
        TaskIntentErrorCode.UNKNOWN_FIELD,
    ],
)
def test_fake_interpreter_rejects_unsupported_preset_error_codes(
    error_code,
):
    with pytest.raises(
        ValueError,
        match="Unsupported fake interpreter error code",
    ):
        FakeTaskIntentInterpreter({"input": error_code})


class _CountingProjectService:
    def __init__(self):
        self.list_calls = 0

    def list(
        self,
        user,
        *,
        offset,
        limit,
        name,
        project_type,
    ):
        self.list_calls += 1
        return []


class _CountingSessionService:
    def __init__(self):
        self.list_calls = 0
        self.get_calls = 0

    def list(
        self,
        user,
        *,
        offset,
        limit,
        project_id,
        status,
    ):
        self.list_calls += 1
        return []

    def get(self, user, session_id):
        self.get_calls += 1
        raise AssertionError("Session lookup must not run")


def test_resolver_rejects_invalid_instance_before_any_database_query(
    db,
    user,
):
    forged = _intent(project_hint="Alpha").model_copy(
        update={
            "intent": "delete_task",
            "prompt": "",
        }
    )
    project_service = _CountingProjectService()
    session_service = _CountingSessionService()
    resolver = _resolver(
        db,
        project_service=project_service,
        session_service=session_service,
    )

    result = resolver.resolve(user, forged)

    assert result.outcome is TaskTargetResolutionCode.INVALID_INTENT
    assert result.resolved is False
    assert project_service.list_calls == 0
    assert session_service.list_calls == 0
    assert session_service.get_calls == 0


def test_resolver_finds_unique_owner_project_and_active_session(
    db,
    user,
    tmp_path,
):
    project = _add_project(
        db,
        user,
        name="Alpha",
        root_path=str(tmp_path / "alpha"),
    )
    session = _add_session(db, user, project, title="Working Session")
    project_count = db.scalar(select(func.count()).select_from(Project))
    session_count = db.scalar(
        select(func.count()).select_from(SessionRecord)
    )

    by_name = _resolver(db).resolve(
        user,
        _intent(project_hint="alpha"),
    )
    by_path = _resolver(db).resolve(
        user,
        _intent(project_hint=str(project.root_path)),
    )

    for result in (by_name, by_path):
        assert result.outcome is TaskTargetResolutionCode.RESOLVED
        assert result.project_id == project.id
        assert result.session_id == session.id
        assert result.resolved is True
    assert db.scalar(select(func.count()).select_from(Project)) == project_count
    assert (
        db.scalar(select(func.count()).select_from(SessionRecord))
        == session_count
    )


@pytest.mark.parametrize(
    "variant",
    ["case", "separator", "dot", "dotdot", "trailing"],
)
def test_resolver_matches_supported_windows_path_variants(
    db,
    user,
    tmp_path,
    variant,
):
    root = tmp_path / "PathVariant"
    project = _add_project(
        db,
        user,
        name="Registered Path Variant",
        root_path=str(root),
    )
    session = _add_session(db, user, project, title="Main")
    if variant == "case":
        hint = str(root).swapcase()
    elif variant == "separator":
        hint = str(root).replace(os.sep, "/")
    elif variant == "dot":
        hint = f"{root.parent}{os.sep}.{os.sep}{root.name}"
    elif variant == "dotdot":
        hint = (
            f"{root.parent}{os.sep}placeholder{os.sep}.."
            f"{os.sep}{root.name}"
        )
    else:
        hint = f"{root}{os.sep}"

    result = _resolver(db).resolve(user, _intent(project_hint=hint))

    assert result.outcome is TaskTargetResolutionCode.RESOLVED
    assert result.project_id == project.id
    assert result.session_id == session.id


def test_resolver_does_not_match_relative_or_nul_path(
    db,
    user,
    tmp_path,
):
    root = tmp_path / "RegisteredFolder"
    _add_project(
        db,
        user,
        name="Different Project Name",
        root_path=str(root),
    )
    resolver = _resolver(db)

    relative = resolver.resolve(
        user,
        _intent(project_hint=root.name),
    )
    nul_path = resolver.resolve(
        user,
        _intent(project_hint=f"{root}{chr(0)}suffix"),
    )

    assert relative.outcome is TaskTargetResolutionCode.PROJECT_NOT_FOUND
    assert nul_path.outcome is TaskTargetResolutionCode.PROJECT_NOT_FOUND
    assert relative.project_id is None
    assert nul_path.project_id is None


def test_resolver_supports_explicit_session_title(db, user, tmp_path):
    project = _add_project(
        db,
        user,
        name="Alpha",
        root_path=str(tmp_path / "alpha"),
    )
    first = _add_session(db, user, project, title="First")
    _add_session(db, user, project, title="Second")

    result = _resolver(db).resolve(
        user,
        _intent(project_hint="Alpha", session_hint="first"),
    )

    assert result.outcome is TaskTargetResolutionCode.RESOLVED
    assert result.session_id == first.id


def test_resolver_rejects_missing_and_ambiguous_sessions(db, user, tmp_path):
    project = _add_project(
        db,
        user,
        name="Alpha",
        root_path=str(tmp_path / "alpha"),
    )
    resolver = _resolver(db)

    no_session = resolver.resolve(user, _intent(project_hint="Alpha"))
    assert no_session.outcome is TaskTargetResolutionCode.SESSION_NOT_FOUND

    first = _add_session(db, user, project, title="Duplicate")
    second = _add_session(db, user, project, title="Duplicate")
    ambiguous = resolver.resolve(user, _intent(project_hint="Alpha"))
    ambiguous_title = resolver.resolve(
        user,
        _intent(project_hint="Alpha", session_hint="Duplicate"),
    )

    assert ambiguous.outcome is TaskTargetResolutionCode.SESSION_AMBIGUOUS
    assert (
        ambiguous_title.outcome
        is TaskTargetResolutionCode.SESSION_AMBIGUOUS
    )
    assert ambiguous.project_id is None
    assert ambiguous.session_id is None
    assert first.id != second.id


def test_resolver_rejects_session_from_different_project(db, user, tmp_path):
    first_project = _add_project(
        db,
        user,
        name="First",
        root_path=str(tmp_path / "first"),
    )
    second_project = _add_project(
        db,
        user,
        name="Second",
        root_path=str(tmp_path / "second"),
    )
    second_session = _add_session(
        db,
        user,
        second_project,
        title="Other Project",
    )

    result = _resolver(db).resolve(
        user,
        _intent(
            project_hint=str(first_project.id),
            session_hint=str(second_session.id),
        ),
    )

    assert (
        result.outcome
        is TaskTargetResolutionCode.SESSION_PROJECT_MISMATCH
    )
    assert result.project_id is None
    assert result.session_id is None


def test_resolver_rejects_inactive_project_and_session(db, user, tmp_path):
    archived = _add_project(
        db,
        user,
        name="Archived",
        root_path=str(tmp_path / "archived"),
        status="archived",
    )
    active = _add_project(
        db,
        user,
        name="Active",
        root_path=str(tmp_path / "active"),
    )
    closed = _add_session(
        db,
        user,
        active,
        title="Closed",
        status="closed",
    )

    resolver = _resolver(db)
    archived_project = resolver.resolve(
        user,
        _intent(project_hint="Archived"),
    )
    closed_session = resolver.resolve(
        user,
        _intent(
            project_hint=str(active.id),
            session_hint=str(closed.id),
        ),
    )

    assert (
        archived_project.outcome
        is TaskTargetResolutionCode.PROJECT_NOT_FOUND
    )
    assert (
        closed_session.outcome
        is TaskTargetResolutionCode.SESSION_NOT_FOUND
    )
    assert archived.id != active.id


def test_resolver_rejects_other_owner_project_without_leaking_it(
    db,
    user,
    other_user,
    tmp_path,
):
    hidden_path = str(tmp_path / "other-owner-secret-project")
    other_project = _add_project(
        db,
        other_user,
        name="Other Owner Project",
        root_path=hidden_path,
    )
    resolver = _resolver(db)

    by_name = resolver.resolve(
        user,
        _intent(project_hint=other_project.name),
    )
    by_path = resolver.resolve(
        user,
        _intent(project_hint=hidden_path),
    )
    by_uuid = resolver.resolve(
        user,
        _intent(project_hint=str(other_project.id)),
    )

    assert by_name.outcome is TaskTargetResolutionCode.PROJECT_NOT_FOUND
    assert by_path.outcome is TaskTargetResolutionCode.PROJECT_NOT_FOUND
    assert by_uuid.outcome is TaskTargetResolutionCode.OWNER_MISMATCH
    for result in (by_name, by_path, by_uuid):
        assert result.project_id is None
        assert result.session_id is None
        assert hidden_path not in repr(result)
        assert other_project.name not in repr(result)
        assert str(other_project.id) not in repr(result)


def test_resolver_rejects_other_owner_session(
    db,
    user,
    other_user,
    tmp_path,
):
    project = _add_project(
        db,
        user,
        name="Owned",
        root_path=str(tmp_path / "owned"),
    )
    other_project = _add_project(
        db,
        other_user,
        name="Other",
        root_path=str(tmp_path / "other"),
    )
    other_session = _add_session(
        db,
        other_user,
        other_project,
        title="Private Session",
    )

    result = _resolver(db).resolve(
        user,
        _intent(
            project_hint=str(project.id),
            session_hint=str(other_session.id),
        ),
    )

    assert result.outcome is TaskTargetResolutionCode.OWNER_MISMATCH
    assert str(other_session.id) not in repr(result)


def test_resolver_rejects_missing_hint_and_missing_project(db, user):
    resolver = _resolver(db)

    missing_hint = resolver.resolve(user, _intent(project_hint=None))
    missing_project = resolver.resolve(
        user,
        _intent(project_hint="Does Not Exist"),
    )

    assert missing_hint.outcome is TaskTargetResolutionCode.INVALID_INTENT
    assert (
        missing_project.outcome
        is TaskTargetResolutionCode.PROJECT_NOT_FOUND
    )


class _FakeProjectService:
    def __init__(self, items):
        self._items = list(items)

    def list(
        self,
        user,
        *,
        offset,
        limit,
        name,
        project_type,
    ):
        return self._items[offset : offset + limit]


class _FakeSessionService:
    def __init__(self, items):
        self._items = list(items)

    def list(
        self,
        user,
        *,
        offset,
        limit,
        project_id,
        status,
    ):
        return [
            item
            for item in self._items
            if item.project_id == project_id and item.status == status
        ][offset : offset + limit]


def test_resolver_deduplicates_same_project_name_and_path_match(
    db,
    user,
):
    project_id = uuid4()
    session_id = uuid4()
    project = SimpleNamespace(
        id=project_id,
        name=r"D:\Same",
        root_path=r"D:\Same",
        status="active",
    )
    session = SimpleNamespace(
        id=session_id,
        project_id=project_id,
        title="Main",
        status="active",
    )
    resolver = _resolver(
        db,
        project_service=_FakeProjectService([project]),
        session_service=_FakeSessionService([session]),
    )

    result = resolver.resolve(
        user,
        _intent(project_hint=r"D:\Same"),
    )

    assert result.outcome is TaskTargetResolutionCode.RESOLVED
    assert result.project_id == project_id
    assert result.session_id == session_id


@pytest.mark.parametrize(
    ("projects", "hint"),
    [
        (
            [
                SimpleNamespace(
                    id=uuid4(),
                    name="Duplicate",
                    root_path=r"D:\One",
                    status="active",
                ),
                SimpleNamespace(
                    id=uuid4(),
                    name="Duplicate",
                    root_path=r"D:\Two",
                    status="active",
                ),
            ],
            "Duplicate",
        ),
        (
            [
                SimpleNamespace(
                    id=uuid4(),
                    name="One",
                    root_path=r"D:\Shared",
                    status="active",
                ),
                SimpleNamespace(
                    id=uuid4(),
                    name="Two",
                    root_path=r"D:\Shared",
                    status="active",
                ),
            ],
            r"D:\Shared",
        ),
    ],
)
def test_resolver_rejects_ambiguous_project_matches(
    db,
    user,
    projects,
    hint,
):
    resolver = _resolver(
        db,
        project_service=_FakeProjectService(projects),
    )

    result = resolver.resolve(user, _intent(project_hint=hint))

    assert result.outcome is TaskTargetResolutionCode.PROJECT_AMBIGUOUS
    assert result.project_id is None
    assert result.session_id is None
