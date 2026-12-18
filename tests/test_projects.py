from pathlib import Path

import pytest

from backend.services.errors import DomainError
from backend.services.project_service import ProjectService
from backend.storage.models import Project


def test_register_existing_project_without_moving_it(db, user, settings, project_roots):
    _allow, existing, _managed = project_roots
    marker = existing / "keep.txt"
    marker.write_text("untouched", encoding="utf-8")
    item = ProjectService(db, settings).create(user, name="Research", project_type="existing", root_path=str(existing), description=None)
    assert item.project_type == "mapped"
    assert marker.read_text(encoding="utf-8") == "untouched"


@pytest.mark.parametrize("bad_path", ["missing", "file"])
def test_existing_path_must_be_an_allowed_directory(db, user, settings, project_roots, bad_path):
    allow, _existing, _managed = project_roots
    candidate = allow / bad_path
    if bad_path == "file":
        candidate.write_text("x", encoding="utf-8")
    with pytest.raises(DomainError):
        ProjectService(db, settings).create(user, name="Invalid", project_type="mapped", root_path=str(candidate), description=None)


def test_reject_project_outside_allowlist(db, user, settings, tmp_path):
    outside = tmp_path / "outside"
    outside.mkdir()
    with pytest.raises(DomainError) as error:
        ProjectService(db, settings).create(user, name="Outside", project_type="mapped", root_path=str(outside), description=None)
    assert error.value.status_code == 403


def test_symlink_to_outside_allowlist_is_rejected(db, user, settings, project_roots, tmp_path):
    allow, _existing, _managed = project_roots
    outside = tmp_path / "outside-link-target"
    outside.mkdir()
    link = allow / "external-link"
    try:
        link.symlink_to(outside, target_is_directory=True)
    except OSError as exc:
        pytest.skip(f"Windows symlink creation is unavailable: {exc}")
    with pytest.raises(DomainError) as error:
        ProjectService(db, settings).create(
            user,
            name="SymlinkEscape",
            project_type="mapped",
            root_path=str(link),
            description=None,
        )
    assert error.value.status_code == 403


def test_managed_project_cannot_escape_through_directory_symlink(db, user, settings, project_roots, tmp_path):
    _allow, _existing, managed = project_roots
    outside = tmp_path / "managed-link-target"
    outside.mkdir()
    link = managed / "escape"
    try:
        link.symlink_to(outside, target_is_directory=True)
    except OSError as exc:
        pytest.skip(f"Windows symlink creation is unavailable: {exc}")
    with pytest.raises(DomainError):
        ProjectService(db, settings).create(
            user,
            name="escape",
            project_type="managed",
            root_path=None,
            description=None,
        )
    assert outside.is_dir()


@pytest.mark.parametrize("name", ["../escape", "bad/name", "CON", "trailing.", "has space "])
def test_managed_project_rejects_invalid_names(db, user, settings, name):
    with pytest.raises(DomainError):
        ProjectService(db, settings).create(user, name=name, project_type="managed", root_path=None, description=None)


def test_create_managed_project_and_refuse_existing_directory(db, user, settings, project_roots):
    _allow, _existing, managed = project_roots
    service = ProjectService(db, settings)
    item = service.create(user, name="paper-notes", project_type="managed", root_path=None, description="Notes")
    assert Path(item.root_path).is_dir()
    with pytest.raises(DomainError) as error:
        service.create(user, name="paper-notes", project_type="managed", root_path=None, description=None)
    assert error.value.status_code == 409
    assert (managed / "paper-notes").is_dir()


def test_database_flush_failure_cleans_only_new_empty_directory(db, user, settings, project_roots, monkeypatch):
    _allow, _existing, managed = project_roots
    original_flush = db.flush

    def fail_flush(*_args, **_kwargs):
        raise RuntimeError("simulated database failure")

    monkeypatch.setattr(db, "flush", fail_flush)
    with pytest.raises(RuntimeError):
        ProjectService(db, settings).create(user, name="rollback-dir", project_type="managed", root_path=None, description=None)
    monkeypatch.setattr(db, "flush", original_flush)
    assert not (managed / "rollback-dir").exists()


def test_list_patch_and_soft_deactivate(db, user, settings, project):
    service = ProjectService(db, settings)
    item = service.patch(
        user,
        project.id,
        changes={"name": "Renamed", "description": "changed"},
    )
    assert item.name == "Renamed"
    assert service.list(user, offset=0, limit=10, name="name", project_type="existing") == [item]
    assert service.deactivate(user, item.id).status == "archived"
    assert service.get(user, item.id).status == "archived"
