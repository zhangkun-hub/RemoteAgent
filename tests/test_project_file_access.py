import os
import subprocess

import pytest

from backend.services.project_file_access import (
    FileSystemAccessError,
    FileSystemContext,
    validate_relative_path,
)
from backend.services.result_validator import ResultValidator, ValidationError


def spec(rules):
    return {"version": 1, "mode": "all", "rules": rules}


def test_file_exists_semantics(tmp_path):
    root = tmp_path / "project"
    root.mkdir()
    (root / "report.txt").write_text("x", encoding="utf-8")
    fs = FileSystemContext(root)
    assert fs.file_exists("report.txt") is True
    assert fs.file_exists("missing.txt") is False


def test_directory_is_not_a_file(tmp_path):
    root = tmp_path / "project"
    (root / "sub").mkdir(parents=True)
    fs = FileSystemContext(root)
    assert fs.file_exists("sub") is False


def test_file_exists_with_chinese_and_space_path(tmp_path):
    root = tmp_path / "project"
    (root / "目录").mkdir(parents=True)
    (root / "目录" / "my file.txt").write_text("x", encoding="utf-8")
    fs = FileSystemContext(root)
    assert fs.file_exists("目录/my file.txt") is True


def test_invalid_project_root(tmp_path):
    with pytest.raises(FileSystemAccessError):
        FileSystemContext(tmp_path / "missing")


@pytest.mark.parametrize(
    "path",
    [
        "../outside.txt",
        "/abs.txt",
        "\\abs.txt",
        "C:foo",
        "C:\\foo",
        "\\\\server\\share\\file",
        "\\\\?\\C:\\file",
        "\\\\.\\COM1",
        "file.txt:stream",
        "CON",
        "NUL.txt",
        "AUX",
        "COM1",
        "LPT1.txt",
        "trailing.",
        "trailing ",
        "a//b",
        "a/../b",
    ],
)
def test_static_rejects_unsafe_paths(path):
    with pytest.raises(ValueError):
        validate_relative_path(path)


def test_static_rejects_too_long_path():
    with pytest.raises(ValueError):
        validate_relative_path("a" * 2000)


def test_file_exists_with_missing_parent_is_false(tmp_path):
    root = tmp_path / "project"
    root.mkdir()
    fs = FileSystemContext(root)
    assert fs.file_exists("missing/parent/file.txt") is False


@pytest.mark.skipif(os.name != "nt", reason="junction creation requires Windows")
def test_junction_escaping_project_root_rejected(tmp_path):
    root = tmp_path / "project"
    root.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "secret.txt").write_text("secret", encoding="utf-8")
    junction = root / "link"
    subprocess.run(
        ["cmd", "/c", "mklink", "/J", str(junction), str(outside)],
        check=True,
        capture_output=True,
    )
    fs = FileSystemContext(root)
    with pytest.raises(FileSystemAccessError):
        fs.file_exists("link/secret.txt")


@pytest.mark.skipif(os.name != "nt", reason="symlink creation requires Windows")
def test_symlink_final_component_rejected(tmp_path):
    root = tmp_path / "project"
    root.mkdir()
    outside = tmp_path / "outside.txt"
    outside.write_text("secret", encoding="utf-8")
    link = root / "link.txt"
    try:
        os.symlink(outside, link)
    except (OSError, NotImplementedError):
        pytest.skip("symlink creation requires developer mode or elevation")
    fs = FileSystemContext(root)
    with pytest.raises(FileSystemAccessError):
        fs.file_exists("link.txt")


@pytest.mark.skipif(os.name != "nt", reason="junction creation requires Windows")
def test_project_root_ancestor_junction_rejected(tmp_path):
    real_parent = tmp_path / "real"
    real_parent.mkdir()
    (real_parent / "project").mkdir()
    junction = tmp_path / "link"
    subprocess.run(
        ["cmd", "/c", "mklink", "/J", str(junction), str(real_parent)],
        check=True,
        capture_output=True,
    )
    with pytest.raises(FileSystemAccessError):
        FileSystemContext(junction / "project")


def test_validator_file_rule_requires_filesystem():
    validator = ResultValidator()
    report = validator.validate(
        spec([{"id": "f", "type": "file_exists", "path": "report.txt"}]),
        final_answer="ok",
        filesystem=None,
    )
    assert report.status == "error"
    assert report.rule_results[0].status == "error"
    assert report.error_code == "file_error"


def test_validator_file_rules_with_real_context(tmp_path):
    root = tmp_path / "project"
    root.mkdir()
    (root / "report.txt").write_text("x", encoding="utf-8")
    fs = FileSystemContext(root)
    validator = ResultValidator()

    passed = validator.validate(
        spec([{"id": "f", "type": "file_exists", "path": "report.txt"}]),
        final_answer="ok",
        filesystem=fs,
    )
    assert passed.status == "passed"

    failed = validator.validate(
        spec([{"id": "f", "type": "file_exists", "path": "missing.txt"}]),
        final_answer="ok",
        filesystem=fs,
    )
    assert failed.status == "failed"
    assert failed.rule_results[0].reason == "required file does not exist"


def test_validator_spec_rejects_unsafe_file_path():
    validator = ResultValidator()
    with pytest.raises(ValidationError):
        validator.validate_spec(
            spec([{"id": "f", "type": "file_exists", "path": "../outside.txt"}])
        )


def test_validator_spec_rejects_file_absent():
    validator = ResultValidator()
    with pytest.raises(ValidationError, match="file_absent"):
        validator.validate_spec(
            spec([{"id": "f", "type": "file_absent", "path": "tmp.txt"}])
        )
