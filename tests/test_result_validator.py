import hashlib

import pytest

from backend.services.result_validator import ResultValidator, ValidationError, ValidationReport


validator = ResultValidator()


def spec(rules):
    return {"version": 1, "mode": "all", "rules": rules}


def contains(rule_id, value, **opts):
    return {"id": rule_id, "type": "contains", "value": value, **opts}


def not_contains(rule_id, value, **opts):
    return {"id": rule_id, "type": "not_contains", "value": value, **opts}


def equals(rule_id, value, **opts):
    return {"id": rule_id, "type": "equals", "value": value, **opts}


# --- text rules ---


def test_contains_passes():
    report = validator.validate(spec([contains("a", "RA-2026-001")]), final_answer="id=RA-2026-001")
    assert report.status == "passed"


def test_contains_fails():
    report = validator.validate(spec([contains("a", "RA-2026-001")]), final_answer="nothing here")
    assert report.status == "failed"
    assert report.rule_results[0].reason == "required text not found"


def test_not_contains_passes():
    report = validator.validate(spec([not_contains("a", "secret")]), final_answer="ok")
    assert report.status == "passed"


def test_not_contains_fails():
    report = validator.validate(spec([not_contains("a", "secret")]), final_answer="a secret value")
    assert report.status == "failed"


def test_equals_passes():
    report = validator.validate(spec([equals("a", "42")]), final_answer="42")
    assert report.status == "passed"


def test_equals_fails():
    report = validator.validate(spec([equals("a", "42")]), final_answer="43")
    assert report.status == "failed"


def test_case_sensitive_default():
    report = validator.validate(spec([contains("a", "ABC")]), final_answer="abc")
    assert report.status == "failed"


def test_case_insensitive():
    report = validator.validate(
        spec([contains("a", "ABC", case_sensitive=False)]), final_answer="abc"
    )
    assert report.status == "passed"


def test_normalize_whitespace_enabled():
    report = validator.validate(
        spec([equals("a", "Probe ID: RA-2026-001", normalize_whitespace=True)]),
        final_answer="Probe   ID:\nRA-2026-001\t",
    )
    assert report.status == "passed"


def test_normalize_whitespace_disabled():
    report = validator.validate(
        spec([equals("a", "a b")]), final_answer="a   b"
    )
    assert report.status == "failed"


def test_empty_rule_value_is_error():
    report = validator.validate(spec([contains("a", "")]), final_answer="x")
    assert report.status == "error"


def test_non_string_answer_is_error():
    report = validator.validate(spec([contains("a", "x")]), final_answer=42)  # type: ignore[arg-type]
    assert report.status == "error"


# --- JSON rule ---


def json_rule(rule_id, **opts):
    return {"id": rule_id, "type": "json", **opts}


def test_json_passes():
    report = validator.validate(
        spec(
            [
                json_rule(
                    "j",
                    required_fields=["probe_id", "probe_value"],
                    expected_values={"probe_id": "RA-2026-001", "probe_value": 42},
                    allow_extra_fields=False,
                )
            ]
        ),
        final_answer='{"probe_id": "RA-2026-001", "probe_value": 42}',
    )
    assert report.status == "passed"


def test_json_parse_failure():
    report = validator.validate(spec([json_rule("j")]), final_answer="not json")
    assert report.status == "failed"
    assert "JSON parse failed" in report.rule_results[0].reason


def test_json_missing_required_field():
    report = validator.validate(
        spec([json_rule("j", required_fields=["probe_id"])]),
        final_answer='{"probe_value": 42}',
    )
    assert report.status == "failed"
    assert "missing required fields" in report.rule_results[0].reason


def test_json_expected_value_mismatch():
    report = validator.validate(
        spec([json_rule("j", expected_values={"probe_value": 42})]),
        final_answer='{"probe_value": 43}',
    )
    assert report.status == "failed"


def test_json_expected_type_mismatch():
    report = validator.validate(
        spec([json_rule("j", expected_values={"probe_value": 42})]),
        final_answer='{"probe_value": "42"}',
    )
    assert report.status == "failed"


def test_json_bool_and_int_are_distinct():
    report = validator.validate(
        spec([json_rule("j", expected_values={"flag": True})]),
        final_answer='{"flag": 1}',
    )
    assert report.status == "failed"


def test_json_extra_field_forbidden():
    report = validator.validate(
        spec([json_rule("j", required_fields=["a"], allow_extra_fields=False)]),
        final_answer='{"a": 1, "b": 2}',
    )
    assert report.status == "failed"
    assert "unexpected fields" in report.rule_results[0].reason


def test_json_extra_field_allowed():
    report = validator.validate(
        spec([json_rule("j", required_fields=["a"], allow_extra_fields=True)]),
        final_answer='{"a": 1, "b": 2}',
    )
    assert report.status == "passed"


def test_json_top_level_not_object():
    report = validator.validate(spec([json_rule("j")]), final_answer="[1, 2]")
    assert report.status == "failed"


def test_json_duplicate_top_level_key_rejected():
    report = validator.validate(spec([json_rule("j")]), final_answer='{"a": 1, "a": 2}')
    assert report.status == "failed"
    assert "duplicate" in report.rule_results[0].reason


def test_json_duplicate_nested_key_rejected():
    report = validator.validate(spec([json_rule("j")]), final_answer='{"a": {"b": 1, "b": 2}}')
    assert report.status == "failed"
    assert "duplicate" in report.rule_results[0].reason


@pytest.mark.parametrize("constant", ["NaN", "Infinity", "-Infinity"])
def test_json_nonstandard_constant_rejected(constant):
    report = validator.validate(
        spec([json_rule("j", expected_values={"v": 0})]),
        final_answer='{"v": ' + constant + "}",
    )
    assert report.status == "failed"
    assert "non-standard" in report.rule_results[0].reason


def test_json_too_deep_rejected():
    deep = '{"a":' * 100 + "0" + "}" * 100
    report = validator.validate(spec([json_rule("j")]), final_answer=deep)
    assert report.status == "failed"
    assert "nesting" in report.rule_results[0].reason


def test_json_too_long_rejected(monkeypatch):
    import backend.services.result_validator as module

    monkeypatch.setattr(module, "MAX_JSON_INPUT_CHARS", 5)
    report = validator.validate(spec([json_rule("j")]), final_answer='{"a": 1}')
    assert report.status == "failed"
    assert "maximum length" in report.rule_results[0].reason


# --- ValidationSpec validation ---


def test_unsupported_version():
    report = validator.validate({"version": 2, "mode": "all", "rules": [contains("a", "x")]}, final_answer="x")
    assert report.status == "error"


def test_unsupported_mode():
    report = validator.validate({"version": 1, "mode": "any", "rules": [contains("a", "x")]}, final_answer="x")
    assert report.status == "error"


def test_empty_rules():
    report = validator.validate({"version": 1, "mode": "all", "rules": []}, final_answer="x")
    assert report.status == "error"


def test_duplicate_rule_id():
    report = validator.validate(
        spec([contains("a", "x"), contains("a", "y")]), final_answer="x"
    )
    assert report.status == "error"


def test_regex_is_rejected():
    report = validator.validate(
        spec([{"id": "r", "type": "regex", "value": "a+"}]), final_answer="a"
    )
    assert report.status == "error"
    assert "regex" in report.reason


def test_unknown_rule_type_is_error():
    report = validator.validate(
        spec([{"id": "u", "type": "shell", "value": "echo"}]), final_answer="x"
    )
    assert report.status == "error"


def test_too_many_rules():
    rules = [contains(f"r{i}", "x") for i in range(21)]
    report = validator.validate(spec(rules), final_answer="x")
    assert report.status == "error"


def test_value_too_long():
    report = validator.validate(spec([contains("a", "x" * 10_001)]), final_answer="x")
    assert report.status == "error"


# --- ValidationReport ---


def test_multi_rule_all_pass():
    report = validator.validate(
        spec([contains("a", "A"), contains("b", "B")]), final_answer="A B"
    )
    assert report.status == "passed"
    assert len(report.rule_results) == 2


def test_partial_rule_failure():
    report = validator.validate(
        spec([contains("a", "A"), contains("b", "missing")]), final_answer="A"
    )
    assert report.status == "failed"
    assert [r.status for r in report.rule_results] == ["passed", "failed"]


def test_missing_answer_fails_closed():
    report = validator.validate(spec([contains("a", "x")]), final_answer=None)
    assert report.status == "failed"


def test_truncated_answer_fails_closed():
    report = validator.validate(
        spec([contains("a", "x")]), final_answer="x", final_answer_truncated=True
    )
    assert report.status == "failed"


def test_answer_digest_is_sha256():
    answer = "Probe ID: RA-2026-001"
    report = validator.validate(spec([contains("a", "RA")]), final_answer=answer)
    expected = "sha256:" + hashlib.sha256(answer.encode("utf-8")).hexdigest()
    assert report.answer_digest == expected


def test_report_does_not_embed_full_answer():
    answer = "Probe ID: RA-2026-001"
    report = validator.validate(spec([contains("a", "RA")]), final_answer=answer)
    payload = report.to_dict()
    assert answer not in str(payload)


def test_not_requested_report():
    report = ValidationReport.not_requested()
    assert report.status == "not_requested"
    assert report.rule_results == []


def test_validate_spec_normalizes_and_adds_version():
    normalized = validator.validate_spec(
        {"version": 1, "mode": "all", "rules": [{"id": "a", "type": "contains", "value": "x"}]}
    )
    assert normalized["validator_version"] == "r5-1"
    assert normalized["rules"][0]["case_sensitive"] is True
    assert normalized["rules"][0]["normalize_whitespace"] is False


def test_validate_spec_raises_on_invalid():
    with pytest.raises(ValidationError):
        validator.validate_spec({"version": 2, "mode": "all", "rules": [{"id": "a", "type": "contains", "value": "x"}]})


def test_validate_spec_size_limit(monkeypatch):
    import backend.services.result_validator as module

    monkeypatch.setattr(module, "MAX_SPEC_BYTES", 32)
    with pytest.raises(ValidationError):
        validator.validate_spec(
            {"version": 1, "mode": "all", "rules": [{"id": "a", "type": "contains", "value": "x"}]}
        )
