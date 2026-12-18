"""Deterministic, provider-independent business result validation.

The validator has no access to the filesystem, database, processes, or the
network.  It only checks a caller-supplied final answer against an explicit,
versioned :class:`ValidationSpec`.  It never calls an LLM, never executes shell
commands, and never reads project files.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from typing import Any

from backend.services.project_file_access import FileSystemAccessError, validate_relative_path

VALIDATOR_VERSION = "r5-1"

MAX_RULES = 20
MAX_RULE_ID_LEN = 128
MAX_VALUE_LEN = 10_000
MAX_SPEC_BYTES = 64 * 1024
MAX_JSON_INPUT_CHARS = 200_000
MAX_JSON_DEPTH = 64

_SPEC_KEYS = {"version", "mode", "rules"}
_TEXT_RULE_TYPES = {"contains", "not_contains", "equals"}
_TEXT_RULE_KEYS = {"id", "type", "value", "case_sensitive", "normalize_whitespace"}
_JSON_RULE_KEYS = {"id", "type", "required_fields", "expected_values", "allow_extra_fields"}
_FILE_RULE_KEYS = {"id", "type", "path"}


class ValidationError(ValueError):
    """The supplied ValidationSpec is structurally invalid."""


@dataclass(frozen=True)
class RuleResult:
    id: str
    status: str  # passed | failed | error
    reason: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {"id": self.id, "status": self.status, "reason": self.reason}


@dataclass(frozen=True)
class ValidationReport:
    status: str  # passed | failed | error | not_requested
    validator_version: str
    rule_results: list[RuleResult]
    answer_digest: str | None = None
    reason: str | None = None
    error_code: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "validator_version": self.validator_version,
            "rule_results": [rule.to_dict() for rule in self.rule_results],
            "answer_digest": self.answer_digest,
            "reason": self.reason,
            "error_code": self.error_code,
        }

    @classmethod
    def not_requested(cls) -> "ValidationReport":
        return cls(status="not_requested", validator_version=VALIDATOR_VERSION, rule_results=[])


def _strict_equal(left: Any, right: Any) -> bool:
    """Type-strict, deterministic equality for JSON-like values."""
    if type(left) is not type(right):
        return False
    if isinstance(left, dict):
        if set(left) != set(right):
            return False
        return all(_strict_equal(left[key], right[key]) for key in left)
    if isinstance(left, list):
        return len(left) == len(right) and all(
            _strict_equal(a, b) for a, b in zip(left, right)
        )
    return left == right


def _normalize(text: str, *, case_sensitive: bool, normalize_whitespace: bool) -> str:
    if normalize_whitespace:
        # str.split()/join() collapses any run of Unicode whitespace to a single
        # space and strips leading/trailing whitespace, including newlines.
        text = " ".join(text.split())
    if not case_sensitive:
        text = text.lower()
    return text


def _reject_duplicate_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate JSON object key: {key!r}")
        result[key] = value
    return result


def _reject_constant(value: str) -> Any:
    raise ValueError(f"non-standard JSON constant: {value}")


def _max_depth(value: Any) -> int:
    depth = 0
    stack: list[tuple[Any, int]] = [(value, 0)]
    while stack:
        node, current = stack.pop()
        if isinstance(node, dict):
            depth = max(depth, current + 1)
            stack.extend((child, current + 1) for child in node.values())
        elif isinstance(node, list):
            depth = max(depth, current + 1)
            stack.extend((child, current + 1) for child in node)
    return depth


class ResultValidator:
    """Validates a final answer against a version-1 :class:`ValidationSpec`."""

    def validate_spec(self, spec: Any) -> dict[str, Any]:
        """Validate and normalize a ValidationSpec; raises :class:`ValidationError`."""
        rules = self._parse_spec(spec)
        normalized: dict[str, Any] = {
            "version": 1,
            "mode": "all",
            "rules": rules,
            "validator_version": VALIDATOR_VERSION,
        }
        serialized = json.dumps(normalized, ensure_ascii=False, sort_keys=True).encode("utf-8")
        if len(serialized) > MAX_SPEC_BYTES:
            raise ValidationError(
                f"validation spec exceeds the maximum serialized size ({MAX_SPEC_BYTES} bytes)"
            )
        return normalized

    def validate(
        self,
        spec: Any,
        *,
        final_answer: str | None,
        final_answer_truncated: bool = False,
        filesystem: Any | None = None,
    ) -> ValidationReport:
        try:
            rules = self._parse_spec(spec)
        except ValidationError as exc:
            return ValidationReport(
                status="error",
                validator_version=VALIDATOR_VERSION,
                rule_results=[],
                reason=str(exc),
                error_code="spec_invalid",
            )

        if final_answer is None:
            return ValidationReport(
                status="failed",
                validator_version=VALIDATOR_VERSION,
                rule_results=[],
                reason="final answer is missing",
            )
        if not isinstance(final_answer, str):
            return ValidationReport(
                status="error",
                validator_version=VALIDATOR_VERSION,
                rule_results=[],
                reason="final answer must be a string",
            )
        if final_answer_truncated:
            return ValidationReport(
                status="failed",
                validator_version=VALIDATOR_VERSION,
                rule_results=[],
                reason="final answer was truncated",
            )

        digest = hashlib.sha256(final_answer.encode("utf-8")).hexdigest()
        rule_results = [
            self._eval_rule(rule, final_answer, filesystem=filesystem) for rule in rules
        ]
        if any(rule.status == "error" for rule in rule_results):
            overall = "error"
            error_code = "file_error"
        elif all(rule.status == "passed" for rule in rule_results):
            overall = "passed"
            error_code = None
        else:
            overall = "failed"
            error_code = None
        return ValidationReport(
            status=overall,
            validator_version=VALIDATOR_VERSION,
            rule_results=rule_results,
            answer_digest=f"sha256:{digest}",
            error_code=error_code,
        )

    @staticmethod
    def _parse_spec(spec: Any) -> list[dict[str, Any]]:
        if not isinstance(spec, dict):
            raise ValidationError("validation spec must be a JSON object")
        # ``validator_version`` is internal metadata added by validate_spec()
        # and persisted in task.validation_spec.  It is tolerated so a persisted
        # spec can be re-validated without becoming "unknown".
        unknown = set(spec) - _SPEC_KEYS - {"validator_version"}
        if unknown:
            raise ValidationError(f"unknown spec keys: {sorted(unknown)}")
        if spec.get("version") != 1:
            raise ValidationError("unsupported validation spec version")
        if spec.get("mode") != "all":
            raise ValidationError("unsupported validation mode")
        rules = spec.get("rules")
        if not isinstance(rules, list) or not rules:
            raise ValidationError("validation spec must contain a non-empty rules list")
        if len(rules) > MAX_RULES:
            raise ValidationError(f"too many validation rules (max {MAX_RULES})")

        parsed: list[dict[str, Any]] = []
        seen_ids: set[str] = set()
        for rule in rules:
            if not isinstance(rule, dict):
                raise ValidationError("each validation rule must be a JSON object")
            rule_id = rule.get("id")
            if not isinstance(rule_id, str) or not rule_id:
                raise ValidationError("rule id must be a non-empty string")
            if len(rule_id) > MAX_RULE_ID_LEN:
                raise ValidationError(f"rule id is too long (max {MAX_RULE_ID_LEN})")
            if rule_id in seen_ids:
                raise ValidationError(f"duplicate rule id: {rule_id!r}")
            seen_ids.add(rule_id)

            rule_type = rule.get("type")
            if not isinstance(rule_type, str):
                raise ValidationError("rule type must be a string")
            if rule_type in _TEXT_RULE_TYPES:
                parsed.append(ResultValidator._parse_text_rule(rule, rule_type))
            elif rule_type == "json":
                parsed.append(ResultValidator._parse_json_rule(rule))
            elif rule_type == "file_exists":
                parsed.append(ResultValidator._parse_file_rule(rule, rule_type))
            elif rule_type == "file_absent":
                raise ValidationError(
                    "rule type 'file_absent' is not supported because its path-safety "
                    "semantics cannot be guaranteed against concurrent directory replacement"
                )
            elif rule_type == "regex":
                raise ValidationError(
                    "rule type 'regex' is not supported in this validator version"
                )
            else:
                raise ValidationError(f"unsupported rule type: {rule_type!r}")
        return parsed

    @staticmethod
    def _parse_text_rule(rule: dict[str, Any], rule_type: str) -> dict[str, Any]:
        unknown = set(rule) - _TEXT_RULE_KEYS
        if unknown:
            raise ValidationError(f"unknown text rule keys: {sorted(unknown)}")
        value = rule.get("value")
        if not isinstance(value, str) or not value:
            raise ValidationError("text rule value must be a non-empty string")
        if len(value) > MAX_VALUE_LEN:
            raise ValidationError(f"text rule value is too long (max {MAX_VALUE_LEN})")
        case_sensitive = rule.get("case_sensitive", True)
        normalize_whitespace = rule.get("normalize_whitespace", False)
        if not isinstance(case_sensitive, bool) or not isinstance(normalize_whitespace, bool):
            raise ValidationError("case_sensitive and normalize_whitespace must be booleans")
        return {
            "id": rule["id"],
            "type": rule_type,
            "value": value,
            "case_sensitive": case_sensitive,
            "normalize_whitespace": normalize_whitespace,
        }

    @staticmethod
    def _parse_json_rule(rule: dict[str, Any]) -> dict[str, Any]:
        unknown = set(rule) - _JSON_RULE_KEYS
        if unknown:
            raise ValidationError(f"unknown json rule keys: {sorted(unknown)}")
        required_fields = rule.get("required_fields", [])
        if not isinstance(required_fields, list) or any(
            not isinstance(field, str) for field in required_fields
        ):
            raise ValidationError("required_fields must be a list of strings")
        expected_values = rule.get("expected_values", {})
        if not isinstance(expected_values, dict):
            raise ValidationError("expected_values must be a JSON object")
        allow_extra_fields = rule.get("allow_extra_fields", False)
        if not isinstance(allow_extra_fields, bool):
            raise ValidationError("allow_extra_fields must be a boolean")
        return {
            "id": rule["id"],
            "type": "json",
            "required_fields": required_fields,
            "expected_values": expected_values,
            "allow_extra_fields": allow_extra_fields,
        }

    @staticmethod
    def _parse_file_rule(rule: dict[str, Any], rule_type: str) -> dict[str, Any]:
        unknown = set(rule) - _FILE_RULE_KEYS
        if unknown:
            raise ValidationError(f"unknown file rule keys: {sorted(unknown)}")
        path = rule.get("path")
        if not isinstance(path, str) or not path:
            raise ValidationError("file rule path must be a non-empty string")
        try:
            validate_relative_path(path)
        except ValueError as exc:
            raise ValidationError(f"invalid file path: {exc}") from exc
        return {"id": rule["id"], "type": rule_type, "path": path}

    @staticmethod
    def _eval_rule(
        rule: dict[str, Any], answer: str, *, filesystem: Any | None = None
    ) -> RuleResult:
        rule_id = rule["id"]
        rule_type = rule["type"]
        if rule_type in _TEXT_RULE_TYPES:
            return ResultValidator._eval_text_rule(rule, answer)
        if rule_type == "json":
            return ResultValidator._eval_json_rule(rule, answer)
        return ResultValidator._eval_file_rule(rule, filesystem)

    @staticmethod
    def _eval_text_rule(rule: dict[str, Any], answer: str) -> RuleResult:
        rule_id = rule["id"]
        value = rule["value"]
        case_sensitive = rule["case_sensitive"]
        normalize_whitespace = rule["normalize_whitespace"]
        haystack = _normalize(
            answer,
            case_sensitive=case_sensitive,
            normalize_whitespace=normalize_whitespace,
        )
        needle = _normalize(
            value,
            case_sensitive=case_sensitive,
            normalize_whitespace=normalize_whitespace,
        )
        rule_type = rule["type"]
        if rule_type == "contains":
            passed = needle in haystack
            reason = None if passed else "required text not found"
        elif rule_type == "not_contains":
            passed = needle not in haystack
            reason = None if passed else "forbidden text found"
        else:  # equals
            passed = haystack == needle
            reason = None if passed else "text does not equal the expected value"
        return RuleResult(id=rule_id, status="passed" if passed else "failed", reason=reason)

    @staticmethod
    def _eval_json_rule(rule: dict[str, Any], answer: str) -> RuleResult:
        rule_id = rule["id"]
        required_fields = rule["required_fields"]
        expected_values = rule["expected_values"]
        allow_extra_fields = rule["allow_extra_fields"]
        if len(answer) > MAX_JSON_INPUT_CHARS:
            return RuleResult(
                id=rule_id,
                status="failed",
                reason=f"JSON input exceeds the maximum length ({MAX_JSON_INPUT_CHARS} characters)",
            )
        try:
            parsed = json.loads(
                answer,
                object_pairs_hook=_reject_duplicate_keys,
                parse_constant=_reject_constant,
            )
        except json.JSONDecodeError as exc:
            return RuleResult(id=rule_id, status="failed", reason=f"JSON parse failed: {exc.msg}")
        except (ValueError, RecursionError) as exc:
            return RuleResult(id=rule_id, status="failed", reason=f"JSON parse failed: {exc}")
        if not isinstance(parsed, dict):
            return RuleResult(id=rule_id, status="failed", reason="top-level JSON value is not an object")
        if _max_depth(parsed) > MAX_JSON_DEPTH:
            return RuleResult(
                id=rule_id,
                status="failed",
                reason=f"JSON nesting exceeds the maximum depth ({MAX_JSON_DEPTH})",
            )

        missing = [field for field in required_fields if field not in parsed]
        if missing:
            return RuleResult(
                id=rule_id,
                status="failed",
                reason=f"missing required fields: {', '.join(missing)}",
            )
        for field, expected in expected_values.items():
            if field not in parsed:
                return RuleResult(
                    id=rule_id, status="failed", reason=f"expected field missing: {field}"
                )
            if not _strict_equal(expected, parsed[field]):
                return RuleResult(
                    id=rule_id, status="failed", reason=f"expected value mismatch for field: {field}"
                )
        if not allow_extra_fields:
            declared = set(required_fields) | set(expected_values)
            extra = [field for field in parsed if field not in declared]
            if extra:
                return RuleResult(
                    id=rule_id,
                    status="failed",
                    reason=f"unexpected fields: {', '.join(sorted(extra))}",
                )
        return RuleResult(id=rule_id, status="passed")

    @staticmethod
    def _eval_file_rule(rule: dict[str, Any], filesystem: Any | None) -> RuleResult:
        rule_id = rule["id"]
        rule_type = rule["type"]
        path = rule["path"]
        if filesystem is None:
            return RuleResult(
                id=rule_id,
                status="error",
                reason="file validation requires a filesystem context",
            )
        try:
            if rule_type == "file_exists":
                exists = filesystem.file_exists(path)
                return RuleResult(
                    id=rule_id,
                    status="passed" if exists else "failed",
                    reason=None if exists else "required file does not exist",
                )
        except FileSystemAccessError as exc:
            return RuleResult(id=rule_id, status="error", reason=str(exc))
        return RuleResult(id=rule_id, status="error", reason="unsupported file rule")
