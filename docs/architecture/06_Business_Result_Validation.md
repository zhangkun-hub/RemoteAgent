# Business Result Validation (R5-2)

## 1. Overview

RemoteAgent distinguishes **Execution Success** from **Business Success**:

- Execution Success means the Agent CLI finished cleanly (`turn.completed`, exit
  code 0, no error events, and the Supervisor confirmed the process tree
  stopped).
- Business Success means the user's explicit acceptance criteria were satisfied
  by the final answer.

Business validation is optional and provider-independent. A task without
explicit validation keeps the legacy behavior.

## 2. Providing validation on task creation

`POST /api/tasks` accepts an optional `validation` object:

```json
{
  "version": 1,
  "mode": "all",
  "rules": [
    {"id": "probe_id", "type": "contains", "value": "RA-2026-001"},
    {"id": "probe_value", "type": "contains", "value": "42"}
  ]
}
```

- `version` must be `1`.
- `mode` must be `all`.
- Every rule must have a unique, non-empty `id`.
- The spec is validated and normalized before the Task is created; an invalid
  spec is rejected with HTTP 422 and no Task is written.

### Supported text rules

- `contains`: the final answer must contain the value.
- `not_contains`: the final answer must not contain the value.
- `equals`: the normalized final answer must equal the value.

Optional text-rule fields:

- `case_sensitive` (default `true`)
- `normalize_whitespace` (default `false`)

### Supported JSON rule

```json
{
  "id": "json_result",
  "type": "json",
  "required_fields": ["probe_id", "probe_value"],
  "expected_values": {"probe_id": "RA-2026-001", "probe_value": 42},
  "allow_extra_fields": false
}
```

The JSON rule requires a top-level JSON object. Duplicate object keys, `NaN`,
`Infinity`, and `-Infinity` are rejected. Nested depth, input length, rule
count, and rule value length are bounded.

### Supported file rules

```json
{"id": "report_exists", "type": "file_exists", "path": "output/report.txt"}
```

- `file_exists` passes when the path is an existing regular file inside the
  Task's Project Root.
- `path` must be a relative path inside the Project Root. Absolute paths,
  drive-relative paths, UNC/device paths, `..`, alternate data streams,
  reserved device names, trailing dots/spaces, and empty components are
  rejected at Task creation time.
- Project Root ancestors, intermediate components, and the final target are
  checked for symbolic links, junctions, and other reparse points. The opened
  file is verified by handle against the Project Root, so a file whose final
  path is outside the Project Root is never reported as existing.

### Not supported

- `regex` is explicitly rejected in this version.
- `file_absent` is temporarily rejected because its path-safety semantics
  cannot be guaranteed against concurrent directory replacement.
- Reading file contents, glob matching, and arbitrary command execution are
  not supported.

## 3. Validation lifecycle

```text
POST /api/tasks
  -> task.validation_spec (TaskEvent)
Worker claims task
  -> Adapter.execute()
  -> Supervisor stop confirmation
  -> ResultValidator
  -> task.execution_result (TaskEvent)
  -> task.validation_report (TaskEvent, only when validation ran)
  -> Task terminal state + Worker ownership release (single transaction)
```

`ResultValidator` is pure in-memory work for text and JSON rules. File rules
receive a confined `FileSystemContext` from the Worker; the validator itself
has no database, process, or network access and never invokes an LLM.

## 4. Persisted events

### `task.validation_spec`

Stored in the same transaction as Task creation. `metadata` contains the
normalized spec including `validator_version`.

### `task.execution_result`

`metadata` contains:

```json
{
  "execution_id": "...",
  "job_id": "...",
  "exit_code": 0,
  "succeeded": true,
  "final_answer_truncated": false,
  "final_answer_digest": "sha256:<hex>"
}
```

The complete final answer is never persisted; only a SHA-256 digest is stored.

### `task.validation_report`

`metadata` contains:

```json
{
  "execution_id": "...",
  "job_id": "...",
  "validator_version": "r5-1",
  "validation_status": "passed",
  "answer_digest": "sha256:<hex>",
  "rule_results": [{"id": "probe_id", "status": "passed", "reason": null}],
  "error_code": null
}
```

## 5. Status mapping

| Validation outcome | Task terminal state |
|---|---|
| `passed` | `succeeded` |
| `failed` | `failed` |
| `error` | `failed` |
| no validation requested | legacy behavior, no `validation_report` event |

`error_code` values: `spec_invalid` for an invalid persisted spec,
`validator_error` for an unexpected validator failure, and `file_error` for a
file-rule safety or infrastructure error.

## 6. Querying results

Use the existing events endpoint:

```text
GET /api/tasks/{task_id}/events?after_sequence=0&limit=200
```

The response is restricted to the Task owner. `metadata_json` contains the
structured validation data; the complete final answer is never returned.

## 7. Failure behavior

- A validation failure does not replay the Prompt.
- The project lock is only released after the Supervisor confirms the process
  tree stopped and the final transaction commits.
- If finalization cannot be committed, the current Worker retains the original
  `AdapterResult` and `ValidationReport` in memory and retries the final
  database transaction. A transient database failure is not reported as a
  business validation failure.

## 8. Current limitations

- The complete `final_answer` is not persisted and cannot be recovered after
  the Worker process exits.
- `regex`, file content validation, and command validation are not implemented.
- `file_exists` rejects any object whose final handle path is outside the
  Project Root and never reads file contents. Under an adversarial concurrent
  directory mutation it may still open and query metadata for a project-external
  object before rejecting it; this residual metadata-level access is not yet
  eliminated.
- The Claude Code Adapter is not yet implemented; validation is independent of
  any specific Agent Adapter.
