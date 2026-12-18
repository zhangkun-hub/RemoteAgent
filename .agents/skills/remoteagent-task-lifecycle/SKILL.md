---
name: remoteagent-task-lifecycle
description: Guide safe changes to RemoteAgent Task creation, approval, state transitions, scheduling, Worker execution, TaskEvent history, execution identity, recovery, and project execution locks. Use when changing or debugging TaskService, ApprovalService, TaskStateMachine, Scheduler, Worker, or Supervisor behavior.
---

# RemoteAgent Task Lifecycle

Use this workflow for development changes in the RemoteAgent source repository.
It explains where to verify behavior; it does not authorize Task changes,
replays, database edits, cleanup, or process control.

## Establish current behavior

Read current code before relying on this or older documents:

- [Core Services](../../../docs/architecture/04_Core_Services.md)
- [Worker and Execution](../../../docs/architecture/05_Worker_and_Execution.md)
- [Security Design](../../../docs/06_Security_Design.md)
- `backend/storage/models/task.py`, `approval.py`, `task_event.py`, and `worker.py`
- `backend/services/task_service.py`, `approval_service.py`, and
  `task_state_machine.py`
- `backend/workers/scheduler.py` and `worker.py`
- `backend/process/supervisor.py` and `supervisor_service.py`

Some architecture sections describe earlier stages. `ALLOWED_TRANSITIONS`,
policy runtime checks, services, and their tests are authoritative for current
state names and legal transitions. Do not add a guessed status such as
`manual_review`; manual-review behavior is represented by existing events and
recovery rules unless source proves otherwise.

## Hold these lifecycle invariants

- Authentication and owner filtering happen before a Task operation. A Task is
  not made cross-user accessible through an admin role.
- Task creation, PolicyDecision, initial TaskEvents, and any required Approval
  are one database transaction. A persistence failure rolls all of them back.
- TaskService is the trusted creation boundary. New Tasks require a server-made
  Decision; uncertainty and unsupported approval scopes fail closed.
- The Decision is an immutable creation snapshot. Approval, rejection,
  cancellation, execution failure, or recovery must not recompute it.
- Approval status and Task status are separate. Rejection keeps the current
  project contract where Approval becomes rejected and Task enters its
  cancellation path.
- Approval cannot queue a Task unless the persisted Decision and matching
  Approval evidence allow it. State-machine entry to queued has an independent
  guard.
- Scheduler claims only eligible queued work. It serializes writes, respects the
  project execution constraint, verifies policy and runtime evidence, and keeps
  state/event/Worker assignment atomic.
- Policy-invalid or runtime-mismatched work stays blocked with an auditable
  event. It must not be silently reclassified, deleted, or repeatedly spammed.
- Worker is a long-lived queue consumer. Completing one Task does not imply the
  Worker process should exit.
- Worker and Supervisor never automatically replay a Prompt after crash,
  restart, database retry, or ambiguous process state.
- `PendingFinalization` may retry database finalization, but must not invoke the
  Adapter again.
- A running execution is released only with the required durable stop
  confirmation for its execution identity. IPC failure, unknown Job state, or
  missing stop evidence retains ownership and the project constraint.
- `TaskEvent` sequence allocation and terminal transitions are idempotent under
  races. Do not make tests pass by rewriting state or deleting audit evidence.

## Trace before changing

For any lifecycle change:

1. Inspect the current state mapping and terminal-state set.
2. Find every Task creation path, including internal trusted operations.
3. Find Approval APIs and every service that changes Task state.
4. Trace Scheduler eligibility, write reservation, claim, and Worker assignment.
5. Trace project serialization and all conditions that release it.
6. Trace Adapter execution entry and the actual runtime Profile used.
7. Trace cancellation, timeout, failure, interruption, and stop confirmation.
8. Trace Worker recovery and pending-finalization retry paths.
9. Check TaskEvent ordering, redaction, event idempotency, and transaction scope.
10. Add focused service tests and an integration or cross-process test when the
    change affects claiming, ownership, or process control.

Useful focused tests:

- `tests/test_tasks_approvals.py`
- `tests/test_policy_integration.py`
- `tests/test_worker_runtime.py`
- `tests/test_worker_recovery.py`
- `tests/test_validation_lifecycle.py`

## Keep the design minimal

- Reuse the existing state machine, policy runtime validator, transaction helper,
  Scheduler, Worker, and Supervisor protocols.
- Put invariants in the shared enforcement point, not only in one route.
- Do not add an arbitrary `approval_required` flag or caller-supplied capability
  to bypass policy.
- Do not recover a Task by deleting blocked events, approvals, execution
  records, or failure events.
- Do not change Worker/Supervisor behavior merely to simplify a test.
- Do not change database schema unless the lifecycle change genuinely requires
  it and migration safety is covered separately.

For cross-module work, summarize the smallest proposed change, affected
transitions, transaction boundaries, and verification before editing.

## Completion checks

- Run targeted state, approval, policy, scheduler, Worker, and recovery tests
  selected from the changed path.
- Run full `tests` when state transitions, transaction order, claim ownership,
  process launch, or recovery changed.
- Run `python -m compileall backend` and `git diff --check`.
- Explain any remaining race, manual-review, blocked-task, or recovery boundary;
  do not describe a guarded failure as automatic recovery.
