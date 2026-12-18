---
name: remoteagent-testing
description: Select, add, run, and diagnose RemoteAgent tests across services, APIs, SQLite/Alembic migrations, policy and Task lifecycle, Scheduler/Worker, and Windows Supervisor processes. Use for feature work, bug fixes, security changes, migration validation, regression testing, or test-failure investigation.
---

# RemoteAgent Testing

This workflow is for maintaining the RemoteAgent source repository. Tests must
use isolated databases, roots, identities, and processes. A Skill or test helper
does not grant permission to touch a formal database, user files, credentials,
or real Provider APIs.

## Start from the current suite

- Read `tests/conftest.py` and the target test file before adding helpers.
- Check `git status --short`; preserve unrelated uncommitted work.
- Use the repository Conda interpreter, for example
  `.conda\python.exe -m pytest ...`.
- Select tests by the changed path first, then widen according to risk.
- Do not hardcode a historical passed/skip count in a Skill or test. Report the
  actual current output.

## Keep test layers honest

Name the layer being tested and report it accurately:

1. **Unit** — pure functions and rule tables, such as
   `tests/test_policy_engine.py` and password helpers.
2. **Service integration** — real SQLAlchemy sessions and service transactions,
   such as `test_tasks_approvals.py` and parts of `test_policy_integration.py`.
3. **API integration** — FastAPI dependencies, real schemas, AuthSession or
   explicit test overrides where appropriate, CSRF, RBAC, and owner isolation.
4. **Scheduler/Worker integration** — real database claim and state transitions
   with MockAdapter or an explicit test Adapter.
5. **Cross-process** — real Windows Worker/Supervisor and Named Pipe/Job Object
   tests in `test_worker_runtime.py`.
6. **External Provider E2E** — actual Codex/DeepSeek/OpenAI process and API.
   This is separate and must not run by default.

A MockAdapter result is not a real Codex Provider E2E result. A FakeSupervisor
test is not proof that Windows Job Objects or Named Pipes work. A real
Supervisor test using MockAdapter is still not a Provider E2E test.

## Use the project's isolation patterns

- In-memory `StaticPool` SQLite is suitable for single-process service/API tests.
- File-backed temporary SQLite is used for threading, Scheduler races, and
  independent-process tests.
- Enable `PRAGMA foreign_keys=ON` and the project busy timeout on test engines.
- Use `tmp_path` or another newly created temporary root for mapped or managed
  projects. Never point tests at a real project directory.
- Tests that verify authentication should use the real login/AuthSession path
  where practical. Do not override the auth dependency in dedicated auth/security
  tests; business tests may use an explicit fixture when authentication itself
  is not under test.
- Policy tests must preserve the distinction between trusted internal Mock tasks
  and public Generic Agent tasks. Do not fabricate `PolicyDecision` rows to make
  an invalid production path appear valid.
- Migration tests must inspect a separate temporary SQLite database through
  Alembic, including relevant upgrade/downgrade/re-upgrade and metadata checks.
  Never migrate `data/remote_agent.db`.
- Cross-process tests may terminate only the Worker/Supervisor/child process
  identities they created and tracked.

## Select verification by change

- Pure rules or validation: focused unit tests.
- API/schema/auth/RBAC/CSRF: related API and security tests.
- Task/Approval/Policy persistence: service integration plus transaction rollback,
  StateMachine, Scheduler, and affected existing API tests.
- Scheduler/Worker lifecycle: race/ownership tests, cancellation/timeout,
  recovery, stop-confirmation, and independent-process tests as applicable.
- SQLite model/migration change: temporary-database migration test plus affected
  service/API tests.
- Security boundary, state transition, transaction, or cross-process change:
  run the complete suite.

Common checks:

```powershell
.conda\python.exe -m pytest tests\<focused-test>.py
.conda\python.exe -m compileall backend
git diff --check
.conda\python.exe -m pytest tests
```

Run full tests when scope or uncertainty warrants it. Do not claim them if they
were not run.

## Protect external and user resources

By default, tests must not:

- call DeepSeek, OpenAI, or another real Provider;
- use production credentials or Windows Credential Manager;
- mutate a mapped user project;
- write the formal database;
- delete user data or unrelated processes;
- weaken approval, policy validation, CSRF, RBAC, or owner checks.

A real Provider test is an explicitly authorized external API test. State the
cost/data boundary, use a disposable project, and do not present it as a normal
offline regression test.

## Diagnose failures before changing tests

- Explain the failing behavior in plain language.
- Reproduce the smallest failing path and inspect actual assertions.
- Distinguish product defects, test isolation problems, platform permissions
  such as Windows symlink creation, and unavailable real external services.
- Never delete assertions, broaden skip/xfail, replace integration coverage
  with mocks, or change unrelated tests merely to get green output.
- Record any new skip reason. Existing platform skips must remain visible and
  must not be converted into unconditional skips.
- Include exact passed/failed/skipped counts only from the command that ran.

Useful anchors: `tests/conftest.py`, `test_policy_integration.py`,
`test_worker_runtime.py`, `test_worker_recovery.py`,
`test_validation_lifecycle.py`, and `test_worker_schema_migration.py`.
