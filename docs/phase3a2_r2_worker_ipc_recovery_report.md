# 阶段 3A-2-R2：Worker / Supervisor IPC 故障修复报告

## 1. 根因与修复位置

根因（见 3A-2-R1 审计）：

1. Codex 调用成功后进程树未及时退出，Adapter 在 EOF 前一直轮询 `read_output`；
2. 一次 `read_output` 的 `WaitNamedPipeW` 命中 Named Pipe 的瞬时零实例窗口，返回 `WinError 2`；
3. Worker 捕获 `SupervisorUnavailable` 后正确保留任务所有权，但紧接着再次 `claim_next()`，因仍持有 `current_task_id` 抛 `DomainError(409)`；
4. `run_forever` 未捕获该 DomainError，Worker 进程崩溃；Supervisor 按 dead-worker 流程将任务置为 interrupted。

修复位置：

- `backend/workers/worker.py`：新增 `_has_owned_task()` 守卫 + `run_forever` 对 409 的分类处理（P0）。
- `backend/process/ipc.py`：新增 `_open_named_pipe()` 对 `WinError 2` 做有限重试（P1）。
- `backend/adapters/codex_adapter.py`：新增 `turn.completed` 之后的独立 EOF 收尾期限（P2）。
- `backend/settings.py`：新增 `supervisor_ipc_connect_retries/backoff` 与 `codex_output_eof_timeout`。

## 2. Worker 状态机修复前后行为

修复前：

- `_execute` 捕获 `SupervisorUnavailable` 后返回，任务保持 running、Worker 保留 `current_task_id`。
- `run_forever` 立即再次 `run_once` → `claim_next` → `DomainError(409)` 未捕获 → Worker 进程退出。

修复后：

- `run_once` 在领取前先 `_has_owned_task()` 查询本 worker_id + instance_id 是否仍持有任务；若持有则记录告警并返回 False（不调用 `claim_next`），`run_forever` 进入轮询等待。
- `run_forever` 额外捕获 `DomainError`：仅当 `status_code==409` 且本 Worker 确实仍持有任务时，视为“等待恢复”继续等待；其他 DomainError 仍向上抛出，不吞错。
- 恢复前不释放 `current_task_id`，也不接管其他 Worker 的任务（`claim_next` 仍校验 worker_id + instance_id + idle + `current_task_id IS NULL`）。

## 3. IPC 重试策略

- `_open_named_pipe(kernel32, name, retries=3, backoff=0.05)` 只对 `WaitNamedPipeW`/`CreateFileW` 的 `ERROR_FILE_NOT_FOUND(2)` 重试。
- 短退避避免忙循环；重试次数与退避可配置（`supervisor_ipc_connect_retries`、`supervisor_ipc_connect_backoff`）。
- 其他错误码立即失败；重试耗尽后仍抛 `SupervisorUnavailable`，不会把 Supervisor 真正死亡误判为短暂故障。
- IPC 失败路径不释放 Task 锁或 Worker 所有权。

## 4. EOF 收尾期限与 Task timeout 的关系

- `Task.timeout_seconds`：模型执行整体截止（原有逻辑）。
- `codex_output_eof_timeout`（默认 60s）：**仅在 `turn.completed` 被解析之后**开始计时的独立收尾期限，用于约束“进程树迟迟不退出、stdout/stderr 不 EOF”的情况。
- 收尾超时后先 `process_supervisor.terminate(managed)`，再抛带明确信息的 `TaskTimedOut`（“turn completed but process tree did not stop within the output drain timeout”），随后由 Worker 走既有 Job 停止确认流程，最终状态为 `timed_out`，不会被记录成普通 `failed`。

## 5. Job 停止确认与任务所有权释放的安全性

- 所有收尾超时、取消、异常路径仍复用 `Worker._confirm_execution_stopped`（`close()` → Supervisor 终止并持久化 `process.stop_confirmed`）后才进入终态。
- 没有 `process.stop_confirmed` 时不释放 `current_task_id` 与项目执行锁（fail-closed，保持 2C P0）。
- Worker 保留所有权期间不领取新任务；Supervisor 恢复后由现有心跳/注册与 `claim_next` 身份校验保证一致性。

## 6. 新增测试和完整测试结果

新增：

- `tests/test_ipc_retry.py`：WinError 2 瞬时重试、重试耗尽、非 2 错误不重试（4 项）。
- `tests/test_worker_runtime.py::test_worker_retains_ownership_and_does_not_reclaim_after_supervisor_outage`：Supervisor 故障后保留所有权、二次 `run_once` 不领取不崩溃。
- `tests/test_codex_adapter.py::test_eof_drain_timeout_terminates_after_turn_completed`：turn.completed 后 stderr 不 EOF 时触发收尾期限并 terminate。

离线单元测试结果（模拟 IPC / 隔离 SQLite，不触碰运行中的服务与真实 API）：

- `test_ipc_retry` + 指定 Worker 用例 + `test_codex_adapter` + `test_codex_provider` + `test_credential_store` + `test_codex_cli` + `test_codex_jsonl`：**48 passed**。
- `compileall` 通过。
- 完整测试套件未运行（避免与当前运行的 Supervisor 单例互斥体及既有进程冲突）。

## 7. 尚未解决的问题

- `DomainError(409)` 的 `run_forever` 安全网分支暂无端到端进程级测试（`run_forever` 为无限循环，现有测试通过 `run_once` 守卫覆盖主要路径）。
- Named Pipe 服务端“零实例窗口”未做服务端改造（P3 结论：客户端有限重试已足以缓解，暂不重写单实例监听模型）。
- 真实 DeepSeek E2E 尚未重跑；Session resume 在 stateless Responses API 下的兼容性仍未验证。

## 8. 是否具备重新进行真实 DeepSeek E2E 的条件

具备（代码层面）。修复后 Worker 不会再因 IPC 瞬时故障崩溃，EOF 收尾有界，IPC 有有限重试；真实 E2E 可重新执行。前提仍是：真实 DeepSeek Key 已配置、费用授权明确，并按既有顺序重启三进程后提交只读任务。**未**据此宣称真实 E2E 已通过。
