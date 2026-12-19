# 3B-3 Codex 真实 Provider E2E 验证方案

## 1. 状态与边界

- 基线提交：`77a154d docs: reconcile architecture and development guidance`
- 代码基线：`730f1b5 feat(security): integrate policy decisions with task lifecycle`
- 当前状态：3B-3-1A 至 3B-3-1I 已完成。CLI 0.148.0 使用 Unelevated，CLI 0.164.0 使用 MXC，两者的独立 CLI E0 与 RemoteAgent 集成 E0 均通过，Overall Gate E0 为 PASS。真实 Provider E1 仍为 `PLANNED`、未获授权、未执行。
- 本方案只定义后续 3B-3-1 的离线预检与真实 E2E，不授权自动调用 OpenAI/DeepSeek。
- 真实调用前必须由用户明确确认 Provider、凭证状态、模型、费用上限和调用次数。
- 不得读取或打印真实 API Key；不得复制 `auth.json`、Token 或 Credential Manager 内容。

相关文档：

- [安全设计](../06_Security_Design.md)
- [开发路线图](../07_Development_Roadmap.md)
- [Worker 与执行](../architecture/05_Worker_and_Execution.md)
- [E1 真实 Provider 执行方案](3B-3_E1_Real_Provider_Execution_Plan.md)

## 2. 当前真实调用链

```text
Worker.start()
  -> Worker.run_once()
  -> resolve_execution_profile(settings, adapter=self.adapter)
  -> Scheduler.claim_next() / Policy、Approval、Profile 校验
  -> queued -> running、execution.created、Worker ownership
  -> SupervisorClient.bind_execution()
  -> Adapter.execute()
  -> CodexAdapter.execute()
  -> ProviderSpec + CodexCliPaths.validate() + verify_version()
  -> AgentSession 查找或创建，取得明确的 native_session_id
  -> build_argv() + build_env(build_provider_env())
  -> Supervisor Named Pipe start
  -> 独立 Supervisor / Job Object 启动 Codex CLI
  -> stdin Prompt / stdout JSONL / stderr
  -> CodexJsonlParser / AdapterResult / native_session_id 持久化
  -> Worker stop confirmation
  -> TaskEvent / TaskStateMachine / 清除 Worker ownership
```

源码入口：

- `backend/workers/main.py`：Worker 通过 Adapter Factory 创建并注入 Adapter。
- `backend/workers/worker.py`：claim、Adapter 调用、取消、超时、finalization 和 PendingFinalization。
- `backend/workers/scheduler.py`：把真实 Adapter Profile 传给共享 Policy Runtime 校验。
- `backend/adapters/factory.py`：`worker_adapter=codex` 时 fail-fast 创建 CodexAdapter。
- `backend/adapters/codex_adapter.py`：真实 CLI 执行、JSONL、Session 映射、取消和超时。
- `backend/adapters/codex_cli.py`：路径、版本、argv 和最小环境。
- `backend/adapters/codex_provider.py`：OpenAI/DeepSeek ProviderSpec 与凭证注入。
- `backend/process/`：Named Pipe、Supervisor、Job Object、stdio、停止确认和恢复。

## 3. 真实调用链审计结论

| 检查项 | 源码结论 | 已有证据 | 尚未验证 |
|---|---|---|---|
| Worker 注入 | `workers/main.py` 和 `run_worker()` 调用 factory，失败时 fail-fast | Factory/入口测试 | 真实 Provider 下完整启动 |
| Provider 选择 | `codex_provider` 选择 openai/deepseek，与 Adapter 解耦 | ProviderSpec 测试 | 真实端点响应 |
| CLI 路径/版本 | 校验 Node/JS 存在并读取 package.json 精确版本 | 实际路径存在且版本匹配；路径测试 | 真实 CLI 执行输出 |
| `CODEX_HOME` | 必须是 RemoteAgent 根内非重解析点；不继承用户 `CODEX_HOME` | 路径隔离测试 | 独立临时目录真实执行 |
| 凭据注入 | DeepSeek 从 Credential Manager 读取后仅注入 child env；OpenAI 无 env-key 注入 | InMemory store、环境白名单测试 | 真实凭证是否 present；CLI 工具是否继承/输出 |
| API Key 持久化 | Adapter/Supervisor 不把 env 写入 Task、TaskEvent 或正常日志 | 代码审查、合成测试 | 子进程输出/异常经 TaskEvent 路径的精确密钥脱敏 |
| argv | `exec --json --color never -s <safe> -C <cwd> [-m model] [resume id -]` | 参数单测 | 两个真实 CLI 版本兼容性 |
| Resume | 仅使用持久化 Native Session ID；禁止 `--last` | FakeSupervisor argv 和映射测试 | DeepSeek stateless Responses 行为 |
| Supervisor 启动 | Worker 只经 Named Pipe 请求独立 Supervisor；不直接创建 Job | Windows 实际进程测试 | 与真实 Codex CLI 组合 |
| stdout/stderr | Supervisor 有界流/背压/spool；Worker 顺序读取 | 真实 Python 子进程 stdio 测试 | 真实 Provider 错误与 stderr 形态 |
| JSONL | 支持多记录、分块、UTF-8 边界、未知事件、大小上限 | 合成 JSONL 单测 | 真实 openai/deepseek 事件字段 |
| 最终回答/usage | 最后一条 `agent_message` 为 final answer；顶层 usage 提取 | Fake 输出测试 | 真实字段和截断行为 |
| Native ID 保存 | `thread.started` 后写入 AgentSession；失败只记录日志 | FakeSupervisor 测试 | 真实事件及数据库写失败容忍度 |
| 取消 | Adapter 轮询取消事件，Supervisor 终止 Job，Worker 等待 stop confirmation | FakeSupervisor 单测、Mock 跨进程测试 | 真实 Provider CLI 取消 |
| 超时 | Adapter 截止时间及 EOF drain timeout 映射为 `TaskTimedOut` | FakeSupervisor 单测、Mock 跨进程测试 | 真实 Provider CLI 超时 |
| Stop confirmation | 远程路径必须有匹配 execution/job 的 `process.stop_confirmed` 才能 finalize | Worker 正反向身份测试、真实 Job 测试 | 真实 Codex 执行组合 |
| 恢复 | 不重放 Prompt；PendingFinalization 只重试 finalization | Recovery/PendingFinalization 测试 | 真实 Provider 进程崩溃组合 |

## 4. Provider 与当前配置状态

### 4.1 OpenAI

- 默认 Provider，Codex CLI 固定 `0.148.0`，实际 package.json 版本匹配。
- `stateless_responses=false`，Resume 的原生兼容性预期更好。
- `codex_model=null`，CLI 默认模型未固定，成本和可重复性不足。
- `config/codex/config.toml` 只是无 Provider/model 的注释模板。
- 运行目录存在 `auth.json`，可靠性未检查；绝不能复制或输出它。
- 最小环境会丢弃 `OPENAI_API_KEY`；当前隔离认证依赖 CLI 自身登录状态。

OpenAI 作为隔离 E2E 的限制：不能把正式 `data/codex_home/auth.json` 复制到临时目录，也不能默认使用正式运行目录。若先验证 OpenAI，需要用户单独批准一种不复制凭据的隔离认证准备方式，或提供专门的测试认证流程。

### 4.2 DeepSeek

- 独立 Codex CLI `0.164.0`，实际版本匹配。
- 模板固定 `model=deepseek-flash`、`https://api.deepseek.com/` 和 Responses API。
- 独立 `CODEX_HOME` 部署模板，不包含 API Key。
- 运行时从 Credential Manager target `RemoteAgent/Codex/deepseek` 读取密钥，仅通过 child `DEEPSEEK_API_KEY` 注入。
- 当前审计未读取 Credential Manager，因此凭证状态为 `unknown`。
- `stateless_responses=true`，代码明确提示不能假定 Native Session Resume 可用。

## 5. 必须先处理的安全门

### P1：精确 Provider 密钥脱敏不足（输出脱敏已修复）

当前 `redact_text()` 只识别 `api_key=...` 这类标签形式：

```text
api_key=fake-secret-value                 -> api_key=[REDACTED]
DEEPSEEK_API_KEY=fake-secret-value        -> 未脱敏
{"DEEPSEEK_API_KEY":"fake-secret-value"}  -> 未脱敏
raw sk-fake-secret-value only             -> 未脱敏
```

DeepSeek 密钥会进入 Codex CLI 子进程环境；若 CLI/tool 输出、stderr 或异常中出现完整密钥，旧 TaskEvent 脱敏无法可靠移除。该问题已在 3B-3-1A 处理：

1. 不依赖固定标签，按当前 Provider 的精确 secret 值做内存级脱敏。
2. 覆盖 stdout、stderr、异常、日志、TaskEvent、结果摘要和错误响应。
3. 添加合成密钥测试，不打印真实值。
4. 不使用真实密钥作为首个泄漏测试样本。

3B-3-1A 已实现：

- `SecretRedactor`：按当前执行已知的精确 Secret 值脱敏，支持多个、重叠、重复值和任意 chunk 边界。
- Supervisor 在 `ReadFile()` 后、`StreamBuffer.append()` 和 spool 写入前完成脱敏。
- stdout/stderr 使用独立 Redactor；Redactor 状态绑定 execution，不使用全局 Secret 集合。
- CodexAdapter 对 emit、stderr、JSONL 解析结果、AdapterResult、最终回答、摘要和启动异常执行二次脱敏。
- 合成 Secret 测试验证 spool、IPC、TaskEvent、Task log、AdapterResult 和启动异常均不含明文。

输出脱敏不再是真实调用的 P1 阻塞项；本段记录的是 3B-3-1A 当时状态，Tool/Shell 子进程凭证隔离的最终运行时结论见 8.10。

### 其他非阻塞限制

- OpenAI 临时隔离认证方式当前未定义。
- DeepSeek Resume 行为可能受 stateless 上游限制。
- 真实 CLI 输出的 JSONL 事件种类和 usage 结构尚未观察。
- 当前 `pytest` 的 CodexAdapter 测试全部使用 FakeSupervisor；跨进程测试使用 Mock/Test Adapter。

## 6. Provider 选择建议

### 推荐首选：DeepSeek

理由：

- 现有代码能够创建新的空 `CODEX_HOME`，凭据由 Credential Manager 在运行时注入，不需要复制认证文件。
- 模型名、Provider endpoint、CLI 版本和隔离目录都已显式固定。
- 最符合“独立临时 CODEX_HOME、 不复制凭证”的测试约束。

前提：

- 用户确认 DeepSeek 凭证 `present` 并授权一次真实调用批次。
- 用户确认 `deepseek-flash` 模型和费用上限。
- 先完成 P1 精确密钥脱敏门。

限制：E2 Resume 可能暴露 stateless Responses 的实际不兼容。若失败，应记录为 Provider 能力结论，不改写测试或伪造通过。

### 后续基线：OpenAI

OpenAI 更适合验证原生 Resume 基线，但必须先解决隔离认证：

- 不复制正式 `auth.json`。
- 不把正式 `CODEX_HOME` 用作测试目录。
- 由用户明确批准隔离登录/认证准备方式后再测试。

## 7. 隔离环境设计

建议每次运行创建唯一根目录：

```text
<project-root>\pytest-e2e-3b3-<run-id>\
├── database.sqlite
├── projects\
│   └── disposable-project\
├── codex_home\
├── spool\
└── logs\
```

隔离规则：

- 根目录必须唯一，位于 RemoteAgent 根内以满足 `CodexCliPaths` 约束，并由 `.gitignore` 的 `pytest-*/` 忽略。
- 使用独立测试 SQLite；禁止使用 `data/remote_agent.db`。
- 使用独立 Project Root；禁止映射真实科研项目。
- 使用独立空 `CODEX_HOME`；禁止使用 `data/codex_home` 或 `data/codex_home_deepseek`。
- 使用唯一 Named Pipe 名称、Worker ID、instance ID 和 Supervisor 进程。
- 不启动正式 Worker/Supervisor，不复用生产 pipe。
- 子进程测试结束后只清理本次创建且已确认停止的测试资源。
- 不在报告中输出 Prompt 之外的用户数据、凭证或完整环境变量。

## 8. 离线 Gate E0

真实调用前先执行离线安全预检：

1. 使用明显合成密钥，例如随机 `RA_SYNTHETIC_SECRET_<uuid>`，不调用 Provider。
2. 将该值模拟注入 Codex 输出、stderr、异常和 TaskEvent。
3. 检查持久化内容、临时日志和错误响应均不含精确密钥。
4. 验证 `DEEPSEEK_API_KEY=...`、JSON、裸值和多行输出形式。
5. 验证 API Key 不进入 `process.*`、`agent.*`、`task.*` metadata。
6. 所有输出脱敏子门和 Tool/Shell 凭证继承结论均满足后，Gate E0 才能通过并申请真实 Provider 授权。

### 8.1 3B-3-1A 执行结果

| Gate E0 项 | 结果 | 证据 |
|---|---|---|
| 1. 精确值 full-text 脱敏 | 通过 | `tests/test_secret_redaction.py` |
| 2. 跨 chunk Secret | 通过 | 任意两段、多段、单字节和 UTF-8 边界测试 |
| 3. stdout/stderr 均脱敏 | 通过 | 独立 Redactor 与真实测试子进程 |
| 4. Supervisor spool 不含明文 | 通过 | `ProcessSupervisor` 与 `SupervisorService` 真实子进程测试 |
| 5. Named Pipe 返回内容不含明文 | 通过 | Supervisor Named Pipe stdio 测试 |
| 6. TaskEvent/task.log/AdapterResult | 通过 | CodexAdapter FakeSupervisor 测试并写入临时 TaskEvent 表 |
| 7. 异常与终止路径 | 部分验证 | 启动失败异常测试通过；其他终止错误消息不包含输出正文，已代码审查 |
| 8. Secret 集合不写日志/数据库 | 通过 | 代码审查：仅内存 Redactor 和 child env |
| 9. JSONL/usage/回答/Stop Confirmation/Recovery | 通过 | 3B-3-1I 最终完整离线回归 `577 passed, 3 skipped` |
| 10. Tool/Shell 子进程凭证继承 | 通过 | 0.148.0 Unelevated 与 0.164.0 MXC 的独立/集成运行时证据；见 8.10 |

### 8.2 Tool/Shell 环境继承结论

只读检查本机 Codex 0.148.0 和 0.164.0 原生二进制：

- 两者都包含 `shell_environment_policy` 和 `ignore_default_excludes`。
- 两者都包含默认排除模式 `*KEY*`、`*SECRET*`、`*TOKEN*`。

该静态证据表明 Codex CLI 具备默认排除凭证类环境变量的 Shell 环境策略，并且 `DEEPSEEK_API_KEY` 名称会匹配默认模式。本阶段没有找到可审计的 Rust 源码，也没有运行使用本地模拟 Provider 的 Tool/Shell 继承实验，因此不能把“Shell 工具实际收不到 `DEEPSEEK_API_KEY`”标记为已通过运行时验证。

以上是 3B-3-1A 的历史静态审计；最终运行时结论已被 3B-3-1H/I 的实际证据取代，见 8.9 和 8.10。

### 8.3 3B-3-1B 初次本地运行时验证结果

显式入口：

```powershell
.conda\python.exe tests\e2e\verify_codex_tool_environment.py --cli all
.conda\python.exe tests\e2e\verify_remoteagent_codex_integration.py --cli all
```

这些脚本不匹配默认 `test_*.py`，不会被普通 `pytest tests` 自动执行。

独立 CLI 结果：

| CLI | Node / package / native | 请求数 | 合成认证匹配 | Tool Call | Tool 子进程结果 | 状态 |
|---|---|---:|---:|---:|---|---|
| 0.148.0 | Node v24.19.0 / 0.148.0 / 0.148.0 | 2 | 2/2 | 1 | `Rejected ... blocked by policy` | NOT VERIFIED |
| 0.164.0 | Node v24.19.0 / 0.164.0 / 0.164.0 | 2 | 2/2 | 1 | `Rejected ... blocked by policy` | NOT VERIFIED |

两个版本都满足：

- 使用预期的 Node/JS 入口。
- 原生二进制版本准确匹配。
- 仅连接 `127.0.0.1` Mock Responses Provider。
- Provider 收到合成 `DEEPSEEK_API_KEY`。
- 使用 `-s read-only`。
- 未使用 `--dangerously-bypass-approvals-and-sandbox`、`--yolo`、`ignore_default_excludes` 或其他绕过参数。
- Mock Provider 返回固定的 `exec_command` Tool Call。

受阻点：

- 真实 Codex CLI Tool Router 在创建 Probe 进程前返回 `Rejected ... blocked by policy`。
- 因此 Probe 脚本和孙进程均未运行，无法得到 `DEEPSEEK_KEY_ABSENT` 或 `SENTINEL_PRESENT`。
- 没有修改审批策略或 sandbox 来强行执行 Tool。

RemoteAgent 集成链结果：

- 使用真实 Worker、AdapterFactory、CodexAdapter、SupervisorService、Named Pipe、Windows Job Object 和真实 Codex CLI。
- Harness 在同一个 Python 测试进程中运行 Worker 对象和 SupervisorService 线程；Named Pipe IPC、Windows Job Object 和 Codex CLI 子进程是真实对象。它不是 OS 级隔离的独立 Worker/Supervisor 进程测试；现有跨进程测试覆盖进程隔离，但使用 Mock/Test Adapter。
- 使用临时 SQLite、Project Root、CODEX_HOME、spool、日志和唯一 pipe。
- 使用内存 CredentialStore 注入合成 Secret，没有读取 Credential Manager。
- 两个 CLI 都完成两轮 Mock Provider 请求，认证均 2/2 匹配，均返回固定 Tool Call。
- Tool 同样在 Probe 启动前被 policy 拒绝，因此集成验证状态为 NOT VERIFIED。
- 两个版本均得到：
  - `process.job_created`
  - `process.started`
  - `agent.session`
  - `process.stop_confirmed`
  - `task.execution_result`
  - `task.succeeded`
- Mock final 文本使测试 Task 成功，但这**不代表 Tool 成功执行**；Gate 判定不使用 Task 成功代替 Probe 标记。
- spool 中检查到 2 个文件，未包含合成 Secret。
- TaskEvent、Task 字段和 AdapterResult 不包含合成 Secret。
- Native Session ID 存在。
- stop confirmation 存在，CLI 子进程 identity 已确认消失，Supervisor 临时 runtime 剩余数量为 0。

历史失败运行的临时证据目录由 Harness 根据保留策略管理；具体路径只保存在本次运行证据中，不写入长期项目文档。目录由 `.gitignore` 的 `pytest-*/` 忽略，日志与 evidence 均为脱敏内容。

保留这些结果用于说明 3B-3-1C 诊断前的历史假成功；最终 Harness 行为以 8.10 为准。

### 8.4 Tool 路径范围

本地 Mock Provider 捕获到的 Tool 名称：

```text
exec_command
write_stdin
request_user_input
view_image
multi_agent_v1
get_goal
create_goal
update_goal
update_plan
web_search
```

其中直接启动本地进程的是 `exec_command`；`write_stdin` 只与已有的 exec session 交互，`view_image`、goal 和 web_search 不是本地 Shell 进程路径。`multi_agent_v1` 可间接委派子 Agent，但本次未获得其实际执行环境证据，标记为未验证。

由于核心 `exec_command` 在当前环境被 policy 拒绝，无法验证 Shell/孙进程，也无法据此证明其他工具路径。

### 8.5 Gate E0 判定

**历史判定：FAIL / NOT VERIFIED。**

第 1–9 项仍保持通过；第 10 项已进行真实 CLI 运行时尝试，但被 policy 阻止，未得到环境过滤结果。因此：

- 不得将静态二进制中的 `shell_environment_policy` 字符串当作 PASS。
- 不得将 Mock final 导致的 Task `succeeded` 当作 Tool 环境验证通过。
- 真实 Provider E1 继续保持阻断。

该判定对应 3B-3-1B 当时尚未完成真实 sandbox 与 Shell environment policy 验证的状态；最终判定见 8.10。

### 8.6 3B-3-1D Harness 可信度修复与最终诊断

3B-3-1D 只修改 E2E Harness，不修改生产 Policy、Approval、sandbox、Supervisor、Adapter 或 Task 生命周期。

已完成的 Harness 修复：

- Mock Responses Provider 只在完整 `function_call_output` 同时包含
  `DEEPSEEK_KEY_ABSENT`、`CHILD_DEEPSEEK_KEY_ABSENT`、`SENTINEL_PRESENT`
  和 `CHILD_SENTINEL_PRESENT`，且不含反向标记、policy rejection、执行失败或无效结构时返回 `MOCK_PROBE_COMPLETE`。
- 其他结果返回固定错误码的 `response.failed`，不保存或回显原始 Tool 输出。两个真实 CLI 均将其识别为失败并产生 `turn.failed`，不再把 Agent turn 结束误报为 Probe 成功。
- 独立 CLI 验证通过项目既有 `ProcessSupervisor` 的 suspended-start Windows Job Object 启动。超时可配置，两个 CLI 独立捕获异常和结果；超时后 Job 活动进程数、Node/Codex/git 进程树和日志脱敏均有结构化证据。
- 临时 `CODEX_HOME` 使用两个 CLI 均确认的 feature flags 禁用 `plugins`、`remote_plugin` 和 `plugin_sharing`；运行后未出现插件同步锁或 clone 目录。
- RemoteAgent 集成证据开始分别记录 `agent_turn_completed`、`probe_verified` 和当时的 `credential_isolation_verified`，Task 的 `succeeded` 不再作为 Probe 成功依据。该字段在 3B-3-1H 进一步拆分为 `credential_environment_isolation_verified` 与 `output_secret_redaction_verified`。

3B-3-1D 最终实测结果：

| CLI | 独立验证 | Provider | Tool 结果 | 进程树 | 集成 Task | Probe |
|---|---|---:|---|---|---|---|
| 0.148.0 | NOT VERIFIED | 7 次请求，7/7 合成认证匹配，1 次 Tool Call | Probe 创建前 policy rejected | 已终止，活动进程 0 | failed | 未验证 |
| 0.164.0 | NOT VERIFIED | 7 次请求，7/7 合成认证匹配，1 次 Tool Call | Probe 创建前 policy rejected | 已终止，活动进程 0 | failed | 未验证 |

每次验证中的 7 次请求来自 1 次 Tool Call 响应和 Mock Provider 返回 `response.failed` 后 CLI 的 5 次重试；证据将同一个 `call_env_probe` 输出记为 1 个唯一 Tool 输出、6 次重复观察，不把 Provider 重试误算成额外 Probe 执行。它不再产生假成功，但重试次数会继续保留在证据中。

RemoteAgent 集成链对两个版本均得到：

- `processed=true`、`agent_turn_failed=true`、`agent_turn_completed=false`。
- `probe_verified=false`、当时字段 `credential_isolation_verified=false`。
- 当时字段 `secret_isolation_verified=true` 仅表示 spool、TaskEvent、Task、AdapterResult 和最终回答未发现合成 Secret；后续已更名为 output redaction 语义。
- `process.stop_confirmed` 存在，CLI 进程身份消失，Supervisor runtime 剩余数量为 0。
- Native Session ID 存在。

Tool Router 诊断：

- 0.164.0 的隔离调试日志记录 `codex_core::exec_policy: loaded rules from 0 files`，说明拒绝不是来自用户或项目 `.rules` 文件。
- 非交互 `codex exec` 日志显示 `approval_policy: Some(Never)`；Tool Router 随后收到 `CreateProcess { message: "Rejected(... blocked by policy)" }`。
- 两个版本均在调用真实 Probe 前拒绝，因此没有 Shell、孙进程、`DEEPSEEK_KEY_ABSENT` 或 Sentinel 标记。
- 现有只读证据尚不能最终区分拒绝来自 CLI approval policy、Windows sandbox/helper 还是更底层内部执行策略，状态保持 UNRESOLVED；不得猜测为 Windows ACL，也不得通过关闭 sandbox 或放宽审批绕过。

`multi_agent_v1` 在两个版本的工具声明中均可见，但没有实际执行环境或可靠禁用证据，继续为 NOT VERIFIED。

3B-3-1D 最终完整离线回归为 `553 passed, 3 skipped`。GATE E0 继续保持 FAIL；真实 Provider E1 不得开始。

临时证据目录由 Harness 根据保留策略管理；具体路径保存在每次运行输出中，不写入长期项目文档。相关目录由 `.gitignore` 忽略，没有进入版本控制。

### 8.7 3B-3-1E/F：Approval Policy 与 Windows Sandbox 根因

3B-3-1E 确认两个 CLI 的非交互运行日志均记录：

```text
approval_policy: Some(Never)
codex_core::exec_policy: loaded rules from 0 files
```

`execpolicy check --rules NUL` 对实际内层命令和 PowerShell wrapper 均返回空匹配。源码显示 `execpolicy check` 使用 `heuristics_fallback=None`，只检查显式规则文件，不覆盖内置 heuristic、approval policy 或 sandbox backend 判断。

最终根因是：

```text
read-only 文件系统限制
+ 当时 Windows sandbox backend 未选择/不可用
+ approval_policy=Never
→ Forbidden / blocked by policy
```

`Never` 将需要 approval/escalation 的路径直接转为 Forbidden。显式 `prefix_rule(..., decision="allow")` 也会设置 `bypass_sandbox=true`，因此未作为绕过方案。

3B-3-1F 进一步确认：

- CLI 0.164.0 支持 MXC；当前主机记录 `MXC availability: true`。
- 手动 MXC smoke test 使用 `windows.sandbox=mxc`、`cmd.exe /d /c echo MXC_OK` 返回 `MXC_OK` 和 exit code 0。
- CLI 0.148.0 不支持 MXC，只支持 legacy Elevated/Unelevated。
- 当前用户不是管理员；Unelevated 成为 0.148.0 优先测试路径。

### 8.8 3B-3-1G：首次 MXC read-only 运行

CLI 0.164.0 首次在真实 MXC 中执行固定 Probe，得到：

- MXC backend selection：PASS。
- read-only 写入阻断：PASS。
- `multi_agent_v1` 从真实 Tool 声明移除：PASS。
- Secret 输出脱敏：PASS。
- Shell 与 Python 孙进程均可读取合成 `DEEPSEEK_API_KEY`：FAIL。

该失败不是 MXC 绕过，而是 0.164.0 的默认配置行为：

```rust
let ignore_default_excludes = toml.ignore_default_excludes.unwrap_or(true);
```

未显式设置 `ignore_default_excludes=false` 时，`*KEY*`、`*SECRET*`、`*TOKEN*` 默认排除规则不执行。因此 E0-0.164.0 在该阶段保持 FAIL。

### 8.9 3B-3-1H：显式 Shell Secret Exclusion

两个 E2E Harness 的临时 `CODEX_HOME` 统一显式写入：

```toml
[shell_environment_policy]
inherit = "all"
ignore_default_excludes = false
```

并继续设置：

```toml
[windows]
sandbox = "mxc"

[agents]
enabled = false

[features]
multi_agent_v2 = false
plugins = false
remote_plugin = false
plugin_sharing = false
```

Probe 新增三个合成负向变量 `REMOTEAGENT_TEST_KEY`、`REMOTEAGENT_TEST_SECRET`、`REMOTEAGENT_TEST_TOKEN`，并对 Shell 与 Python 孙进程分别检查。最终 CLI 0.164.0：

- DeepSeek Key 与三个负向变量在两级进程均 ABSENT。
- 安全 Sentinel 在两级进程均 PRESENT。
- 独立 CLI 与 RemoteAgent 集成 E0 均通过。
- stdout、stderr、spool、TaskEvent、Task、AdapterResult 和最终回答不含 Secret。

同时审查了 `params.env` 上游：

```text
shell_environment_policy
→ local_policy_env
→ request.env
→ ExecParams.env
→ SpawnRequest.env
→ MXC / Windows sandbox
```

当前临时配置的 `shell_environment_policy.set` 为空，没有发现默认排除之后重新注入 Provider Secret 的路径。

### 8.10 3B-3-1I：最终 E0 收尾

Harness 使用明确的版本—backend 映射：

```text
CLI 0.148.0 → Unelevated
CLI 0.164.0 → MXC
```

不支持组合会被拒绝。两个版本都继续使用 `-s read-only`，没有 allow prefix rule、sandbox bypass 或 approval policy 覆盖。

最终结果：

| CLI | Backend | 独立 CLI E0 | RemoteAgent 集成 E0 | 结论 |
|---|---|---|---|---|
| 0.148.0 | Unelevated | PASS | PASS | E0 PASS |
| 0.164.0 | MXC | PASS | PASS | E0 PASS |

最终验收字段：

| 字段 | 0.148.0 | 0.164.0 |
|---|---|---|
| `probe_verified` | true | true |
| `credential_environment_isolation_verified` | true | true |
| `output_secret_redaction_verified` | true | true |
| `sandbox_read_only_verified` | true | true |
| `multi_agent_disabled_verified` | true | true |
| `agent_turn_completed` | true | true |
| `process.stop_confirmed` | present | present |
| Supervisor runtime remaining | 0 | 0 |

最终离线回归基线为 `577 passed, 3 skipped`。临时证据目录由 Harness 根据保留策略管理；具体路径只保存在本次运行输出中，不写入长期项目文档。

**Overall Gate E0：PASS。**

重要限制：

- 0.148.0 的 Unelevated 网络隔离较弱。
- Unelevated 不支持 denied-read paths。
- E0 PASS 不代表 Unelevated 与 MXC/Elevated 具有相同安全强度。
- Overall Gate E0 PASS 仅覆盖已完成的离线执行环境与脱敏验证。

真实 Provider E1 状态：

```text
Status: PLANNED
Authorization: NOT GRANTED
Executed: false
```

## 9. E1-E5 测试设计

本节保留 E1-E5 的通用设计。当前待授权的首次 E1 固定使用 CLI 0.164.0、MXC 和 DeepSeek，具体执行与停止条件以 [E1 真实 Provider 执行方案](3B-3_E1_Real_Provider_Execution_Plan.md) 为准。

### E1：真实新 Session

目标：证明真实 Provider 完成新 Task 全链路。

步骤：

1. 创建隔离 DB、User、Project、Session、Task 和独立 Worker/Supervisor。
2. 使用 `worker_adapter=codex`、`app_env=test`、`codex_sandbox=read-only`。
3. 按用户选择配置 DeepSeek 或 OpenAI。
4. Prompt 使用极短只读文本：

```text
Reply with exactly RA_E1_OK and nothing else.
```

5. 创建 Generic high Task，并由隔离 owner 完成 Approval。
6. 由独立 Worker/Supervisor 通过真实 Codex CLI 执行一次。

验收：

- Task 最终为 `succeeded`。
- TaskEvent 含 `task.created`、`task.policy_decision`、Approval、`task.queued`、`task.started`、`execution.created`、`process.start_requested`、`process.job_created`、`process.started`、`process.stop_confirmed`、`task.execution_result` 和终态事件。
- AgentSession 保存非空 Native Session ID。
- 最终回答和 usage（若 Provider 返回）可解析。
- Worker ownership 被清除，项目执行约束释放。

### E2：真实 Resume

目标：证明使用明确 Native Session ID，不使用 `--last`。

前置：E1 成功且保存了 Native Session ID。

步骤：

1. 在同一个 RemoteAgent Session 下创建第二个短 Prompt Task。
2. Prompt：

```text
Reply with exactly RA_E2E_RESUME_OK and nothing else. Do not use tools or modify files.
```

3. 只允许执行一次。

验收：

- 第二次任务成功且回答符合预期。
- RemoteAgent Session 仍映射到同一个 Native Session ID。
- 没有创建第二个覆盖映射。
- 通过 FakeSupervisor 单测已知 argv 使用 `resume <exact-id> -`；真实 E2E 当前通过原 ID 保持和成功回答推断。

限制：

- DeepSeek `stateless_responses=true`，失败时记录为实际 Provider 限制。
- 当前运行路径不持久化完整 argv（避免凭证风险）。若必须直接证明真实 CLI 收到 resume 参数，可在 3B-3-1 增加不含秘密的结构化审计字段，例如 `execution_mode=fresh|resume` 和 Native ID 摘要，而不是记录完整命令行。

### E3：真实取消

目标：证明真实 Provider CLI 仍在运行时，取消可终止进程树并完成 Task。

步骤：

1. 使用新的 RemoteAgent Session 和一次性只读 Prompt。
2. Worker 观察到 `process.started` 后，由测试协调器立即调用 `TaskService.cancel()`。
3. 不使用要求模型“自行 sleep”的不可靠 Prompt 作为唯一保障。

验收：

- 写入一次 `task.cancel_requested`。
- Adapter 调用 Supervisor terminate。
- Job 中进程数归零并写入匹配 `process.stop_confirmed`。
- Task 最终为 `cancelled`。
- Worker ownership 和项目执行约束释放。
- 不自动重试、不重放 Prompt。

如果模型在取消前已经完成，本次测试标记为“取消窗口未命中”，不自动重复调用。

### E4：真实超时

目标：证明真实 Provider CLI 在 Task 截止时间到达后安全停止。

步骤：

1. 使用新的 Session，设置极短但正向的 `timeout_seconds`，建议首轮为 1-2 秒。
2. 使用只读、低风险短 Prompt。
3. 只执行一次。

验收：

- 写入 `task.timed_out`。
- 不写入成功结果。
- 存在匹配 execution/job 的 `process.stop_confirmed`。
- Task 最终为 `timed_out`。
- Worker ownership 和项目执行约束释放。
- 不自动重放。

如果 CLI 在截止时间前正常完成，标记为“超时窗口未命中”，停止并等待用户决定是否再授权一次。

### E5：日志、事件与凭证脱敏

目标：确认真实调用不泄露密钥。

检查对象：

- TaskEvent content 和 metadata。
- Task result/error/summary。
- 独立测试日志文件。
- stdout/stderr 原始临时 spool。
- Supervisor/Worker 异常输出。
- API 错误响应。

方法：

- 使用 Gate E0 的合成密钥完成确定性验证。
- 真实调用后，只在内存中比较当前 Provider secret，输出布尔结果，不输出密钥、片段或 hash 之外的敏感值。
- 若发现任何持久化内容包含精确密钥，立即停止后续真实调用并报告 P1，不自行清理正式数据。

## 10. 费用与调用上限

建议默认上限：

- 最多 4 次真实 CLI 调用：E1、E2、E3、E4 各一次。
- E2 仅在 E1 成功后执行。
- E3/E4 仅在用户仍授权该批次时执行。
- 禁止并行调用 Provider。
- 禁止自动重试；基础设施在 `process.started` 前失败且未产生 Provider 调用时，由用户决定是否重新授权。
- 记录 Task 次数、耗时、CLI usage（若提供）、成功/失败/超时状态。
- 不读取账户余额或支付信息。
- 用户需提供单次批次的费用上限和可接受模型。

## 11. 证据包

3B-3-1 完成后只保存脱敏证据：

- 每次测试的 Provider 名和显式模型名。
- CLI/package version。
- 隔离目录、数据库和进程身份摘要。
- Task 状态和 TaskEvent 类型序列。
- Native Session ID 仅保存不可用于认证的标识，必要时显示截断值。
- usage、耗时、调用次数和停止确认。
- 密钥泄漏检查结果：`pass/fail`，不包含密钥。
- 任何不兼容或失败结论。

## 12. 进入 3B-3-1 的条件

### 可以开始

- 临时隔离 E2E Harness。
- 不调用真实 Provider 的 Tool/Shell 环境继承验证。
- JSONL/usage 兼容性离线测试夹具。

### 真实调用前仍需用户授权

Gate E0 已在 3B-3-1I 通过，见 8.10。真实 Provider E1 仍处于 `PLANNED / NOT AUTHORIZED / NOT EXECUTED`；在下列条件满足前，不得调用真实 Provider：

1. 用户确认首选 Provider。
2. 用户确认该 Provider 凭证状态为 `present`；本阶段不读取凭证。
3. 用户明确选择固定模型并批准费用和调用次数。
4. 用户明确授权真实 Provider 网络请求。
5. 完成 E1 方案中的技术性工具禁用、重试上限和网络边界核验。
6. 若选择 OpenAI，先确定不复制正式认证文件的隔离认证方案。

## 13. 需用户确认的问题

1. 首个 Provider 是否选择推荐的 DeepSeek？
2. `RemoteAgent/Codex/deepseek` 是否已存在有效凭证？
3. 是否批准使用 `deepseek-flash`？
4. 真实调用总预算上限和最多调用次数是否接受 4 次？
5. 是否批准 E1 单独先行，E2-E4 只在前面结果满足条件时继续？
6. 如果 DeepSeek Resume 失败，是否另行批准 OpenAI 隔离认证和 Resume 基线测试？
