# RemoteAgent 阶段 3A-2：DeepSeek Provider 接入报告

## 1. 开发前 Git 状态

- 分支 `main`，HEAD `c6b1185 Complete Codex CLI adapter integration`，工作区在开发前 clean。
- 开发前已存在的未跟踪文件（本次未改动、未删除）：`data/spool/exec-422ac835-*/stdout.bin`、`stderr.bin`。
- 本次未执行 git commit / push / reset / checkout / clean / stash。

## 2. 现有 CodexAdapter 架构审计

- `CodexAdapter.execute` 通过 `resolve_provider(settings)` 得到 `ProviderSpec`，再构造 `CodexCliPaths`（home + config_template + 版本校验）。
- `codex_cli.build_env` 用 `_ENV_WHITELIST` 从头构造子进程环境并强制 `CODEX_HOME`；`build_provider_env` 只通过 `extra` 注入该 Provider 的凭据与代理变量。
- 环境传递链：`CodexAdapter → SupervisorClient.start(env=...) → IPC JSON → SupervisorService._start_process → ProcessSupervisor.start(env 非空 → CREATE_UNICODE_ENVIRONMENT)`。env 恒非空，因此子进程不会继承 Supervisor/Worker 自身的认证环境。
- 项目此前没有 SecretStore / DPAPI / Credential Manager 实现；本次新增最小 `WindowsCredentialStore`（纯 ctypes，无新依赖）。

## 3. 0.148.0 对 DeepSeek Responses API 的兼容性结论

对已安装 0.148.0 原生二进制 `codex.exe` 做字符串存在性检查（进程内只读，不执行任务）：

| 配置字段 | 二进制是否包含 |
|---|---|
| `model_providers` | 是 |
| `wire_api` | 是 |
| `responses` | 是 |
| `env_key` | 是 |
| `base_url` | 是 |
| `requires_openai_auth` | 是 |
| `forced_login_method` | 是 |
| `experimental_bearer_token` | 是 |
| `preferred_auth_method` | **否** |

结论：0.148.0 **支持** `model_providers`、`wire_api="responses"`、`env_key`、`base_url`，因此无需升级 CLI 即可构造 DeepSeek 自定义 Provider 的基础调用。配置**不使用** `preferred_auth_method`（该版本二进制不含此字符串），改用 `requires_openai_auth = false`。未执行 DeepSeek 官方一键脚本，未升级/覆盖 CLI。

## 4. Provider 配置设计

`Settings` 新增（默认值保持 OpenAI 行为不变）：

- `codex_provider = "openai"`（`openai | deepseek`）
- `codex_deepseek_home = "D:/RemoteAgent/data/codex_home_deepseek"`
- `codex_deepseek_config_template = "D:/RemoteAgent/config/codex/deepseek_config.toml"`
- `codex_deepseek_model = "deepseek-v4-pro"`
- `codex_proxy_url = None`
- `codex_no_proxy = "127.0.0.1,localhost,::1"`

`backend/adapters/codex_provider.py` 提供 `ProviderSpec(name, home, config_template, model, env_key_name, credential_target, stateless_responses)` 与 `resolve_provider()`、`build_provider_env()`。Provider 配置与 TaskService / Worker / Supervisor 完全解耦；远程用户不能通过 Task 输入选择 Provider 或修改 CODEX_HOME。

## 5. CODEX_HOME 隔离方案

- OpenAI：`data/codex_home`（不变，模板 `config/codex/config.toml`）。
- DeepSeek：`data/codex_home_deepseek`（新，模板 `config/codex/deepseek_config.toml`）。
- 两套 home、模板、Session/rollout 完全隔离；不复制 OpenAI `auth.json`；不从个人 CODEX_HOME 读取 Key。
- 配置部署沿用幂等规则：仅目标 `config.toml` 不存在时从模板初始化，绝不覆盖已有配置。
- `.gitignore` 新增精确规则 `data/codex_home_deepseek/`（实测命中）；静态模板 `config/codex/deepseek_config.toml` 会被 Git 跟踪。

## 6. API Key 存储方式

新增 `backend/security/credential_store.py`：

- `WindowsCredentialStore`：CRED_TYPE_GENERIC + `CRED_PERSIST_LOCAL_MACHINE`，纯 ctypes 调 `CredReadW/CredWriteW/CredDeleteW`。
- Target 命名 `RemoteAgent/Codex/<provider>`（DeepSeek 为 `RemoteAgent/Codex/deepseek`）。
- `InMemoryCredentialStore` 仅供离线测试，绝不用于生产。
- 读取时机：Worker 启动 Codex 子进程时由 `build_provider_env` 读取，只注入到该次执行的 `DEEPSEEK_API_KEY` 环境变量。
- 禁止明文：Key 不进 config.toml、源码、普通 settings、日志、Task 描述或 Event。

## 7. Clash Verge 代理注入方案

- 可选设置 `codex_proxy_url`（如 `http://127.0.0.1:7897`）。
- 配置后，仅 Codex 子进程环境追加 `HTTP_PROXY`/`HTTPS_PROXY`/`ALL_PROXY` 与 `NO_PROXY`（默认 `127.0.0.1,localhost,::1`）。
- 不改 Windows 全局代理、不依赖 PowerShell 会话临时变量、不关闭环境白名单、不与 API Key 混淆。

## 8. 修改文件清单

新增：

- `backend/adapters/codex_provider.py`
- `backend/security/credential_store.py`
- `config/codex/deepseek_config.toml`
- `tests/test_codex_provider.py`
- `tests/test_credential_store.py`
- `docs/phase3a2_deepseek_provider_report.md`

修改：

- `backend/settings.py`（Provider / DeepSeek / Proxy 配置）
- `backend/adapters/codex_adapter.py`（按 Provider 解析路径、模型与环境）
- `.gitignore`（仅新增 `data/codex_home_deepseek/` 一条）

## 9. 测试结果

离线单元测试（未调用真实 DeepSeek API、未写真实凭据）：

- `tests/test_codex_provider.py` + `tests/test_credential_store.py` + `tests/test_codex_cli.py` + `tests/test_codex_jsonl.py` + `tests/test_codex_adapter.py`：**42 passed**。
- `compileall`：通过。
- 完整测试套件**未运行**，避免与正在运行的 Supervisor（单例互斥体）及现有三个进程产生干扰。

## 10. 尚未解决的问题

- 真实 DeepSeek API 调用未执行（无真实 Key，且未经费用授权）。
- DeepSeek Responses API 为 stateless（不支持 `previous_response_id`/`conversation`），因此 **Codex `exec resume` 的 Native Session 恢复在 DeepSeek 下未验证，很可能不兼容**；`ProviderSpec.stateless_responses=True` 已显式标记该限制。RemoteAgent 仍会保存 thread_id，但不得宣称 resume 成功，需真实 API 实测确认。
- DeepSeek 对 Codex 内置工具（apply_patch 等）的实际兼容性未验证。
- Windows Credential Manager 的真实写入/更新/删除路径仅在用户手动执行 CLI 时使用，未在自动化测试中写入真实凭据。

## 11. DeepSeek API Key 初始化方法（用户在本机交互式执行，输入不回显）

```powershell
D:\RemoteAgent\.conda\python.exe -m backend.security.credential_store set --provider deepseek
```

查询存在性（不显示值）：

```powershell
D:\RemoteAgent\.conda\python.exe -m backend.security.credential_store exists --provider deepseek
```

删除：

```powershell
D:\RemoteAgent\.conda\python.exe -m backend.security.credential_store delete --provider deepseek
```

## 12. 修改后如何重启 Supervisor、FastAPI、Worker

三个运行窗口需手动重启（本阶段未操作现有窗口）。先停旧进程，再按顺序启动（每个窗口先设置统一 E2E 环境变量）：

```powershell
$env:REMOTE_AGENT_DATABASE_URL='sqlite:///D:/RemoteAgent/data/e2e_codex_test.db'
$env:REMOTE_AGENT_ALLOWED_PROJECT_ROOTS='["D:/RemoteAgent/projects/codex_test"]'
$env:REMOTE_AGENT_DEVELOPMENT_AUTH_ENABLED='true'
$env:REMOTE_AGENT_DEVELOPMENT_USER_ID='155e8b4b-b7a6-4adc-aa66-967fee02454e'
$env:REMOTE_AGENT_CODEX_PROVIDER='deepseek'
$env:REMOTE_AGENT_CODEX_PROXY_URL='http://127.0.0.1:7897'
```

1. Supervisor：`D:\RemoteAgent\.conda\python.exe -m backend.process.supervisor_main`
2. FastAPI：`D:\RemoteAgent\.conda\python.exe -m uvicorn backend.main:app --host 127.0.0.1 --port 8000`
3. Worker（注入 CodexAdapter）：`D:\RemoteAgent\.conda\python.exe -c "from backend.settings import get_settings; from backend.storage.database import SessionLocal; from backend.workers.worker import Worker; from backend.adapters.codex_adapter import CodexAdapter; Worker(SessionLocal, get_settings(), adapter=CodexAdapter(SessionLocal, get_settings())).run_forever()"`

## 13. 如何创建新的只读 E2E Task 并验证完整执行链

1. 先初始化 DeepSeek Key（第 11 节）。
2. `POST /api/sessions`：`{"project_id":"956c088b-bc0a-46be-b109-7a416fc080fa","title":"codex-e2e-deepseek"}` → 取 `id`。
3. `POST /api/tasks`：`{"project_id":"956c088b-bc0a-46be-b109-7a416fc080fa","session_id":"<id>","agent_type":"codex","task_type":"read_probe","description":"请读取 test_data.txt，返回 Probe ID 和 Probe Value，只读不写。","timeout_seconds":120}` → 初始 `pending_approval`。
4. `GET /api/approvals?status=pending` 找到 approval，`POST /api/approvals/{id}/approve` `{"reason":"deepseek e2e"}`。
5. `GET /api/tasks/{task_id}` 查终态；`GET /api/tasks/{task_id}/events?after_sequence=0` 查事件与 `agent.output`/`result_summary`。
6. 核对 `test_data.txt` 未被修改，并检查 `task_events` 中的 `process.stop_confirmed`、`execution_id/job_id` 一致性。

## 最终结论

- 代码实现完成：**是**。
- 单元测试通过：**是（42 passed，离线，模拟凭据）**。
- Provider 配置加载成功：**是（离线验证）**。
- 真实 DeepSeek API 调用成功：**否（未执行）**。
- RemoteAgent 完整 E2E 成功：**否（未执行）**。

真实 API 调用与完整 E2E 未执行，未标记为通过；需在配置真实 Key 并获得费用授权后，按第 12/13 节重启并执行一次只读任务验证。
