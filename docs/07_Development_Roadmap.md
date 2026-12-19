# 开发路线图

## 状态约定

| 状态 | 含义 |
|---|---|
| `implemented` | 相关功能或文档已经在仓库中实现 |
| `tested` | 有实际测试证据支持；不代表所有外部集成都已验证 |
| `partially_implemented` | 已有部分实现，但尚未完整交付 |
| `in_progress` | 正在实施或仍有当前工作 |
| `planned` | 未来规划，尚未实现 |
| `blocked` | 因明确的前置条件暂时不能推进 |
| `deprecated` | 已不再推荐或已被替代 |

状态可以组合使用。例如 CodexAdapter 为 `implemented + tested`，但真实 DeepSeek/OpenAI Provider E2E 仍是 `planned`。

## 当前进度总览

截至 3B-3-0 真实 Provider E2E 前置审计：

| 阶段 | 当前状态 | 说明 |
|---|---|---|
| 阶段 0：调研与设计 | `implemented`（历史） | 调研和设计文档已形成，不再代表当前开发限制 |
| 阶段 1：项目骨架与环境 | `implemented + tested` | 独立 Conda 环境、FastAPI、SQLite/SQLAlchemy、Alembic 和基础测试已使用 |
| 阶段 2：项目、Session、Task 基础管理 | `implemented + tested` | CRUD、状态机、事务、事件、Scheduler、Worker、Supervisor 和恢复流程已实现 |
| 阶段 3：Agent 集成 | `in_progress` | CodexAdapter、Auth、RBAC、Policy 和历史 Task 阻断已实现；Claude Adapter、部分边界和外部 E2E 未完成 |
| 阶段 4：Web 管理界面 | `in_progress` | 当前只有 `frontend/index.html` 静态占位页；没有完整管理 UI 或 WebSocket |
| 阶段 5：专用工具 | `planned` | SSH、arXiv、云盘等尚未注册为 Operation |
| 阶段 6：QQ 与通知 | `planned` | QQ Adapter 与通知链尚未实现 |
| 阶段 7：运维与发布准备 | `partially_implemented` | 健康检查、日志脱敏、Supervisor 恢复已存在；部署自动化、备份轮转和外网启用仍未完成 |

3B-2-3 安全实现和项目工程文档已分别提交到 `730f1b5`、`77a154d`。3B-3-1A 已完成精确 Secret 输出脱敏、Supervisor spool 前置脱敏和离线 Gate E0 测试；完整回归为 `529 passed, 3 skipped`。3B-3-1B 已建立 loopback Mock Responses Provider、独立 CLI 验证脚本和真实 Worker/AdapterFactory/CodexAdapter/Supervisor 集成 Harness。0.148.0 与 0.164.0 均成功到达 Mock Provider、认证 2/2 匹配并收到固定 Tool Call，但 `exec_command` 都被当前嵌套环境的 policy 在执行 Probe 前拒绝，因此第 10 项仍为 NOT VERIFIED，Gate E0 保持 FAIL。当前最优先工作是在允许 read-only Tool 执行的隔离本机环境中重跑显式验证，不得修改 approval 或 sandbox 绕过。之后再由用户确认 Provider、凭证、模型和费用。未获授权前不得发起真实模型请求。

## 阶段 0：调研与设计（历史，implemented）

原阶段目标：完成环境只读检查、官方能力核对、系统架构、数据库、路由、安全、Agent Adapter、Skills/Conda 规范和待验证风险。

阶段 0 当时限制为不创建 Conda 环境、不安装依赖、不创建 Skills、不实现功能。这些限制只适用于该历史阶段，不再代表当前仓库状态。后续阶段已经建立 `.conda`（当前 Python 3.12.16）、三个 Project Skills、根目录 `AGENTS.md` 和完整后端实现；本阶段保留原始设计记录，不删除历史背景。

## 阶段 1：项目骨架与环境（implemented + tested）

- 用户审核文档后建立后端/前端/数据目录、`.gitignore`、`requirements.txt` 与 `environment.yml`。
- 使用 `conda create --prefix D:\RemoteAgent\.conda python=3.12` 建独立环境，确认解释器和 pip 指向 prefix 环境。
- 设置 VS Code interpreter 和后台服务的显式 Python 路径。
- 建立 FastAPI、SQLite/SQLAlchemy、日志、配置、迁移和本地认证骨架。

## 阶段 2：项目、Session、Task 基础管理（implemented + tested）

- 实现 Project Manager、数据库迁移、Session/Task CRUD、状态机和 Web API。
- 先用模拟 Adapter 验证状态与重启恢复流程。

## 阶段 3：Agent 集成（in_progress）

- 3B-1 已完成 Adapter Factory、CodexAdapter、ProviderSpec、JSONL 解析、Session Resume 和 Supervisor 接入；本机单元测试和真实进程监督路径已验证。Claude Code Adapter 仍为 `planned`。
- Codex custom Responses Provider 配置和 OpenAI/DeepSeek 隔离已实现；真实 DeepSeek/OpenAI Provider E2E 仍未验证，不能把 FakeSupervisor 或 MockAdapter 跨进程测试当成 Provider E2E。
- Codex Agent 任务已接入统一 Policy、Approval、日志脱敏和进程监督；真实外部 Provider 的完整取消、超时、恢复和 Skill 调用仍需单独验证。
- 后端 3B-2-1/3B-2-2 已完成 Argon2id 登录、服务端 AuthSession、CSRF、`user`/`admin` 角色、Admin API、首任管理员 CLI、账户审计和最后 active admin 保护；业务资源仍严格按 owner 隔离。
- 3B-2-3-1/3B-2-3-2 已实现独立纯规则 Policy Engine 与 Task 生命周期集成：新 Task 持久化不可由客户端控制的 Decision，TaskService、ApprovalService、TaskStateMachine、Scheduler 和 Worker 在创建、审批和领取前校验规则、审批证据及实际 Adapter/sandbox Profile。缺少可信历史执行上下文的 NULL Policy 历史 Task 不再由旧 Approval 放行：queued 记录被 Scheduler 阻断为 `legacy_policy_context_unverified`，pending 记录禁止 approve 但仍可 reject/cancel，重新执行必须取消旧任务并创建新 Task。Generic Codex 始终 high + owner approval，Mock low 仅限 development/test 的可信内部精确 Operation；critical 双重审批、显式历史任务重新授权和未来专用工具仍未实现。
- 3B-2-3-1 Policy Engine 与 3B-2-3-2 持久化、事务、Approval、StateMachine、Scheduler、Worker、API 安全字段已实现，并提交到 `730f1b5 feat(security): integrate policy decisions with task lifecycle`。此前最终审计实际记录了 `447 passed, 3 skipped`；本路线图同步本身没有重新运行测试。
- 3B-2-3-2-R1 已完成只读审计，识别出历史 NULL Policy Task 仅凭旧 Approval 在权限配置变化后执行的风险；该阶段不修改代码。
- 3B-2-3-2-R2 已实现历史 `false + NULL` 阻断、`true + NULL` 和不一致标记 fail-closed、历史 pending approve 拒绝、Scheduler 阻断、reject/cancel 保留、read-only/workspace-write 覆盖和 fallback 生命周期测试，并已随 `730f1b5` 提交。此前最终审计记录全量回归为 `447 passed, 3 skipped`；本轮没有重新运行 pytest。
- 3B-2-3-2-S1 已创建 `remoteagent-security-audit`、`remoteagent-task-lifecycle`、`remoteagent-testing` 三个 P0 Project Skills，0.148.0 和 0.164.0 Discovery 均发现三个目标 Skills 且 errors=0，并已提交到 `ba47116`。真实模型侧 `$skill-name` 使用效果仍未验证。
- 3B-2-3-2-S2 已完成架构文档一致性修正并建立根目录 `AGENTS.md`，同时更新 Skills 管理说明，相关文档已提交到 `77a154d docs: reconcile architecture and development guidance`。
- 3B-3-0 已完成 CodexAdapter 真实调用链、Provider、凭证、隔离、取消、超时、Supervisor 和现有测试边界审计，并形成 [真实 Provider E2E 方案](validation/3B-3_Codex_Real_Provider_E2E_Plan.md)。状态为方案完成、真实调用未执行；真实 Provider E2E 仍为 `planned`，并受凭证脱敏预检、用户 Provider 选择和费用授权约束。
- 3B-3-1A 已实现基于已知 Secret 精确值的流式 `SecretRedactor`：Supervisor 在 stdout/stderr 进入内存缓冲和 spool 前完成脱敏，CodexAdapter 在事件、最终回答、摘要和异常处提供二次防线。输出脱敏相关 Gate E0 子项通过；真实调用仍因 Tool/Shell 环境继承未完成可靠验证而阻断。
- 3B-3-1B 已实现 `tests/e2e/mock_responses_provider.py`、`verify_codex_tool_environment.py` 与 `verify_remoteagent_codex_integration.py`，分别覆盖独立 CLI 和真实 RemoteAgent 执行链。两个 CLI 的 Provider 请求、合成认证和固定 Tool Call 已验证；Tool 执行被当前环境 policy 拒绝，Shell/孙进程与安全 Sentinel 结果仍未获得，因此 Gate E0 不能改为 PASS。
- 3B-3-1D 修复了 E2E Harness 的假成功、超时进程树清理、单版本异常隔离和临时插件外网同步问题：Mock Provider 只有在实际 Tool 输出满足全部标记时才成功，否则返回固定 `response.failed`。该阶段历史回归为 `553 passed, 3 skipped`，当时两个 CLI 仍在 Probe 创建前被 `exec_command` policy 拒绝，Gate E0 为 FAIL。
- 3B-3-1E/F 完成了 Approval Policy 与 Windows Sandbox root-cause 审计：非交互 `approval_policy=Never` 与当时不可用的 Windows sandbox backend 共同导致 `blocked by policy`；随后确认 CLI 0.164.0 支持 MXC，当前主机 `MXC availability=true` 并通过手动 `MXC_OK` smoke test，CLI 0.148.0 只支持 legacy Elevated/Unelevated。
- 3B-3-1G 首次在 CLI 0.164.0 MXC 中执行 read-only Probe，确认 MXC、read-only 写入阻断、Multi-Agent 关闭和输出脱敏通过，但发现未显式关闭 `shell_environment_policy.ignore_default_excludes` 时 Shell/孙进程可读取合成 Provider Secret，因此当时 E0 为 FAIL。
- 3B-3-1H 在临时 `CODEX_HOME` 中显式设置 `[shell_environment_policy] inherit="all"`、`ignore_default_excludes=false`，增加 KEY/SECRET/TOKEN 负向变量和 Sentinel 对照，并核对 `params.env` 上游不存在额外注入路径。CLI 0.164.0 MXC 的独立与集成 E0 随后通过。
- 3B-3-1I 完成 CLI 0.148.0 Unelevated E0：显式 `windows.sandbox="unelevated"`、`-s read-only`，Shell/孙进程 Secret 过滤、Sentinel、read-only 写入阻断、Multi-Agent 关闭和进程清理均通过；CLI 0.164.0 MXC 回归同时通过。
- 3B-3-1I 最终测试基线为 `577 passed, 3 skipped`。Overall Gate E0 已在当前验证范围 PASS：`CLI 0.148.0 + Unelevated = PASS`，`CLI 0.164.0 + MXC = PASS`。Unelevated 网络隔离较弱且不支持 denied-read paths，安全强度不等同于 MXC 或 Elevated。
- 3B-3-1J 完成了 E0 文档收尾与 [E1 真实 Provider 执行方案](validation/3B-3_E1_Real_Provider_Execution_Plan.md)。真实 Provider E1 仍为 `planned`、`NOT AUTHORIZED`、`NOT EXECUTED`；在执行前仍需用户确认 Provider、固定模型、费用上限、重试限制、技术性工具禁用和网络边界。
- 3B-3-1K 已完成 E1 Mock-only 技术前置验证：CLI 0.164.0 的受支持配置使实际 Provider 请求中 `tools=[]`；`request_max_retries=0` 和 `stream_max_retries=0` 分别在 HTTP 500 与 SSE 失败下限制为 1 次请求，有界对照为 2 次；关闭 analytics、feedback 和 OTEL Statsig metrics 后，本地代理陷阱不再观察到额外 `ab.chatgpt.com` 连接。技术前置 PASS，但 E1 仍未授权、未执行。

阶段 3 继续保持 `in_progress`，直到真实 Provider E2E 和剩余 Agent 能力完成独立验证。critical、owner + admin 双重审批和历史 Task 重新授权没有被本轮路线图更新开放。

## 阶段 4：Web 管理界面（in_progress）

- 当前仅存在 `frontend/index.html` 静态占位页，尚未接入 API，也没有 WebSocket 状态推送。
- 计划实现项目/会话/任务历史、状态实时更新、文件浏览和权限审批。
- 绑定本机地址，前端接入已有登录、CSRF、审计和任务 Policy/Approval 边界；RBAC 不提供管理员跨用户业务数据访问，前端不得绕过服务端检查。

## 阶段 5：专用工具（planned）

- 先上 SSH 只读查询白名单；之后增加需审批的集群写操作。
- 实现 arXiv 搜索、元数据落盘、PDF 下载、项目 README；再增加 Agent 摘要/PPT 流程。
- 只有在确认官方 API/MCP 个人账户接入条件后，开发百度网盘审批式上传和冲突检查。

## 阶段 6：QQ 与通知（planned）

- 先确认个人开发者消息列表单聊权限、审核、白名单及主动消息限制。
- 实现 QQ Adapter 与共享 Task Service 对接，验证身份白名单、重复事件和延迟任务回执。
- 若官方能力与个人资格不符，评估其他受支持入口或调整交互需求，不用非官方协议规避平台限制。

## 阶段 7：运维与发布准备（partially_implemented）

- 已存在健康检查、脱敏日志、Supervisor 恢复、Stop Confirmation 和部分 Windows 多进程故障测试。
- 仍计划配置正式 Windows Task Scheduler 运行账户、日志轮转、SQLite 备份和恢复手册，并验证 Windows 登录/注销及真实 Provider 故障组合。
- 用户审阅风险、部署方式和安全边界后再启用外网入口或云服务。

## 阶段门槛

每个阶段结束先人工审查功能与安全边界，再进入下一阶段。真实 SSH 写操作、云端上传、覆盖和外部发布必须单独审批。
