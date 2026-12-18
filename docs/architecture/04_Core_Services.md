# RemoteAgent 核心业务服务

## 1. 服务职责

- **AuthService**：校验 Argon2id 密码，创建、解析和撤销 AuthSession，维护 CSRF Token，并写入 AuthEvent；AuthSession 与对话 SessionRecord 相互独立。
- **AdminService**：管理用户资料、`user`/`admin` 角色、账户状态和登录 Session；保护最后一个 active admin，并记录 actor 与目标用户审计事件。它不自动授予管理员访问他人业务资源的权限。
- **ProjectService**：按 owner 登记已有目录（数据库类型存为 `mapped`）、在 managed root 创建新目录、列举/更新/归档项目。mapped 路径需存在且位于配置的 `allowed_project_roots` 内；managed 项目只能建在 `managed_projects_root`。
- **SessionService**：按 owner 创建、查询、改标题、关闭逻辑 Session，并管理独立的 AgentSession 映射。当前存储允许 `codex`/`claude_code` Agent 类型，但只有 CodexAdapter 已实现；工作目录必须位于所属项目内。本服务不调用 Agent CLI。
- **TaskService**：可信的 Task 创建边界。它按服务端 Settings 构造 PolicyContext、生成并持久化 PolicyDecision，并在同一事务中创建 Task、初始事件、按需 Approval 和 Validation spec；同时提供 owner 范围内的查询、事件读取和取消。
- **TaskStateMachine**：集中管理 Task 状态转移、CAS 更新和有序 TaskEvent 写入；进入 `queued` 前还会校验持久化 Policy Decision 与匹配的 owner Approval 证据。
- **ApprovalService**：处理匹配 Task 的 owner 审批；批准时校验持久化 Decision，但不重新运行 PolicyEngine 或改写 Decision。审批状态、Task 状态与事件在同一事务中更新。
- **ResultValidator**：Task 创建时可保存结构化验证规格；Worker 在 Adapter 正常结束后评估响应规则及受限的项目文件存在性规则。文件检查不等同于通用文件管理功能。

## 2. Schema 状态值

模型状态字段是字符串，没有枚举或数据库 CHECK 约束。业务层约束如下：

```text
Task: pending_approval -> queued | cancelled
      queued -> running | cancelled
      running -> succeeded | failed | cancelled | timed_out | interrupted
      终态不可再转移

Approval: pending -> approved | rejected | expired
Project: active -> archived
Session: active -> closed
AgentSession: active | ended | invalid
```

审批拒绝时，Approval 记录 `rejected`，Task 用已有终态 `cancelled`，事件 `task.approval_rejected` 保留拒绝语义。PolicyDecision 是创建时保存的 JSON 证据，不是另一套 Task 状态机，也不能在审批或执行失败时重算。

## 3. 事务与并发

- FastAPI 的 DB dependency 在请求成功时提交，异常时回滚；Service 可在已有请求事务里使用 savepoint，也可在直接调用时拥有顶层事务。
- AuthSession 创建/撤销及其 AuthEvent、管理员角色/状态变更及审计事件在同一事务边界内提交。
- Task、PolicyDecision、`task.created`、`task.policy_decision`、按需 Approval、审批请求事件和 Validation spec 事件在同一事务内创建；任何数据库失败都整体回滚。
- PolicyDecision 是不可变创建快照；批准、拒绝、取消、执行失败和恢复路径不得重新计算或改写它。
- Task 状态 CAS（`WHERE status = expected_status`）、Approval 的 pending 条件更新、以及对应事件在一个事务内；竞争失败返回 409。
- SQLite busy/locked 错误在服务事务边界转换成 409，由调用方刷新状态后重试；其他数据库错误不会被伪装成状态冲突。
- SQLite 单写者特性用于序列分配：插入事件前在事务内更新目标 Task 行以取得写锁，再读取该 Task 的 `MAX(sequence)` 并插入下一序号。主键/唯一约束作为最终防线；保留 5000ms busy timeout 和 DELETE journal mode，不启用 WAL。
- 项目停用与 Task 创建通过事务内条件更新校验 active 状态。SQLite 不提供行级 `FOR UPDATE`；此阶段采用条件写和数据库单写者串行化。
- 超长事件输出不入库；事件文本和 JSON 字符串字段对常见 token/password/secret/api_key 赋值做脱敏。
- 文件系统和 SQLite 无法构成一个原子事务。managed 目录只在 DB flush 失败时尝试删除本次创建且仍为空的目录；进程崩溃或外层请求 commit 失败仍可能留下空目录，需后续补偿扫描。

## 4. HTTP API

| 方法 | 路径 | 作用 |
|---|---|---|
| POST/GET | `/api/auth/*` | 登录、登出、当前身份/CSRF、修改密码和本人登录 Session 管理 |
| GET/PATCH/POST | `/api/admin/users*` | 管理员查询用户、修改资料/角色/状态和查看/撤销登录 Session |
| POST/GET | `/api/projects` | 创建/分页筛选项目 |
| GET/PATCH | `/api/projects/{project_id}` | 查询/更新项目名称和描述 |
| POST | `/api/projects/{project_id}/deactivate` | 软归档项目 |
| POST/GET | `/api/sessions` | 创建/分页查询逻辑会话 |
| GET/PATCH | `/api/sessions/{session_id}` | 查询/改标题 |
| POST | `/api/sessions/{session_id}/close` | 关闭会话 |
| GET/POST | `/api/sessions/{session_id}/agent-sessions` | 查询/创建 Agent Native Session 映射 |
| PATCH | `/api/sessions/{session_id}/agent-sessions/{agent_session_id}` | 更新 native ID 或状态 |
| POST/GET | `/api/tasks` | 创建/分页查询 Task |
| GET | `/api/tasks/{task_id}` | 查询 Task |
| POST | `/api/tasks/{task_id}/cancel` | 取消未运行任务；运行中记录取消请求，等待 Worker 确认停止 |
| GET | `/api/tasks/{task_id}/events?after_sequence=N` | 按序号续读事件 |
| GET | `/api/approvals`、`/api/approvals/{id}` | 查询本人任务的审批 |
| POST | `/api/approvals/{id}/approve`、`/reject` | 处理审批 |

业务异常统一转换成安全的 `detail`；资源缺失用 404，状态冲突用 409，未配置身份用 401/503，输入验证由 Pydantic 返回 422。

## 5. Authentication、Authorization、Policy 与 Approval

- **Authentication**：已实现 Argon2id 密码、服务端 AuthSession、HttpOnly Cookie、CSRF Synchronizer Token、登录限速和 AuthEvent。浏览器认证 Token 只返回客户端一次，数据库保存其 SHA-256；CSRF Token 与登录凭据分离。development 固定身份只在非 production、显式启用且请求来自 loopback 时可用，production 启动时拒绝不安全配置。
- **Authorization**：`users.role` 只允许 `user`/`admin`。认证依赖每次请求读取最新数据库用户状态；Admin API 要求 `status=active` 且 `role=admin`。Project、SessionRecord、Task、Approval、TaskEvent 和 AgentSession 的业务 API 继续按 owner 过滤，admin 不自动获得跨用户业务数据访问权；mapped path 还需满足 `REMOTE_AGENT_ALLOWED_PROJECT_ROOTS`。
- **Policy 集成**：TaskService 从服务端 Settings 解析环境、Adapter、sandbox Profile 与 capabilities，不使用客户端提交的安全字段。公开任务入口固定为 `agent.generic_prompt`，始终得到 high + owner approval；Mock low 只能由可信内部注册入口在 development/test 中精确匹配。未知、缺失、矛盾或评估异常使用 fail-closed Decision。
- **Decision 生命周期**：新建 Task 必须设置 `policy_decision_required=true` 并保存完整 Decision 快照。高优先级 fallback 可供审计、reject 或 cancel，但不在可执行白名单内；critical 与 owner_and_admin 仍被拒绝，历史 NULL Task 重新授权机制尚未实现。
- **Approval 与状态机**：ApprovalService 只处理所属 owner 的匹配 `task_execution` Approval，并根据已有 Decision 判断是否允许批准；它不重算风险。TaskStateMachine 在 `pending_approval → queued` 时再次要求持久化 Decision 和有效 owner Approval；Scheduler 在执行前再校验规则版本、Decision 一致性、Approval 与实际 Worker Adapter/Profile，详见 [安全设计](../06_Security_Design.md) 和 [Worker 与执行](05_Worker_and_Execution.md)。

## 6. 当前实现边界与后续能力

Authentication、RBAC、Task/Policy/Approval、TaskEvent、事务、独立 Worker/Scheduler、Windows Supervisor、CodexAdapter、MockAdapter 和结果验证均已实现。CodexAdapter 已通过 Adapter Factory 接入 Worker，但真实外部 DeepSeek/OpenAI Provider E2E 仍未验证。

Claude Code Adapter、WebSocket、任务路由 Agent、QQ、SSH、arXiv、云盘、完整文件管理、Browser Automation、Multi-Agent Routing、MCP 业务集成、critical Operation 和 owner + admin 双重审批尚未实现。Project 软归档后保留历史 Session、Task、Approval 和 TaskEvent。
