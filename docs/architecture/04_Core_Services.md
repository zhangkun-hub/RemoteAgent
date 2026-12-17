# RemoteAgent 核心业务服务（阶段 2B）

## 1. 服务职责

- **ProjectService**：登记已有目录（数据库类型存为 `mapped`）、在 managed root 创建新目录、列举/更新/归档项目。mapped 路径需存在且位于配置的 `allowed_project_roots` 内；managed 项目只能建在 `managed_projects_root`。
- **SessionService**：创建、查询、改标题、关闭逻辑 Session；管理独立的 AgentSession 映射。Agent 类型是 `codex`/`claude_code`，工作目录必须位于所属项目内。本服务不调用 Agent CLI。
- **TaskService**：校验用户、项目、Session、Agent 类型和任务参数，创建 Task、Approval、初始事件；提供用户范围内的列表/详情/事件查询及尚未运行任务的取消。
- **TaskStateMachine**：集中管理所有 Task 状态转移，并与事件写入同一事务。
- **ApprovalService**：处理任务级审批；状态、审批人、时间、决策详情、Task 状态及事件在同一事务内更新。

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

审批拒绝时，Approval 记录 `rejected`，Task 用已有终态 `cancelled`，事件 `task.approval_rejected` 保留拒绝语义。无需修改阶段 2A Schema。

## 3. 事务与并发

- FastAPI 的 DB dependency 在请求成功时提交，异常时回滚；Service 可在已有请求事务里使用 savepoint，也可在直接调用时拥有顶层事务。
- Task 创建、Approval 创建和初始事件在同一事务。
- Task 状态 CAS（`WHERE status = expected_status`）、Approval 的 pending 条件更新、以及对应事件在一个事务内；竞争失败返回 409。
- SQLite busy/locked 错误在服务事务边界转换成 409，由调用方刷新状态后重试；其他数据库错误不会被伪装成状态冲突。
- SQLite 单写者特性用于序列分配：插入事件前在事务内更新目标 Task 行以取得写锁，再读取该 Task 的 `MAX(sequence)` 并插入下一序号。主键/唯一约束作为最终防线；保留 5000ms busy timeout 和 DELETE journal mode，不启用 WAL。
- 项目停用与 Task 创建通过事务内条件更新校验 active 状态。SQLite 不提供行级 `FOR UPDATE`；此阶段采用条件写和数据库单写者串行化。
- 超长事件输出不入库；事件文本和 JSON 字符串字段对常见 token/password/secret/api_key 赋值做脱敏。
- 文件系统和 SQLite 无法构成一个原子事务。managed 目录只在 DB flush 失败时尝试删除本次创建且仍为空的目录；进程崩溃或外层请求 commit 失败仍可能留下空目录，需后续补偿扫描。

## 4. HTTP API

| 方法 | 路径 | 作用 |
|---|---|---|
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

## 5. Authentication、Authorization、Approval 边界

- **Authentication**：当前没有正式认证协议。默认 API 身份关闭；可在非 production 环境显式设置 `REMOTE_AGENT_DEVELOPMENT_AUTH_ENABLED=true` 和固定 `REMOTE_AGENT_DEVELOPMENT_USER_ID`。身份依赖只从服务器配置读取固定用户，不接受请求体或 Header 自选 user_id。production 环境拒绝该开发模式。
- **Authorization**：本阶段没有完整 Policy Engine。服务暂以 user_id 对 Project/Session/Task/Approval 做资源归属隔离；mapped path 还需满足 `REMOTE_AGENT_ALLOWED_PROJECT_ROOTS`。这些检查不等同于完整角色/操作策略。
- **Approval**：为了没有 Policy Engine 时不放行任务，Task API 暂时对所有新任务强制审批。审批只记录具体人工决策，不自行判定通用权限。开发身份没有角色模型，获配置的开发用户可处理该用户任务审批，不可视作生产审批授权。

## 6. 尚未实现

阶段 2C 已增加独立 Worker、Mock Adapter、调度与 Windows Process Supervisor，细节见 `05_Worker_and_Execution.md`。真实 Agent Adapter、认证登录、Policy Engine、WebSocket、QQ/SSH/arXiv/百度网盘接入仍未实现。项目停用后保留所有历史关联。
