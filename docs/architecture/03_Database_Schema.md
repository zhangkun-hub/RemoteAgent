# RemoteAgent 数据库 Schema（阶段 2A）

## 1. 范围与重要决策

本文定义阶段 2A 的 ORM 和首个业务迁移，包括九张表：`users`、`user_identities`、`projects`、`sessions`、`agent_sessions`、`tasks`、`task_events`、`approvals`、`workers`。不实现管理器、Worker 执行逻辑或 Policy Engine，也不执行正式数据库迁移。

- `users` 是系统内部主体；`user_identities` 单独映射 `qq`、`web` 等外部 subject，外部 ID 不作为系统主键。
- `agent_sessions` 把 Agent 原生会话和 RemoteAgent 会话分开，避免假设 Codex 与 Claude Code 的会话格式/作用域相同。
- `approvals` 只记录某个具体任务的人工审批；它不替代权限策略。统一 **Policy Engine** 仍负责身份认证后的操作授权、审批要求判定和批准后执行前校验。
- **Authentication（身份认证）**回答“请求者是谁”；**Authorization（操作授权）**由 Policy Engine 根据用户、项目、操作与上下文判断“能否执行/是否需审批”；**Approval（人工审批）**记录用户对具体请求的批准或拒绝。三者不可互相替代。
- 采用 UUID 作为所有业务实体主键，SQLite 中以 32 位小写十六进制文本存储（无连字符）；SQLAlchemy `Uuid(as_uuid=True, native_uuid=False)` 在 Python 侧使用 `uuid.UUID`。
- 核心查询字段使用普通列；仅扩展属性放 JSON。
- 历史数据默认停用/归档，不物理删除。外键使用 `RESTRICT`，Worker 当前任务引用使用 `SET NULL`。

## 2. ER 关系

```mermaid
erDiagram
    USERS ||--o{ USER_IDENTITIES : maps
    USERS ||--o{ PROJECTS : owns
    USERS ||--o{ SESSIONS : opens
    USERS ||--o{ TASKS : requests
    PROJECTS ||--o{ SESSIONS : contains
    PROJECTS ||--o{ TASKS : scopes
    SESSIONS ||--o{ AGENT_SESSIONS : maps
    SESSIONS ||--o{ TASKS : groups
    TASKS ||--o{ TASK_EVENTS : emits
    TASKS ||--o{ APPROVALS : requests
    USERS ||--o{ APPROVALS : requests_or_reviews
    TASKS o|--o{ WORKERS : assigned_to
```

## 3. 表与字段

UUID 主键均名为 `id`，非空。常规实体有 `created_at`、`updated_at`；TaskEvent 只记录 `created_at`，Approval 使用 `created_at`/`reviewed_at`。

### users

| 字段 | 类型 | 约束/说明 |
|---|---|---|
| id | UUID text(32) | PK |
| username | VARCHAR(100) | NOT NULL, UNIQUE |
| display_name | VARCHAR(200) | NOT NULL |
| password_hash | VARCHAR(512) | nullable；认证协议另行设计 |
| status | VARCHAR(20) | 默认 active；停用而非删除 |
| created_at / updated_at | UTCDateTime | NOT NULL |

### user_identities

| 字段 | 类型 | 约束/说明 |
|---|---|---|
| id | UUID text(32) | PK |
| user_id | UUID text(32) | FK users.id, RESTRICT |
| provider | VARCHAR(30) | 如 `qq`、`web` |
| provider_user_id | VARCHAR(255) | 外部稳定 subject，不保存展示名作为身份键 |
| metadata | JSON | 可空，仅非敏感的提供方扩展字段 |
| created_at / updated_at | UTCDateTime | NOT NULL |

唯一约束 `(provider, provider_user_id)`；索引 `user_id`。

### projects

| 字段 | 类型 | 约束/说明 |
|---|---|---|
| id | UUID text(32) | PK |
| owner_id | UUID text(32) | FK users.id, RESTRICT |
| name | VARCHAR(160) | UNIQUE |
| description | VARCHAR(2000) | nullable |
| root_path | VARCHAR(1024) | UNIQUE；登记路径，不表示已获授权 |
| project_type | VARCHAR(20) | `mapped` / `managed` |
| status | VARCHAR(20) | 默认 active，归档用 archived |
| config_json | JSON | 可空、非机密项目选项 |
| created_at / updated_at | UTCDateTime | NOT NULL |

`root_path` 需由未来 Project Manager 规范化（Windows 大小写、绝对路径与 reparse point 检查）并交由 Policy Engine 校验；唯一约束不能替代路径授权。

### sessions

| 字段 | 类型 | 约束/说明 |
|---|---|---|
| id | UUID text(32) | PK |
| user_id | UUID text(32) | FK users.id, RESTRICT |
| project_id | UUID text(32) | FK projects.id, RESTRICT |
| title | VARCHAR(200) | nullable |
| status | VARCHAR(20) | 默认 active，结束后保留历史 |
| last_activity_at | UTCDateTime | nullable |
| created_at / updated_at | UTCDateTime | NOT NULL |

索引 `project_id`、`user_id`。

### agent_sessions

| 字段 | 类型 | 约束/说明 |
|---|---|---|
| id | UUID text(32) | PK |
| session_id | UUID text(32) | FK sessions.id, RESTRICT |
| agent_type | VARCHAR(30) | 例如 `codex` / `claude_code` |
| native_session_id | VARCHAR(255) | nullable，按 Agent 原生能力存储 |
| working_directory | VARCHAR(1024) | 创建/恢复时绑定的工作目录 |
| status | VARCHAR(20) | 默认 active |
| metadata | JSON | 可空，不存对话历史或凭据 |
| created_at / updated_at | UTCDateTime | NOT NULL |

唯一约束 `(session_id, agent_type)`；唯一索引 `(agent_type, working_directory, native_session_id)`。SQLite 对 NULL 不施加重复冲突，尚未获取 native ID 的映射可先建立。恢复时仍须校验项目与工作目录，禁止依赖 `--last`。

### tasks

| 字段 | 类型 | 约束/说明 |
|---|---|---|
| id | UUID text(32) | PK |
| session_id / project_id / user_id | UUID text(32) | FK 对应表，均 RESTRICT |
| agent_type | VARCHAR(30) | nullable，工具任务可无 Agent |
| task_type | VARCHAR(40) | 核心分类字段 |
| description | TEXT | 请求描述；未来写入前须做敏感信息策略处理 |
| status | VARCHAR(30) | queued、awaiting_approval、running、succeeded、failed、cancel_requested、cancelled、timed_out、interrupted |
| priority | INTEGER | 0–9，默认 5，DB CheckConstraint |
| queued_at / started_at / finished_at | UTCDateTime | nullable |
| timeout_seconds / exit_code | INTEGER | nullable |
| result_summary / error_message | TEXT | nullable，摘要而非完整 Agent transcript |
| created_at / updated_at | UTCDateTime | NOT NULL |

索引 `(status, created_at)`、`(project_id, created_at)`、`(session_id, created_at)` 和 `user_id`。

### task_events

| 字段 | 类型 | 约束/说明 |
|---|---|---|
| id | UUID text(32) | PK |
| task_id | UUID text(32) | FK tasks.id, RESTRICT |
| sequence | INTEGER | 同一任务内严格唯一、由未来 Task Service 分配 |
| event_type | VARCHAR(40) | 结构化事件类别 |
| content | TEXT | 短进度/状态文本，不放原始大日志 |
| metadata | JSON | 可空、非敏感补充信息 |
| created_at | UTCDateTime | NOT NULL |

唯一约束 `(task_id, sequence)`；索引 `(task_id, created_at)`，供事件续读。增长控制由后续保留/归档策略处理，不在本次模型层自动清理。

### approvals

| 字段 | 类型 | 约束/说明 |
|---|---|---|
| id | UUID text(32) | PK |
| task_id | UUID text(32) | FK tasks.id, RESTRICT |
| approval_type | VARCHAR(50) | 请求操作类型 |
| status | VARCHAR(20) | pending / approved / rejected / expired |
| requested_by | UUID text(32) | FK users.id, RESTRICT |
| reviewed_by | UUID text(32) | nullable FK users.id, RESTRICT |
| request_details | JSON | 审批时的具体操作摘要与目标 |
| decision_details | JSON | nullable，原因/决策摘要 |
| created_at / reviewed_at | UTCDateTime | reviewed_at nullable |

索引 `(task_id, status)`。Approval 是独立审计记录；**仅修改 tasks.status 不构成审批通过**。Policy Engine 必须在审批前后分别进行授权与策略校验。

### workers

| 字段 | 类型 | 约束/说明 |
|---|---|---|
| id | UUID text(32) | PK |
| worker_id | VARCHAR(160) | UNIQUE，Worker 逻辑标识 |
| instance_id | UUID text(32) | NOT NULL, UNIQUE；每次进程启动生成的新实例标识 |
| process_id | INTEGER | nullable；操作系统 PID，不能单独用于确认进程身份 |
| process_started_at | UTCDateTime | nullable；由操作系统进程信息确认的实际启动时间 |
| status | VARCHAR(20) | starting / idle / running / stopping / stopped / error |
| current_task_id | UUID text(32) | nullable, UNIQUE, FK tasks.id, ON DELETE SET NULL；多个空值表示 Worker 当前未关联任务 |
| last_heartbeat | UTCDateTime | nullable |
| started_at | UTCDateTime | nullable；数据库记录的 Worker 启动时间，与操作系统进程启动时间不同 |
| created_at / updated_at | UTCDateTime | NOT NULL |

索引 `last_heartbeat`。`worker_id` 表示逻辑 Worker 身份，`instance_id` 标识一次进程实例。`process_id` 与 `process_started_at` 应组合用于核验操作系统进程身份，避免 PID 复用误判。`started_at` 仅记录数据库侧启动时间，不能替代 `process_started_at`。`current_task_id` 唯一约束保证一个 Task 至多被一条 Worker 记录引用；SQLite 允许多个 NULL。该约束不保证 Task 状态与 Worker 记录一致。过期心跳只表示数据库记录过时；异常恢复仍需检查 Worker 及其子进程身份和存活状态。

## 4. 外键、删除与事务策略

- 除 Worker 当前任务外，历史关系均采用 `ON DELETE RESTRICT`，避免删除用户、项目、会话或 Task 级联抹除审批和事件审计。
- User 使用 `status=disabled`；Project 使用 `status=archived`；Session/AgentSession/Task 使用终态保存历史。
- Task Event 与 Approval 不随任务删除；默认不提供业务物理删除流程。
- SQLite 每个连接启用 `foreign_keys=ON`、`busy_timeout=5000`；沿用 `journal_mode=delete`，本阶段不启用 WAL。
- 多行业务状态操作需由后续 Service 放在同一事务中；本阶段不实现状态机。

## 5. 时间与 JSON

- Python 写入使用带时区 `datetime`，规范到 UTC。
- SQLite `DATETIME` 不保留时区；自定义 `UTCDateTime` 以无时区 UTC 文本存储，读取时恢复 `timezone.utc` aware datetime。拒绝无时区 Python datetime 输入，防止本地时区误写。
- SQLAlchemy `JSON` 在 SQLite 中以 JSON 文本保存。用于低频扩展字段，不用于状态、用户、路径、时间、索引或审批核心筛选字段。

## 6. 认证、授权、审批职责

`user_identities` 仅关联认证主体，不是完整认证实现。Authentication 验证入口凭据并解析内部 user；Authorization 由统一 Policy Engine 判定访问和操作权限；Approval 记录受策略要求的人工决策。用户停用、项目白名单、工具策略与审批结果均应由后续应用层综合判断。

## 7. 后续扩展

- 项目授权规则和入口角色后续由 Policy Engine 的正式策略存储方案决定；本次不复活旧 `permissions` 表。
- 任务事件需进一步明确大小上限、分页游标、保留时间和可归档介质。
- Worker 心跳间隔、失联阈值和重启协调属于 Worker 阶段设计。
- SQLite UUID 索引体积可接受；若将来迁移到 PostgreSQL，UUID 类型可映射成原生 UUID 而保持 Python API 不变。
