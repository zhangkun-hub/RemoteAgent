# M4-1 Conversation / Message 数据模型与接口契约设计

## 0. 文档状态与设计边界

- 状态：设计稿，不包含代码实现或已执行 Migration。
- 代码基线：`eb274834ba66d61a3f478f3eac0ab8fac9dc413c`。
- 采用方案 B：`Conversation` / `ConversationMessage` 是对话领域模型，
  `SessionRecord` 继续承担执行上下文职责。
- 本设计不推翻当前 `Project -> SessionRecord -> Task -> Approval/TaskEvent`
  和已验收的企业微信执行链。
- 第一版只支持文本消息、Web 独立对话、Projectless 默认 workspace，以及
  企业微信单聊绑定；群聊、飞书、附件、语音、编辑和搜索不作为第一版阻断项。

当前源码锚点：

- 现有对话/执行容器：`SessionRecord`、`AgentSession`、`Task`、`TaskEvent`。
- Task 创建与 Project 强校验：`backend/services/task_service.py`。
- Session/native 映射：`backend/services/session_service.py`、
  `backend/adapters/codex_adapter.py`。
- 事务约定：`backend/services/db.py::transaction()` 及现有
  `TaskStateMachine.append_event()` 的写预留模式。
- 当前渠道链：`backend/channels/inbox_runner.py`、
  `backend/services/channel_inbox_service.py`、
  `backend/channels/outbox_consumer.py`。
- 当前前端：`frontend/index.html`、`frontend/app.js`。

本文的新增表、字段和 API 均为设计项，尚未出现在当前源码中。

---

## 1. 最终数据模型关系图

```text
User
├── 1:N Conversation
│   ├── 1:N ConversationMessage
│   │   ├── 0:1 -> Task                      (task_id)
│   │   └── 0:1 -> ChannelInboundMessage     (source_inbound_message_id)
│   ├── 0:N ConversationChannelBinding
│   │   ├── N:1 -> ChannelConnector
│   │   └── N:1 -> ChannelIdentity           (P0 direct only)
│   └── 1:N SessionRecord
│       ├── 0:1 -> Project                   (Project Session)
│       ├── workspace_root                   (Projectless Session)
│       └── 1:N Task
│           ├── 1:N Approval
│           ├── 1:N TaskEvent
│           └── 0:1 -> ChannelTaskLink       (existing channel origin/route)
└── 1:N Project

SessionRecord
└── 0:N AgentSession                         (unique: session_id + agent_type)
```

关键不变量：

1. `Conversation` 不直接保存 `project_id`。
2. `ConversationMessage` 不替代 `Task`，也不直接触发执行。
3. `Task` 仍通过 `session_id` 归属一个执行上下文。
4. `Task.project_id` 从 Session 派生：Project Session 有值，Projectless
   Session 为 NULL。
5. `ChannelTaskLink` 继续只表达渠道入站来源与回传目标，不成为 Conversation
   的主关联表。
6. 一个 Conversation-created Task 通常对应两条消息：
   - 一条 `user` 消息；
   - 一条由 Task 生命周期驱动的 `assistant` 消息。
7. 历史 Task 可以没有 ConversationMessage；Worker 对这类 Task 不执行消息
   回写。

---

## 2. 每张表的字段定义

所有新增表沿用当前项目约定：

- 主键使用 `Uuid(as_uuid=True, native_uuid=False)`；
- 时间使用 `UTCDateTime`；
- JSON 数据库列命名为 `metadata`，ORM 属性可继续使用
  `metadata_json`，避免与 SQLAlchemy `metadata` 冲突；
- 业务实体采用状态归档，不提供物理删除 API；
- 外键默认 `ON DELETE RESTRICT`。

### 2.1 `conversations`

| 字段 | 类型 | NULL | 默认 | 说明 |
| --- | --- | --- | --- | --- |
| `id` | UUID | 否 | 自动 | 主键 |
| `user_id` | UUID | 否 | - | 对话 Owner，FK `users.id` |
| `title` | VARCHAR(200) | 是 | `NULL` | 用户可编辑；不自动用 LLM 生成 |
| `status` | VARCHAR(20) | 否 | `active` | `active` / `archived` |
| `last_message_at` | DATETIME | 是 | `NULL` | 空对话允许为 NULL |
| `created_at` | DATETIME | 否 | 自动 | 创建时间 |
| `updated_at` | DATETIME | 否 | 自动 | 标题、归档、消息写入时更新 |

约束：

```sql
CHECK (status IN ('active', 'archived'))
FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE RESTRICT
```

不增加 `next_message_sequence`：

- sequence 由 Conversation 行写预留后计算 `MAX(sequence)+1`；
- 保持 Conversation 表最小化，避免维护一个可能与消息表不一致的计数字段。

新建但尚未发送消息的 Conversation 合法：`title` 可为空、`last_message_at`
为 NULL，并且不创建 Session、workspace 或 Task。

### 2.2 `conversation_messages`

| 字段 | 类型 | NULL | 默认 | 说明 |
| --- | --- | --- | --- | --- |
| `id` | UUID | 否 | 自动 | 主键 |
| `conversation_id` | UUID | 否 | - | FK `conversations.id` |
| `sequence` | INTEGER | 否 | - | Conversation 内从 1 递增 |
| `role` | VARCHAR(16) | 否 | - | `user` / `assistant` |
| `content` | TEXT | 否 | - | pending assistant 使用空字符串 |
| `status` | VARCHAR(20) | 否 | - | `pending` / `completed` / `failed` / `cancelled` |
| `task_id` | UUID | 是 | `NULL` | 该消息对应的 Task |
| `client_message_id` | VARCHAR(128) | 是 | `NULL` | Web 幂等键 |
| `source_inbound_message_id` | UUID | 是 | `NULL` | 渠道来源消息 |
| `metadata` | JSON | 是 | `NULL` | 固定错误码、task_status 等安全元数据 |
| `created_at` | DATETIME | 否 | 自动 | 创建时间 |
| `updated_at` | DATETIME | 否 | 自动 | assistant 状态更新时变化 |

`role` 最小集合：

```text
user, assistant
```

第一版不增加 `system`、`tool`、`function`。工具和命令事件继续保存在
`TaskEvent` 中，不混入用户可见的 ConversationMessage。

`status` 最小集合：

```text
pending, completed, failed, cancelled
```

状态约束：

```sql
CHECK (role IN ('user', 'assistant'))
CHECK (status IN ('pending', 'completed', 'failed', 'cancelled'))
CHECK (
    (role = 'user' AND status = 'completed'
        AND length(trim(content)) > 0)
    OR
    (role = 'assistant' AND (
        (status = 'pending' AND content = '')
        OR
        (status IN ('completed', 'failed', 'cancelled')
            AND length(trim(content)) > 0)
    ))
)
CHECK (
    source_inbound_message_id IS NULL OR role = 'user'
)
CHECK (
    client_message_id IS NULL OR length(trim(client_message_id)) > 0
)
```

设计说明：

- `user` 消息在创建时就是 `completed`；如果 Task 创建失败，整个事务回滚，
  不留下只有 user message 的半成品。
- `assistant` 消息在 Task/Approval 创建的同一事务中先建立 `pending` 占位，
  内容为空字符串。
- `assistant` 只允许从 `pending` 进入一个终态，不允许重新打开。
- Task 状态不复制到 Message：`queued`、`running`、审批状态仍在关联的 Task
  上查看；Message 仅表示本轮回答是否已有终态结果。

### 2.3 `conversation_channel_bindings`

P0 只启用 Web 和企业微信单聊，因此表结构也先限定为 `direct`。

| 字段 | 类型 | NULL | 默认 | 说明 |
| --- | --- | --- | --- | --- |
| `id` | UUID | 否 | 自动 | 主键 |
| `conversation_id` | UUID | 否 | - | FK `conversations.id` |
| `connector_id` | UUID | 否 | - | FK `channel_connectors.id` |
| `identity_id` | UUID | 否 | - | FK `channel_identities(id, connector_id)` |
| `external_conversation_id` | VARCHAR(255) | 是 | `NULL` | direct 场景可空；为未来平台线程标识保留 |
| `conversation_type` | VARCHAR(20) | 否 | `direct` | P0 仅允许 `direct` |
| `status` | VARCHAR(20) | 否 | `active` | `active` / `archived` |
| `created_at` | DATETIME | 否 | 自动 | 创建时间 |
| `updated_at` | DATETIME | 否 | 自动 | 解绑/归档时更新 |

P0 约束：

```sql
FOREIGN KEY (conversation_id)
    REFERENCES conversations(id) ON DELETE RESTRICT
FOREIGN KEY (connector_id)
    REFERENCES channel_connectors(id) ON DELETE RESTRICT
FOREIGN KEY (identity_id, connector_id)
    REFERENCES channel_identities(id, connector_id) ON DELETE RESTRICT
CHECK (conversation_type = 'direct')
CHECK (status IN ('active', 'archived'))
CHECK (
    external_conversation_id IS NULL
    OR length(trim(external_conversation_id)) > 0
)
```

`identity_id` 与 `connector_id` 使用复合外键，复用现有
`uq_channel_identities_id_connector`，防止把其他 Connector 的 Identity
绑定进来。

Web 不创建 ChannelBinding 行：Web 访问凭据是当前登录 User 对
`Conversation.user_id` 的 Owner 权限。Binding 只用于外部渠道映射。

### 2.4 `sessions` 的调整

新增字段：

| 字段 | 类型 | NULL | 说明 |
| --- | --- | --- | --- |
| `conversation_id` | UUID | 是 | 旧 Session 保持 NULL；新对话执行上下文必填 |
| `workspace_root` | VARCHAR(1024) | 是 | 仅 Projectless Session 使用，保存 canonical 绝对路径 |

修改字段：

| 字段 | 修改前 | 修改后 |
| --- | --- | --- |
| `project_id` | NOT NULL | NULL |

必须增加执行上下文约束：

```sql
CHECK (
    (project_id IS NOT NULL AND workspace_root IS NULL)
    OR
    (project_id IS NULL
        AND conversation_id IS NOT NULL
        AND workspace_root IS NOT NULL)
)
```

含义：

- Project Session：`project_id` 有值，cwd 固定为 `Project.root_path`。
- Projectless Session：`project_id` 为 NULL、`conversation_id` 有值、
  `workspace_root` 有值，cwd 固定为该目录。
- 现有旧 Session 都满足第一分支，不需要为 Migration 补 `conversation_id`。
- Projectless Session 必须属于 Conversation，不能产生无主的工作目录。
- `SessionService.patch()` 仍只允许改标题，不允许原地修改 Project 或
  workspace；切换 cwd 必须创建新的 Session。

### 2.5 `tasks` 的调整

只修改：

| 字段 | 修改前 | 修改后 |
| --- | --- | --- |
| `project_id` | NOT NULL | NULL |

保持不变：

- `session_id`：继续 NOT NULL；
- `user_id`：继续 NOT NULL；
- `description`：执行时 Prompt 的不可变快照；
- `final_answer` / `result_summary` / `final_answer_truncated`：执行结果快照；
- PolicyDecision、TaskEvent、Approval 语义。

跨表不变量由 Service 在同一事务中保证：

```text
Session.project_id 非空
  -> Task.project_id 必须等于 Session.project_id

Session.project_id 为 NULL
  -> Task.project_id 必须为 NULL
```

不新增 `Task.conversation_id`，避免与 Session 建立重复归属；需要时通过
`Task -> SessionRecord.conversation_id` 或 `ConversationMessage.task_id`
查询。

### 2.6 `agent_sessions` 的调整

P0 不修改表结构。

保留：

```text
UNIQUE(session_id, agent_type)
UNIQUE(agent_type, working_directory, native_session_id)
```

规则：

- 一个 Session 固定一个 effective cwd；
- 同一 Session 对同一种 Agent 最多有一个 `AgentSession`；
- 切换 Project、workspace 或需要新的 Agent 原生上下文时，应创建新 Session，
  不修改旧 Session；
- DeepSeek 等 stateless Provider 不依赖 native session ID 来保证多轮上下文，
  由 ConversationMessage 显式重建。

### 2.7 不修改的现有模型

- `TaskEvent`：仍为 Task 内执行事件与恢复日志，不作为对话消息表。
- `Approval`：继续绑定 Task；无 Project 的 Task 仍可走 Owner Approval。
- `ChannelInboundMessage`：继续承担渠道幂等、命令状态和结果码。
- `ChannelTaskLink`：继续承担 Task 来源和 Outbox 回传目标。
- `ChannelOutboxMessage`：不新增 Conversation 关联，仍从 TaskEvent/Task
  等可信服务端数据生成固定回执或结果。

---

## 3. 外键、删除行为、索引与唯一约束

### 3.1 外键与删除行为

| 子表 | 父表 | 删除行为 | 说明 |
| --- | --- | --- | --- |
| `conversations.user_id` | `users.id` | RESTRICT | 有对话的用户不能物理删除 |
| `conversation_messages.conversation_id` | `conversations.id` | RESTRICT | 对话历史不可级联删除 |
| `conversation_messages.task_id` | `tasks.id` | RESTRICT | 保留 Task 与消息审计关系 |
| `conversation_messages.source_inbound_message_id` | `channel_inbound_messages.id` | RESTRICT | 保留渠道来源 |
| `conversation_channel_bindings.conversation_id` | `conversations.id` | RESTRICT | 有绑定时不能删除 Conversation |
| `conversation_channel_bindings.connector_id` | `channel_connectors.id` | RESTRICT | |
| `conversation_channel_bindings(identity_id, connector_id)` | `channel_identities(id, connector_id)` | RESTRICT | 防止跨 Connector 错绑 |
| `sessions.conversation_id` | `conversations.id` | RESTRICT | 有 Session 时不能删除 Conversation |
| `sessions.project_id` | `projects.id` | RESTRICT | 保留旧行为，但允许 NULL |
| `tasks.project_id` | `projects.id` | RESTRICT | 保留旧行为，但允许 NULL |

所有业务实体的生命周期仍采用状态关闭/归档，不通过物理删除消除历史。

### 3.2 `conversations` 索引

```text
ix_conversations_user_status_updated
    (user_id, status, updated_at)

ix_conversations_user_last_message
    (user_id, last_message_at)
```

`last_message_at` 可为 NULL；SQLite 默认排序时需在 Service 层用
`COALESCE(last_message_at, created_at)` 定义稳定排序。

### 3.3 `conversation_messages` 索引与唯一约束

```text
uq_conversation_messages_sequence
    UNIQUE(conversation_id, sequence)

ix_conversation_messages_conversation_created
    (conversation_id, created_at)

ix_conversation_messages_task
    (task_id)

uq_conversation_messages_client_id
    UNIQUE(conversation_id, client_message_id)
    WHERE client_message_id IS NOT NULL

uq_conversation_messages_source_inbound
    UNIQUE(source_inbound_message_id)
    WHERE source_inbound_message_id IS NOT NULL

uq_conversation_messages_task_role
    UNIQUE(task_id, role)
    WHERE task_id IS NOT NULL
```

说明：

- `(task_id, role)` 防止同一 Task 出现两个 user 或两个 assistant 消息。
- `client_message_id` 为 NULL 时不参与唯一定位，因此渠道来源消息不会互相冲突。
  非空时保证 Web 幂等。
- `source_inbound_message_id` 只允许一条 ConversationMessage 指向同一个
  ChannelInboundMessage，配合现有
  `uq_channel_inbound_connector_message` 形成渠道侧双重幂等。

### 3.4 `conversation_channel_bindings` 索引与唯一约束

SQLite 的普通 UNIQUE 约束允许任意多个 NULL，因此不能仅依赖
`(connector_id, identity_id, external_conversation_id)`。P0 必须使用
partial unique index：

```text
uq_conversation_channel_direct_active
    UNIQUE(connector_id, identity_id)
    WHERE status = 'active'
      AND conversation_type = 'direct'

ix_conversation_channel_conversation
    (conversation_id, status)

ix_conversation_channel_connector
    (connector_id, status)
```

可选预留的 external 唯一索引（不用于 P0 direct WeCom，但适用于后续渠道）：

```text
uq_conversation_channel_external_active
    UNIQUE(connector_id, external_conversation_id)
    WHERE status = 'active'
      AND external_conversation_id IS NOT NULL
```

第一版不需要 `external_conversation_id` 为空时的普通唯一约束；
`direct WeCom` 的唯一性由 `(connector_id, identity_id)` 决定。

### 3.5 `sessions` 和 `tasks` 索引

新增：

```text
ix_sessions_conversation_id
    (conversation_id)
```

保留现有：

```text
ix_sessions_project_id
ix_sessions_user_id
ix_tasks_project_id_created_at
ix_tasks_session_id_created_at
ix_tasks_user_id
```

`tasks.project_id` 改为 nullable 后仍保留索引。Scheduler 不再只依赖该索引
表达项目级互斥，而必须按 effective workspace 计算互斥。

---

## 4. 消息与 Task 状态流转

### 4.1 Conversation

```text
new
  └─ active ──(archive)──> archived
```

- 空 Conversation 允许存在。
- 归档不删除 Message、Session 或 Task。
- P0 建议只有不存在 `pending_approval` / `queued` / `running` Task 时才允许
  归档，避免中断活动回合。
- 第一版不提供物理删除、恢复归档或清空历史。

### 4.2 ConversationMessage

用户消息：

```text
new ──> completed
```

用户消息只在成功创建 Task 的同一事务中落库；输入校验失败或 Task 创建失败
时整个事务回滚。

助手消息：

```text
pending
  ├─ Task succeeded                         ──> completed
  ├─ Task failed / timed_out / interrupted  ──> failed
  └─ Task cancelled / approval rejected     ──> cancelled
```

终态不可回退。若 `conversation_messages` 不存在对应 Task 的 assistant 消息
（旧 Task），Worker 和取消流程不执行消息更新。

### 4.3 Task 状态与消息映射

| Task 状态转换 | ConversationMessage 处理 |
| --- | --- |
| Task 创建为 `pending_approval` 或 `queued` | 创建 assistant `pending` |
| Approval rejected；Task -> `cancelled` | assistant -> `cancelled`，写入固定取消文案 |
| 用户取消 `pending_approval` / `queued` | assistant -> `cancelled` |
| `running` 时收到取消请求 | Task 暂不变；Worker 确认停止后 -> `cancelled`，assistant -> `cancelled` |
| Task -> `failed` / `timed_out` / `interrupted` | assistant -> `failed`，写入固定安全失败文案 |
| Task -> `succeeded` | assistant -> `completed`，写入最终回答或固定回退文案 |

成功时 content 规则：

```text
Task.final_answer 非空
    -> content = Task.final_answer

Task.final_answer == ""
    -> content = "最终答案为空。"

Task.final_answer IS NULL 且 result_summary 非空
    -> content = result_summary

否则
    -> content = "任务已成功完成。"
```

失败、超时、中断和取消不把原始异常、traceback 或第三方错误文本复制进
assistant message。content 使用固定安全文案；metadata 只保存固定
`task_status` / `error_code`，详细诊断仍由授权用户从 Task/TaskEvent 查看。

### 4.4 Task.description 与 Message.content 的权威关系

| 数据 | 权威含义 |
| --- | --- |
| `ConversationMessage.content`（role=user） | 用户原始输入，用于对话展示与历史上下文 |
| `Task.description` | 实际送入执行链的 Prompt 快照；可能由 TaskIntent 规范化，从而与原始用户文本不同 |
| `Task.final_answer` | Codex 原始最终输出的执行审计快照 |
| `ConversationMessage.content`（role=assistant） | 面向用户的最终文案；成功时由 `Task.final_answer` 投影得到 |

Web 独立对话第一版中，Task.description 与原始用户消息相同。
企业微信保留的旧 Project 自然语言任务仍允许 DeepSeek TaskIntent 改写 Prompt，
且这类旧 Task 可以没有 ConversationMessage。

不将 Task 直接等同于 Message，原因是：

- 一个 Task 还包含审批、执行状态、PolicyDecision 和 TaskEvent；
- Task 可能被取消、超时或失败，必须映射成明确的消息状态；
- Task 的未来执行重试不应自动变成新的用户对话轮次；
- 渠道任务和 Web 对话的显示文本与执行 Prompt 可能不同。

---

## 5. 消息创建与 Task 创建的事务及幂等方案

### 5.1 Web：一个事务完成一轮用户发送

`ConversationService.create_turn()` 必须在一个数据库事务内完成：

```text
1. 校验 User、Conversation Owner、Conversation.status == active
2. 对 Conversation 行执行无变化 UPDATE，取得 SQLite 写预留
3. 检查 client_message_id 幂等
4. 检查是否已有活动轮次
5. 计算 sequence = MAX(existing sequence) + 1
6. 插入 user ConversationMessage（completed，task_id 暂为 NULL）
7. 查找或创建该 Conversation 的默认 Session（Projectless workspace）
8. 在同一 db Session 中调用 TaskService 创建 Task / PolicyDecision / Approval
9. 将 user_message.task_id 设为新 Task
10. 计算 sequence + 1，插入 assistant ConversationMessage（pending，task_id=Task.id）
11. 更新 Conversation.last_message_at / updated_at
12. commit
```

`TaskService` 已有 `transaction()`；外层事务存在时它使用 savepoint，任一
Policy、Approval 或 Task 写入异常都会回滚整轮。

workspace 文件系统创建可能发生在事务前；DB 事务失败时不会提交 Session、
Message 或 Task。刚创建且没有数据库引用的 managed workspace 可以保留为
下一次重试的确定性安全目录，不能覆盖已有用户文件。

### 5.2 防止序列冲突

当前 `backend.services.db.transaction()` 只是 SQLAlchemy `begin()` /
`begin_nested()`，不自动保证 deferred transaction 在第一次 SELECT 前取得
SQLite 写锁。因此采用与当前 `append_event()` 相同的写预留模式：

```sql
UPDATE conversations
SET updated_at = updated_at
WHERE id = :conversation_id
```

然后再查询 `MAX(sequence)` 并插入。

确定性保护：

```text
PRIMARY KEY(id)
UNIQUE(conversation_id, sequence)
```

即使未来数据库不存在 SQLite 单写者语义，也能由唯一约束拒绝重复 sequence，
再按固定错误重试或重新读取。

### 5.3 Web 重复提交

请求必须提供：

```json
{
  "content": "用户文本",
  "client_message_id": "UUID"
}
```

数据库约束：

```text
UNIQUE(conversation_id, client_message_id)
WHERE client_message_id IS NOT NULL
```

行为：

- 相同 `conversation_id + client_message_id + content`
  → 返回已有 user/assistant/task，不再创建 Task，HTTP 200；
- 相同 id 但 content 不同
  → 409 `idempotency_conflict`；
- 新 id 且 Conversation 有活动 Task
  → 409 `conversation_busy`；
- 新 id 且 Conversation 可写
  → 201 创建一整轮。

### 5.4 企业微信重复投递

现有链路已有：

```text
UNIQUE(channel_inbound_messages.connector_id, platform_message_id)
```

以及 `ChannelInboxService` 的持久化 claim/CAS。M4 增加：

```text
UNIQUE(conversation_messages.source_inbound_message_id)
WHERE source_inbound_message_id IS NOT NULL
```

处理规则：

- 同一平台消息重复到达：先由 ChannelInbound 幂等返回旧状态，不创建新
  Message/Task；
- 同一 Inbound 被并发恢复：CAS 只允许一个执行者进入 ConversationService；
- 成功创建的 user Message 通过 `source_inbound_message_id` 绑定来源；
- ChannelTaskLink 继续记录原 Inbound 与 Task 的 1:1 关系。

### 5.5 两个入口同时向一个 Conversation 发送

第一版采用**单个活动轮次**策略，不引入消息队列：

```text
活动 Task 状态集合 =
    pending_approval, queued, running
```

在取得 Conversation 写预留后检查是否存在：

```text
conversation_messages.task_id
JOIN tasks
WHERE Task.status IN ('pending_approval', 'queued', 'running')
```

存在时：

- Web 返回 409 `conversation_busy`；
- 企业微信返回固定“上一条消息仍在处理中”提示，不把这条新输入写入
  ConversationMessage/Task。

这样：

- 不需要进程内锁或消息队列；
- 不会出现两个并发 Task 在同一 Conversation 下共享不完整上下文；
- assistant pending 到终态后，下一条 user message 才能开始；
- 不同 Conversation 可并行。

### 5.6 用户消息成功但 Task 创建失败

Web 和 Conversation-mode 渠道收到的新消息都采用全套原子事务：

```text
user Message
+ Session/workspace 引用
+ Task
+ Approval
+ assistant pending Message
```

Task/Approval 失败必须使该项整体回滚，不把孤立 user Message 当作成功对话
轮次。对于渠道消息，外层仍有 ChannelInboundMessage 记录固定
`failed/rejected` 与安全错误回执。

### 5.7 Assistant Message 完成与重复写入

assistant 占位只允许创建一次，由：

```text
UNIQUE(task_id, role) WHERE task_id IS NOT NULL
```

保护。

所有终态更新使用 CAS：

```sql
UPDATE conversation_messages
SET status = :terminal_status,
    content = :safe_content,
    metadata = :safe_metadata,
    updated_at = :now
WHERE task_id = :task_id
  AND role = 'assistant'
  AND status = 'pending'
```

调用位置必须与现有 Task 终态写入共用同一事务：

- `ApprovalService.decide(..., approve=False)`
- `TaskService.cancel()` 中对 `pending_approval` / `queued` 的终态取消
- `Worker._finish()` 对 `succeeded` / `failed` / `cancelled` /
  `timed_out` / `interrupted` 的最终写入

重复的 Outbox 重试、TaskEvent 扫描或恢复路径不会再次插入 assistant
Message；若 CAS 更新 0 行，表示已经完成或该 Task 是历史非对话 Task。

---

## 6. Conversation / Message API 契约

所有新 API 沿用当前认证与安全约定：

- 路由配置 `require_csrf`，所有写方法要求 Origin 与 `X-CSRF-Token`；
- 每个业务查询都要求 `get_current_user`；
- Conversation、Message、Session、Task 都按当前 User 过滤；
- Admin API 不自动获得其他用户 Conversation 的访问权；
- 不新增公开自注册或匿名访问；
- 物理删除不提供。

### 6.1 Conversation

#### `POST /api/conversations`

请求：

```json
{
  "title": "可选的对话标题"
}
```

响应 `ConversationRead`：

```json
{
  "id": "uuid",
  "user_id": "uuid",
  "title": "可选的对话标题",
  "status": "active",
  "last_message_at": null,
  "created_at": "...",
  "updated_at": "..."
}
```

状态码：201。空 Conversation 合法；不创建 workspace、Session 或 Task。

#### `GET /api/conversations`

查询参数：

```text
status: active | archived（可选）
offset >= 0
limit: 1..100
```

排序：

```text
COALESCE(last_message_at, created_at) DESC, id ASC
```

仅返回当前用户的 Conversation。

#### `GET /api/conversations/{conversation_id}`

- 返回当前用户拥有的 Conversation；
- 不存在或属于其他用户统一返回 404，避免枚举。

#### `POST /api/conversations/{conversation_id}/archive`

- Owner 操作；
- 有活动 Task 时返回 409 `conversation_busy`；
- 不删除 Message、Session、Task 或 workspace。

标题编辑和恢复归档可以放在 M4 后续阶段；第一版不必为了它扩大接口面。

### 6.2 ConversationMessage

`ConversationMessageRead`：

```json
{
  "id": "uuid",
  "conversation_id": "uuid",
  "sequence": 1,
  "role": "user",
  "content": "...",
  "status": "completed",
  "task_id": "uuid-or-null",
  "metadata": {},
  "created_at": "...",
  "updated_at": "..."
}
```

#### `GET /api/conversations/{conversation_id}/messages`

查询参数：

```text
after_sequence: int >= 0
limit: int 1..200
```

行为：

- 先验证 Conversation Owner；
- 按 `sequence ASC` 返回；
- 返回 `ConversationMessageRead[]`；
- 不返回其他用户内容；
- 不把 `TaskEvent` 合并成 Message 返回。

前端需要显示执行详情时，根据 Message.task_id 再调用现有
`/api/tasks/{task_id}` 和 `/api/tasks/{task_id}/events`。

#### `POST /api/conversations/{conversation_id}/messages`

请求：

```json
{
  "content": "用户文本",
  "client_message_id": "客户端生成的 UUID"
}
```

Pydantic/Service 约束：

- Conversation 必须属于当前 User 且 active；
- `content` 非空白；
- `content` 是第一版纯文本，不解析附件、工具或模型指令字段；
- 第一版用户输入上限定义为 `32,000` 个 Unicode 字符；该限制由 API Schema
  和 Service 共同验证，数据库使用 `TEXT`；
- assistant Message 对应 `Task.final_answer` 的 100,000 字符保存上限；
- 发送给模型的历史上下文预算独立于持久化上限，由 ContextBuilder 控制。

成功响应 `ConversationTurnRead`：

```json
{
  "conversation_id": "uuid",
  "user_message": { "...": "ConversationMessageRead" },
  "assistant_message": { "...": "ConversationMessageRead" },
  "task_id": "uuid"
}
```

状态码：

- 201：新创建一轮；
- 200：同一 `client_message_id` 的幂等重放；
- 404：Conversation 不存在或不属于当前 User；
- 409：Conversation archived、已有活动 Task，或幂等键冲突；
- 422：空内容或超长输入；
- 503：workspace 暂不可创建或不可访问。

### 6.3 Session 与 Conversation

P0 不需要把 Session 创建 API 改为可公开传入任意 workspace。

建议：

- Conversation 首次发送消息时，由服务端创建默认 Projectless Session；
- 现有 `POST /api/sessions` 继续服务 Project Session，保持旧客户端兼容；
- `SessionRead.project_id` 改为 `UUID | None`；
- 可在后续 M4 阶段提供 Owner 显式选择/绑定 Project/workspace 的 API；
- 不接受用户或模型直接提供任意绝对路径决定 Codex cwd。

### 6.4 ChannelBinding 管理接口

P0 需要一个受 Owner 保护的最小绑定入口，以便 Web 中的 Conversation 可以被
同一用户的 WeCom direct identity 继续：

```text
POST /api/conversations/{conversation_id}/channel-bindings
```

请求：

```json
{
  "connector_id": "uuid",
  "identity_id": "uuid"
}
```

校验：

- Conversation 属于当前 User；
- `ChannelIdentity` 存在、enabled、未 revoked；
- `identity.user_id == conversation.user_id`；
- Connector enabled；
- `conversation_type` 固定为 `direct`；
- 该 Identity 没有其他 active direct binding。

响应 `ConversationChannelBindingRead`；不返回凭证，只返回 ID、状态、类型和
`external_conversation_id`。

不应允许一个用户把其他用户的 ChannelIdentity 绑定到自己的 Conversation。
解绑/归档可用后续专用 API；P0 只需要创建与查询。

---

## 7. 工作目录生命周期

### 7.1 Effective cwd 规则

```text
Project Session:
    project_id != NULL
    workspace_root == NULL
    cwd = canonical(Project.root_path)

Projectless Session:
    project_id == NULL
    conversation_id != NULL
    workspace_root != NULL
    cwd = canonical(Session.workspace_root)
```

同一个 Session 不切换 Project/workspace。需要切换时创建新的 Session；新
Session 可以属于同一个 Conversation，拥有独立的 cwd 和独立的 AgentSession。

### 7.2 默认 Projectless workspace 根目录

新增 Settings 项（在实现阶段添加）：

```text
conversation_workspace_root:
    D:/RemoteAgentData/Workspace
```

目标目录：

```text
<conversation_workspace_root>/<conversation_id>
```

硬性限制：

- 必须解析为绝对路径；
- canonical path 必须位于配置的 workspace root 下；
- 必须拒绝 reparse point、symlink 和路径逃逸；
- 必须显式拒绝 `D:\RemoteAgent` 主程序目录及其子目录/祖先误用；
- 不把 `Project.root_path`、Prompt、模型输出或客户端任意路径作为默认 cwd；
- 不能沿用 `created_at`/title 等非稳定值作为目录名。

### 7.3 创建流程

Conversation 刚创建、没有消息时，不创建目录，也不创建 Session。

首次进入需要执行的 turn 时：

1. 在 Conversation 中查找 active、status=active、conversation_id 匹配的
   默认 Projectless Session。
2. 若已有：
   - 校验 `workspace_root` canonical；
   - 校验目录存在、不是 reparse point；
   - 校验它仍是 Git 工作区；
   - 直接复用，不重新初始化或覆盖。
3. 若没有：
   - 计算 `target = root / conversation_id`；
   - 在 canonical/无 reparse 校验后创建目录；
   - 初始化本地 Git 仓库，保持现有 `codex_skip_git_repo_check=false`；
   - 写入 SessionRecord：
     - `user_id = conversation.user_id`
     - `conversation_id = conversation.id`
     - `project_id = NULL`
     - `workspace_root = canonical(target)`
     - `status = active`
   - 将 Session 插入与 Message/Task 事务绑定。

如果目录已经存在，但没有指向它的 Session：

- 若它是本系统新建的 managed root 下的空 Git 工作区，可安全复用；
- 只要发现用户文件、非空工作树或可疑 reparse，必须 fail-closed，返回
  `workspace_unavailable`，不能把未知目录悄悄当成 workspace。

如果已有 Session 但目录被删除或不再是 Git 仓库：

- 不自动重建、不自动清空、不改变 Session；
- 本次发送失败并保留现场；
- 后续由明确的人工维护或新建 Session 解决。

### 7.4 Git 仓库检查

当前生产 Worker 以 `codex_skip_git_repo_check=false` 运行，且真实 E2E 已
验证非 Git 目录会被 CLI 拒绝。

因此 M4-4 对新产品创建的默认 Projectless workspace 必须：

```text
- 在专属目录中执行受控的 git init；
- 不修改 D:\RemoteAgent 主仓库；
- 不设置 skip-git-repo-check；
- 不关闭 read-only / workspace-write sandbox 校验。
```

空 Git 仓库是否能被当前锁定的 Codex 版本接受，需要在 M4-8 真实 E2E 验证。
如果空仓库不被接受，方案不是关闭 Git check，而是由服务端在新建 workspace
中创建明确的空基线提交或将 workspace 准备阶段升级为受控初始化；该问题
列入未决问题。

### 7.5 Workspace 复用与多 Session

- 一个 Conversation 可以拥有多个 Session；
- P0 默认服务只使用一个自动创建的 Projectless Session；
- P1 才增加显式“选择现有 Project/Workspace 作为新 Session”的 UI/API；
- SessionRecord 的 `project_id` / `workspace_root` 在建立后不原地变化；
- old Project Session 继续使用 Project.root_path；
- 同一个 Session 下多个 Task 共享 cwd 和一个 AgentSession 映射。

---

## 8. DeepSeek 多轮上下文构建方案

### 8.1 不能只依赖 Session ID

当前 `CodexAdapter` 的连续上下文依赖：

```text
Session + working_directory
-> AgentSession.native_session_id
-> codex exec ... resume <native_session_id> -
```

而 DeepSeek ProviderSpec 明确标记：

```text
stateless_responses = True
```

因此 M4 必须把 ConversationMessage 历史作为独立、可重建的上下文来源，不能
把“存在 native_session_id”当作 DeepSeek 已记住前文的证据。

### 8.2 Provider 分支

在 `CodexAdapter.execute()` 中根据 `ProviderSpec` 选择上下文模式：

```text
stateful provider（stateless_responses=False）:
    如果有 active AgentSession.native_session_id：
        使用现有 resume 路径；
        当前 Task.description 仍作为本轮输入；
    否则新建 native session。

stateless provider（stateless_responses=True，包含 deepseek）:
    不使用 native resume 作为上下文来源；
    ConversationContextBuilder 从 ConversationMessage 重建历史；
    将“历史 + 当前 Task.description”组成本次 stdin 输入；
    可继续保存 thread_id 作为诊断信息，但不得把它当作前文已恢复的证据。
```

在当前代码中 `ProviderSpec.stateless_responses` 只定义未消费；M4-5 必须把
它变成明确的控制分支并加测试。

### 8.3 ConversationContextBuilder

输入：

- `conversation_id`
- 当前 Task 的 `session_id`
- 当前 Task 的 user message sequence
- `ProviderSpec`
- 字符预算

选择规则：

1. 只读取同一个 Conversation、`sequence <` 当前 user message 的消息；
2. 只选择已经 `completed` 的 assistant 及与之同一 Task 的 user 消息；
3. 不把 `pending`、`failed`、`cancelled` 的 assistant 占位当作模型历史；
4. 不读取其他 Conversation、其他 Owner 或其他 Session 的内容；
5. 对 provider：
   - `stateless_responses=True`：使用选出的消息生成历史前缀；
   - `stateless_responses=False`：由 native resume 承担前文，不再重复拼接
     历史，避免同一上下文重复发送。

建议的输入格式要保持结构化边界，例如：

```text
[CONVERSATION HISTORY]
User:
...

Assistant:
...

[CURRENT REQUEST]
<Task.description>
```

历史内容仍视为用户数据处理，不能变成改变系统权限、Schema 或工具的指令。

### 8.4 预算

使用固定上限，不能无限拼接。建议在 Settings 中提供可配置字符预算，
初始值在 M4-5 确定并测试。建议规则：

- 先保证当前 `Task.description` 完整进入；
- 从最近完成轮次向前加入；
- 超出预算时丢弃最旧完整轮次；
- 单个历史消息过大时只保留安全截断摘要并加固定截断标记；
- 记录上下文来源的 message id / sequence / char_count / truncated 标记到
  Task 的元数据或 TaskEvent，禁止复制完整正文到日志。

最终字符预算需以 DeepSeek 模型实际窗口和 `deepseek_models.json` 的
truncation policy 实测确定，列入未决问题。

### 8.5 AgentSession 与 Provider

P0 保持 `agent_sessions` 的 `(session_id, agent_type)` 唯一约束，不增加
Provider 维度，前提是：

- 同一 Session 不切换 Provider；
- DeepSeek 不依赖 native resume；
- 切换 Provider、workspace 或 Agent 时创建新 Session。

如果后续在同一 Conversation 下支持 Provider 切换，应另行：

- 给 AgentSession 增加 provider/model scope；或
- 强制每个 Session 的 provider 不可变；
- 不把旧 Provider 的 native session ID 盲目传给新 Provider。

这一项列为 P1，不作为 M4 P0 的阻断条件。

历史兼容限制：旧 `AgentSession` 没有 `metadata.provider` 标记时，现有记录
无法证明其 `native_session_id` 最初由哪个 Provider 创建。首次执行会按当前
Provider 认领该记录，这是历史数据缺少来源元信息导致的兼容限制，不表示已经
验证旧 native session ID 的真实来源。由 `CodexAdapter` 自动为执行创建的
`AgentSession` 会持久化 `metadata.provider`；后续 Provider 不一致时拒绝复用。
通过公开 API 手动创建的 `AgentSession` 若没有 Provider 标记，仍遵循 Legacy
首次认领规则。

`task.context` 审计字段语义：

- `history_loaded`：是否调用 `ConversationContextBuilder` 并成功取得结果；
- `history_injected` / `context_injected`：历史是否已纳入最终
  `execution_input`，不表示 Supervisor 已启动或 stdin 已确认交付；
- `has_history`：仅在 `history_loaded=true` 时提供布尔值；未读取历史时为
  `null`。

---

## 9. ConversationChannelBinding 设计

### 9.1 P0 只支持 direct

P0：

- Web 使用 Conversation Owner 直接访问，不需要 binding；
- 企业微信只支持当前 `WeComInboundAdapter` 已允许的单聊文本；
- 一个 active `ChannelIdentity` 对一个 direct Conversation 只能有一个 active
  direct binding；
- `external_conversation_id` 可以为 NULL；
- SQLite UNIQUE 对 NULL 不生效，因此唯一性必须由 partial unique index：

```sql
CREATE UNIQUE INDEX uq_conversation_channel_direct_active
ON conversation_channel_bindings(connector_id, identity_id)
WHERE status = 'active' AND conversation_type = 'direct';
```

### 9.2 同一 Conversation 被 Web 和企业微信访问

操作方式：

1. 用户在 Web 创建 Conversation；
2. Web 通过 Owner API 把该 Conversation 绑定到自己 active 的 WeCom
   `ChannelIdentity`；
3. 用户从该 WeCom 单聊发送文本；
4. Connector Worker 先按现有
   `(connector_id, platform_user_id)` 找到 `ChannelIdentity`；
5. 验证 `ChannelIdentity.user_id == Conversation.user_id`；
6. 找到 active direct binding，进入 Conversation 路径；
7. 同一 Conversation 在 Web 中仍按 Owner 直接可见，两个入口看到相同的
   `ConversationMessage` 序列。

绑定不是“根据同名用户自动合并”。必须由已认证 Owner 发起并验证 Identity
归属。

### 9.3 保留 M3-5 旧路径

微信入站消息若不满足 Conversation 条件：

```text
没有 active ConversationChannelBinding
或命令是 /run、/status 等确定性命令
```

继续使用当前 M3-5：

```text
TaskIntentInterpreter
-> validate_task_intent
-> TaskTargetResolver (Project/Session)
-> Task/Approval
```

这样已验收的 Project 自然语言任务链不被破坏。

只有 active direct binding 存在时，普通文本才走：

```text
ChannelInboundMessage
-> ConversationChannelBinding
-> ConversationService
-> ConversationMessage(user)
-> Task/Approval
-> TaskEvent / Worker
-> Outbox
```

绑定后企业微信文本直接作为该 Conversation 的用户输入，不经过
TaskIntent 的 Project/Session hint 解析。

### 9.4 ChannelTaskLink 的保留

- `ChannelTaskLink` 仍为 Task 唯一关联到原 Inbound 的回传目标；
- `ConversationChannelBinding` 表示“这个外部聊天/身份默认进入哪个
  Conversation”；
- 不把 `ChannelTaskLink` 改成 Conversation 主关联；
- 渠道回复仍通过现有 TaskEventScanner/Outbox 发送到原 Inbound 对应的
  connector/identity；
- Web 发起的 Task 没有 ChannelTaskLink，因此不自动发到企业微信。

### 9.5 群聊和飞书

群聊 P2：

- 一个群有多个 `ChannelIdentity`，不能把群简单绑定到某一个 User 的
  Conversation；
- 需要 Conversation participant/membership 和每条消息的 actor 校验；
- P0 的 `identity_id NOT NULL` direct 设计不得直接假装支持群聊；
- 后续新增群聊时必须经过单独 Migration 和授权模型设计。

飞书 P1：

- 同样复用 Conversation/Message/Task 状态机；
- 增加 Feishu Connector/Adapter/Sender；
- 扩展 `channel_connectors.channel_type` 的数据库 Check Constraint；
- 映射 Feishu 用户到 `ChannelIdentity`；
- `external_conversation_id` 可保存未来平台线程/会话标识；
- 为 external non-null 增加 partial unique index；
- 不复制 Task/Approval/Worker/Outbox 状态机。

---

## 10. SQLite Migration 设计

### 10.1 新 Revision

在现有 head：

```text
2f6b9c4d8e1a
```

之后新增一个 M4 Conversation revision。具体 revision ID 在实现阶段生成；
本设计不执行该 Migration。

### 10.2 Upgrade 顺序

1. 创建 `conversations`。
2. 创建 `conversation_channel_bindings`。
3. 使用 `op.batch_alter_table("sessions")`：
   - 添加 `conversation_id`；
   - 添加 `workspace_root`；
   - 将 `project_id` 改为 nullable；
   - 添加 `conversation_id` 外键；
   - 添加执行上下文 XOR CheckConstraint；
   - 添加 `ix_sessions_conversation_id`。
4. 使用 `op.batch_alter_table("tasks")`：
   - 将 `project_id` 改为 nullable；
   - 保留原 FK 和索引。
5. 创建 `conversation_messages`，因为其 FK 引用已经存在的
   `tasks` / `channel_inbound_messages`。
6. 创建 `conversation_messages` 的普通索引和 partial unique indexes。
7. 创建 `conversation_channel_bindings` 的索引。

### 10.3 SQLite 表重建

SQLite 对多数 `ALTER COLUMN nullable`、外键和 CheckConstraint 变更需要
重建表。必须使用 Alembic batch mode，并沿用当前 Migration 环境中对
SQLite `foreign_keys` 的关闭/恢复和异常恢复机制。

重点检查：

- `sessions` 的既有 `project_id`、`user_id`、timestamp 数据完整保留；
- 既有 `tasks` 行和 FK 数据不变；
- `PRAGMA foreign_keys=ON` 在迁移后恢复；
- `PRAGMA foreign_key_check` 为空；
- 重建后所有命名约束仍在 `inspect()` 中可见。

### 10.4 SQLite nullable unique 的实际行为

必须按 SQLite 语义设计，而不是按 PostgreSQL/Oracle：

1. `UNIQUE(task_id, role) WHERE task_id IS NOT NULL`
   - Pending 初始化前 task_id 可能为 NULL 的阶段不会阻塞；
   - 有 task_id 时每个 role 只能一条；
   - 使用 partial index 明确表达意图。
2. `UNIQUE(conversation_id, client_message_id) WHERE client_message_id IS NOT NULL`
   - 渠道消息和 assistant 消息的 NULL 不冲突；
   - Web client_message_id 非空时同一 Conversation 幂等。
3. `UNIQUE(connector_id, identity_id) WHERE status='active' AND conversation_type='direct'`
   - 即使 `external_conversation_id IS NULL`，也能阻止同一 Identity 绑定
     两个 active direct Conversation。
   - 不能使用普通 `UNIQUE(connector_id, identity_id, external_conversation_id)`，
     因为多个 NULL 不会触发冲突。
4. `source_inbound_message_id` 的 partial unique：
   - 渠道消息只映射一次 ConversationMessage；
   - NULL 对 assistant 和普通 user 消息可重复。

### 10.5 Downgrade

Downgrade 不得静默删除用户对话历史。

第一步执行安全前置检查：

```text
如果 conversations / conversation_messages /
conversation_channel_bindings 非空：
    raise RuntimeError("M4 conversation data exists; downgrade refused")

如果 sessions 存在 conversation_id IS NOT NULL 或 workspace_root IS NOT NULL：
    raise RuntimeError("M4 conversation sessions exist; downgrade refused")

如果 tasks 存在 project_id IS NULL：
    raise RuntimeError("Projectless tasks exist; downgrade refused")
```

只有不存在 M4 数据时：

1. 删除 `conversation_messages`；
2. 删除 `conversation_channel_bindings`；
3. batch 恢复 `tasks.project_id` 为 NOT NULL；
4. batch 恢复 `sessions.project_id` 为 NOT NULL，删除 workspace/
   conversation 字段、FK、CheckConstraint、索引；
5. 删除 `conversations`。

### 10.6 Migration 验证

必须新增隔离临时 SQLite 测试，至少包含：

1. 从当前 head `2f6b9c4d8e1a` upgrade。
2. 用已有 User/Project/Session/Task/Approval/TaskEvent 数据升级，旧数据
   完全保留且外键有效。
3. 检查所有新表、列、FK、CheckConstraint、索引和 partial unique SQL。
4. 验证 SQLite 多个 NULL 被允许；非空重复值被拒绝。
5. 验证 direct binding 在 `external_conversation_id=NULL` 时仍只能有一个
   active binding。
6. 有 M4 数据时 downgrade 被明确拒绝，数据不丢失。
7. 无 M4 数据时 downgrade 到旧 revision，再 upgrade 成功。
8. 验证 Migration 结束后 `PRAGMA foreign_keys=1`。

M4-1 只设计上述测试，不执行 Migration。

---

## 11. 历史数据兼容策略

### 11.1 旧 Project Session

- `conversation_id=NULL`、`project_id` 继续有值、`workspace_root=NULL`；
- 完全满足新的 Session CheckConstraint；
- 旧 `SessionService`/Task/Approval/Worker 路径不受影响；
- 不要求所有旧 Session 立即生成 Conversation。

### 11.2 旧 Task

- `project_id` 继续有值；
- `session_id` 继续非空；
- `description`、`final_answer`、TaskEvent 不变；
- 不自动创建 ConversationMessage；
- Worker 完成旧 Task 时发现没有 assistant message，安全 no-op。

### 11.3 旧 M3-5 企业微信任务

- ChannelInbound、ChannelTaskLink、Outbox 不改写；
- unbound WeCom 自然语言仍走 M3-5 TaskIntent / Project / Session；
- 其 Task 没有 ConversationMessage，不影响结果回传；
- 可以在后续版本提供“导入为 Conversation”的显式迁移，不作为 P0。

### 11.4 可选的历史投影

P1 若需要让旧 Task 在 Conversation UI 中显示，可以建立只读适配器：

```text
旧 Task.description -> 虚拟 user message
旧 Task.final_answer / result_summary -> 虚拟 assistant message
TaskEvent -> 虚拟执行详情
```

必须标记为 legacy projection，不把它伪装成原始 ConversationMessage，
也不改写旧 Task 快照。

---

## 12. M4-2 至 M4-8 实施顺序

### M4-2：ORM 与 Migration 基础

交付：

- `Conversation`
- `ConversationMessage`
- `ConversationChannelBinding`
- Session/Task 的字段与约束调整
- 一个新 Alembic revision
- Migration 测试：upgrade / 数据保留 / partial index / downgrade guard /
  re-upgrade

完成标准：旧 M3-5 套件全部通过，数据库结构可 dry-run 校验。

### M4-3：Conversation Service 与 REST API

交付：

- ConversationService：Owner 隔离创建/列表/读取/归档
- ConversationMessageService：追加、分页、Task 关联、终态投影
- `POST/GET /api/conversations...`
- `GET/POST /api/conversations/{id}/messages`
- 事务写预留、sequence、client_message_id、conversation_busy
- Owner/CSRF/RBAC 测试

此阶段先可以使用已有 Project Session 作为执行上下文，验证纯领域模型，
避免同时引入 workspace 改动。

### M4-4：Projectless Workspace 与执行链

交付：

- 默认 `D:\RemoteAgentData\Workspace\<conversation_id>`
- workspace 校验、创建、Git 初始化、复用/fail-closed
- SessionService 支持 Projectless Session
- TaskService 允许 optional Project，保持 exact Session/Project invariant
- TaskInput project_id 可选
- Scheduler 使用 workspace/effective cwd 级锁，修复 NULL project 逻辑
- Worker/FileSystemContext 支持 Session workspace
- CodexAdapter 使用 Session effective cwd，拒绝主程序目录

完成后再启用 Projectless Task，不能先放开 DB nullable 而不改执行链。

### M4-5：上下文连续性与 Provider 分支

交付：

- ConversationContextBuilder
- `ProviderSpec.stateless_responses` 的控制分支
- DeepSeek 显式 transcript 重建
- bounded context 和 completed-turn 选择
- Task 执行事件记录上下文摘要但不复制正文
- 同一 Conversation 连续两轮/三轮的离线与真实 DeepSeek 测试

### M4-6：Mobile Web 独立 Conversation UI

交付：

- Conversation 列表与新建
- Message 时间线、用户/助手样式、状态和失败固定文案
- 发送框与 client_message_id
- 通过 Task ID 展示审批/取消/执行事件入口
- Projectless 对话不需要 Project 选择
- 保留旧 Project/Session/Task 页面用于历史功能

### M4-7：企业微信 Direct Binding 与 M3-5 兼容

交付：

- Owner 绑定 API 与约束校验
- active direct binding 命中时走 ConversationService
- 无 binding 时保持 M3-5 TaskIntent/Project 路径
- 重复平台消息/并发消息/Outbox 回传测试
- 不修改 ChannelTaskLink 为 Conversation 关联

### M4-8：回归与真实 E2E 验收

交付：

- 全量离线测试
- Migration upgrade/downgrade/re-upgrade
- Web：新建空对话 → 第一轮 → UI 继续第二轮
- Projectless：代码任务/只读任务在默认 workspace 中执行
- DeepSeek：连续多轮能显式看到前序 completed 对话
- WeCom 单聊：绑定 Conversation 后进入同一历史
- 历史 Project/Session/M3-5 企业微信链路回归

---

## 13. P0 / P1 / P2 优先级与未解决问题

### P0：第一版必须实现

- `Conversation` / `ConversationMessage` 表和所有 P0 约束。
- 新建空 Conversation；无 Project 对话。
- Web 创建/列表/查看 Conversation、发送文本、查看多轮历史。
- 用户消息 + Task/Approval + assistant pending 的原子事务。
- Web `client_message_id` 幂等、channel inbound 幂等、活动轮次串行。
- Task 终态到 assistant message 的确定性映射。
- `SessionRecord.conversation_id` / `workspace_root` / nullable
  `project_id`；`Task.project_id` nullable。
- 默认项目无关 workspace 的安全创建、持久化与复用。
- Scheduler、Worker、CodexAdapter 对 Projectless Task 的完整支持。
- DeepSeek stateless 模式使用 ConversationMessage 历史，不依赖 native
  resume 来证明上下文。
- WeCom direct identity 显式绑定到同一 Conversation；未绑定保持 M3-5。
- Migration、回归和真实端到端验证。

### P1：第一版完成后

- 飞书 adapter、credentials、ChannelConnector 类型和 channel binding 扩展。
- Conversation title 自动建议、归档恢复、消息编辑/重试。
- 多个显式 Execution Session/workspace 的 Web 管理。
- 同一 Conversation 的 Provider 切换，以及 AgentSession provider scope。
- 旧 Task 到 Conversation 的显式导入/legacy projection。
- 更细的上下文预算/token 估算和模型特定策略。

### P2：暂不实现

- 群聊多用户 Conversation participant/membership。
- 附件、图片、语音、多模态。
- 消息搜索、导出、分享、引用、分支树和复杂版本历史。
- 分布式消息总线、后台任务队列、微服务拆分。
- 多 Agent 同轮并行和工具调用消息气泡。

### 尚未解决的问题及影响

1. **空 Git 仓库对 Codex 是否足够**
   - 影响：Projectless 默认 workspace 是否需要在新建时创建一个受控空提交。
   - 处理原则：M4-4/M4-8 先用临时真实仓库/受控 CLI 验证；不得通过改
     `codex_skip_git_repo_check` 绕过。

2. **上下文预算具体数值**
   - 影响：DeepSeek 历史长度和成本。
   - 处理原则：M4-5 根据实际模型窗口、中文/代码 token 比例和当前
     `deepseek_models.json` 的 truncation policy 定值，并在 Task metadata
     记录截断/选取范围。

3. **同一 Session 切换 Provider 的 native 语义**
   - 当前 `AgentSession` 唯一约束是 `(session_id, agent_type)`，不含
     Provider。
   - P0 采用“一个 Session 固定 cwd/Agent，不切换 Provider”约束；
     DeepSeek 不使用 native resume。若未来要支持同 Conversation 多 Provider，
     需要明确 Session 或 AgentSession 的 provider scope。

4. **Web 与企业微信绑定入口的用户体验**
   - P0 需要受 Owner 保护的绑定 API；
   - 如果 Web UI 需要展示用户自己的 ChannelIdentity 列表，还需新的只读接口
     或管理 CLI 输出；这属于 M4-7 的具体 UI 设计，不影响底层 Binding 模型。

5. **旧 Session/Task 是否批量回填 Conversation**
   - 推荐 P0 不回填，保留 legacy 数据不改；
   - 后续若需要历史对话展示，采用显式只读投影或用户触发的导入，避免
     Migration 中凭规则推断聊天历史。

6. **消息长度与上下文裁剪的产品约束**
   - 当前 Task.final_answer 持久化上限为 100,000 字符；
   - Message 可保存最终答案，但发送给模型的 prior turn 必须受上下文预算
     限制。建议只对模型输入做确定性裁剪，不改写/删除已保存的完整答案。

---

## 14. 设计结论

推荐方案 B 的最小可交付边界是：

```text
Conversation
  ├── ConversationMessage (user/assistant)
  ├── ConversationChannelBinding (direct only in P0)
  └── SessionRecord
        ├── Project (existing Project Session)
        ├── workspace_root (Projectless Session)
        ├── AgentSession
        └── Task
              ├── Approval
              ├── TaskEvent
              └── ConversationMessage(s)
```

Conversation 是用户可见的历史，Session 是可替换的执行上下文，Task 是不可变
的受控执行记录。该分层既保留已验收的 Project/Session/Task/Approval/Worker
链路，又为 Projectless、DeepSeek 多轮上下文和未来飞书复用提供了明确边界。
