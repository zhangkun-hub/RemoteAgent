# SQLite 数据库设计

数据库位置：`D:\RemoteAgent\data\remote_agent.db`。SQLite 仅存系统管理元数据，文件本体和 Agent 原生历史不入库。

## 1. 表结构

### projects

- `id`：RemoteAgent 项目 UUID，主键。
- `name`：唯一显示名称。
- `kind`：`mapped` 或 `managed`。
- `root_path`：规范化绝对 Windows 路径。
- `status`：`active`、`archived`。
- `config_json`：工具权限、默认 Agent 等非机密项目设置。
- `created_at`、`updated_at`。

`root_path` 唯一；写入前验证其存在及注册权限。mapped 项目不移动、不复制、不改 Git 配置。

### sessions

- `id`：RemoteAgent Session UUID，主键。
- `project_id`：外键 projects。
- `agent_type`：`codex` 或 `claude_code`。
- `native_session_id`：原生会话 ID；初次创建前允许为空。
- `working_directory`：创建时所绑定的规范化项目路径。
- `title`、`status`、`created_at`、`updated_at`、`last_active_at`。
- `metadata_json`：不含秘密的适配器元数据。

索引：`(project_id, updated_at)`、`(agent_type, native_session_id)`。通过 native ID 和绑定 cwd 做明确恢复，绝不采用 `--last` 自动猜会话。

### tasks

- `id`：RemoteAgent Task UUID，主键。
- `project_id`、`session_id`：外键，可按工具任务允许 session 为空。
- `source`：`qq` 或 `web`。
- `requester_id`：内部用户标识，不存不必要的 QQ 个人资料。
- `task_type`、`input_text`、`normalized_intent_json`。
- `status`：`queued`、`awaiting_approval`、`running`、`succeeded`、`failed`、`cancel_requested`、`cancelled`。
- `progress_text`、`result_text`：面向用户的精简信息，不保存完整对话历史。
- `process_id`、`started_at`、`finished_at`、`created_at`、`updated_at`。
- `error_code`、`error_summary`：脱敏错误信息。

索引：`(status, created_at)`、`(project_id, created_at)`、`(session_id, created_at)`。

### permissions

- `id`、`task_id`、`requested_by`、`action_type`。
- `payload_summary`：审批时展示的路径、目标、操作摘要，不包含令牌。
- `status`：`pending`、`approved`、`rejected`、`expired`。
- `decided_by`、`decision_reason`、`created_at`、`expires_at`、`decided_at`。

### settings

- `key`：主键。
- `value_json`：仅非机密配置。
- `updated_at`、`updated_by`。

机密值应放 OS 安全存储或受 ACL 保护的秘密文件，数据库不保存明文 Token。

### task_events（推荐）

- `id`、`task_id`、`sequence`、`event_type`、`message`、`data_json`、`created_at`。
- 保存状态变更与短进度事件，禁止存完整 Agent transcript、凭据和原始环境变量。
- 唯一约束 `(task_id, sequence)`，支持 UI/WebSocket 断线后续读。

## 2. 关系

`projects 1—N sessions`，`projects 1—N tasks`，`sessions 1—N tasks`，`tasks 1—N permissions`，`tasks 1—N task_events`。使用外键与软归档；文件删除不是数据库删除的副作用。

## 3. 迁移与可靠性

开发阶段采用 SQLAlchemy 迁移工具管理 schema 版本。启动时可执行安全的增量迁移，禁止无提示重建数据库。启用 `PRAGMA foreign_keys=ON`、合理 busy timeout；备份使用 SQLite backup API 或一致性快照。并发 Worker 需用事务租约/锁避免同一任务重复执行。

## 4. 对话历史边界

不复制 Codex/Claude Code 的原生消息记录。数据库只保存映射 ID、cwd、任务输入摘要、状态与必要结果。较大输出和文件仍留项目文件系统；若后续要保存 Agent 输出，应明确定义保留策略和敏感信息清理规则。
