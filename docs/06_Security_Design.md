# 安全设计

## 1. 威胁边界

RemoteAgent 当前可访问已注册的本机项目，并通过受监督的 Codex CLI 执行 Agent Task；SSH、云盘、QQ 等专用入口属于后续规划能力。它属于高权限本地服务，Web 请求、项目文件、Agent 输出以及未来入口的外部内容均视为不可信输入。默认仅本机绑定服务端口；不得无认证暴露公网。

## 2. 身份认证

- QQ（未实现，设计约束）：维护允许的 QQ OpenID/发送者标识白名单；消息事件签名/平台鉴权由官方 SDK/协议验证，防重放和幂等去重。不能把昵称作为唯一身份凭据。
- Web：已实现服务端 AuthSession + HttpOnly Cookie、Argon2id 密码、CSRF Synchronizer Token、登录限速（详见第 8 节）；本机部署也应认证。
- 角色：已实现 `user` 与 `admin` 两种本地账户角色（详见第 9 节）。`admin` 只管理用户账户、角色、状态和登录 Session，不自动获得其他用户业务资源权限。
- QQ 身份与 User Role 分离；未来 QQ 绑定只能映射到已有本地用户，不能通过身份 metadata 推导管理员角色。

## 3. 路径与 Agent 权限

- 仅允许已注册项目 root；使用规范化路径、解析 reparse point/symlink，并在操作前再次校验边界。
- RemoteAgent 新项目仅建于 `D:\RemoteAgent\projects\`。
- 进程使用明确 cwd、参数数组和最少环境变量；CLI Adapter 不得开启绕过审批或沙箱的选项。当前已接入 CodexAdapter，Claude Code Adapter 尚未实现。
- 注册原项目不改变其结构、Git 配置或工作区内容；任何写入动作交由 Agent 权限和任务审批共同约束。

## 4. 操作审批

本节是未来业务操作的安全设计，不表示这些 Operation 已经注册或可执行；当前公开 Task API 仍只代表 Generic Agent Prompt，并按第 10 节执行服务器生成的 Policy Decision。未来的删除、覆盖、重要文件修改、提交/取消 HPC 作业、远程文件改动、百度网盘上传和覆盖云端文件必须绑定具体目标并经用户确认。审批对象应含项目路径、文件清单/大小或远端任务号、风险说明、过期时间和执行人。审批批准后若参数变更，原批准失效。

百度网盘流程：扫描项目 → 排除敏感文件 → 显示文件数/总大小/目标路径/冲突项 → 用户确认 → 上传 → 以文件路径、大小、哈希/平台返回状态核验结果。默认冲突策略为 fail/跳过，不覆盖。

## 5. 秘密与日志

- 不把 Bot AppSecret、百度 OAuth Token、Provider token、SSH 私钥或密码写入数据库、文档或仓库。
- 优先使用 Windows DPAPI/Credential Manager；若采用秘密文件，限制 NTFS ACL、排除 Git 并做备份加密。
- 日志过滤 Authorization、token、secret、cookie、环境变量和私有路径参数；异常堆栈需检查命令行是否包含秘密。
- CLI Provider 配置只做受控读取或部署到 RemoteAgent 隔离目录；不擅自修改用户级配置或关闭现有安全设置。

## 6. 网络与未来 SSH 边界

- FastAPI 默认绑定 `127.0.0.1`；远程访问优先使用 VPN/SSH 隧道等有认证链路，不直接裸露端口。
- SSH 当前尚未实现；未来接入时使用明确配置的 Host Alias 与系统 OpenSSH 配置，禁止读写私钥、复制密钥或修改 authorized_keys。
- 未来 SSH 命令必须由受信任 Operation 模板构造；查询类是否需要自动执行或审批由届时注册的安全策略决定，写操作必须审批。

## 7. 运行与审计

任务停止必须可用且只影响目标进程。高风险请求、审批、执行结果和身份变化写审计事件。设置任务超时、并发上限、上传大小限制、文件数量限制和服务健康检查。数据库和日志按保留期轮转，备份权限受控。

## 8. 已实现的生产认证（3B-2-1）

- **密码**：Argon2id（`memory_cost=19456 KiB`、`time_cost=2`、`parallelism=1`），PHC 编码存入 `users.password_hash`；密码 15–128 个 Unicode 字符（NFC 规范化，UTF-8 ≤ 1024 字节），不截断、不强制复杂度。未知用户/无密码账户使用 dummy Argon2id 验证以降低枚举时序差异。
- **AuthSession**：浏览器登录会话独立于 `SessionRecord`（对话会话）与 `AgentSession`（原生会话映射）。Cookie 只携带 256-bit 随机 Token，数据库只存 `SHA-256(token)`；每个会话有独立 `csrf_token`（Synchronizer Token，不是登录凭证）。默认绝对 TTL 12 小时、空闲超时 60 分钟，`last_seen_at` 默认最多每 5 分钟更新一次。
- **Cookie**：`HttpOnly`、`SameSite=Lax`、`Path=/`、不设 Domain；开发 HTTP 使用 `remoteagent_session` 且 `Secure=False`；生产 HTTPS 使用 `__Host-remoteagent_session` 且 `Secure=True`。
- **CSRF**：所有 `POST/PUT/PATCH/DELETE`（Projects、Sessions、Tasks、Approvals、logout、password、session revoke）都要求 `X-CSRF-Token`，使用恒定时间比较并校验 Origin；GET/HEAD/OPTIONS 不要求。`/api/auth/me` 返回当前会话的 CSRF Token 供页面刷新后恢复。登录接口要求 `application/json` 并校验 Origin。
- **开发固定身份**：仅 `app_env=development` 且显式 `REMOTE_AGENT_DEVELOPMENT_AUTH_ENABLED=true`、配置有效 `development_user_id`、且请求来自 loopback（`127.0.0.1`/`::1`/`localhost`）时可用；所有变更请求同样需要从 `/api/auth/me` 获取的进程内随机 CSRF Token。携带无效 Cookie 时不会回退到开发身份。`app_env=production` 时禁止开发身份，`validate_auth_settings` 在启动时要求 `development_auth_enabled=false`、`auth_cookie_secure=true`、Cookie 名以 `__Host-` 开头。
- **登录限速**：单进程内存限速器（默认 15 分钟窗口内 5 次失败，按 `(username, 客户端IP)` 计数，成功登录清零，超出返回 429）；容量上限 10,000 条，过期状态自动清理，**进程重启后计数丢失**，且不适用于多 Worker 进程共享限速。
- **审计**：`auth_events` 记录 `login_success`、`login_failed`、`logout`、`password_changed`、`session_revoked`、`sessions_revoked`；不保存密码、Session Token、CSRF Token 或 API Key。
- **用户初始化**：不开放 HTTP 自助注册；本机 CLI `python -m backend.cli auth create-user --username <name>` 与 `python -m backend.cli auth set-password --username <name>` 通过 `getpass` 交互读取密码，不接受命令行/环境变量明文密码。
- **生产部署示例**：

```powershell
$env:REMOTE_AGENT_APP_ENV = "production"
$env:REMOTE_AGENT_WORKER_ADAPTER = "codex"
$env:REMOTE_AGENT_CODEX_PROVIDER = "deepseek"
$env:REMOTE_AGENT_DEVELOPMENT_AUTH_ENABLED = "false"
$env:REMOTE_AGENT_AUTH_COOKIE_SECURE = "true"
```

生产环境必须经 HTTPS 暴露；不得以关闭 Secure Cookie 的方式适配 HTTP。Policy Engine 已由 3B-2-3-2 接入 TaskService、Approval、TaskStateMachine、Scheduler 和 Worker，详见第 10 节；QQ 绑定与 WebSocket 认证尚未实现。

## 9. RBAC 与账户管理（3B-2-2）

- **User Role**：`users.role` 为非空字符串，只允许 `user`、`admin`，默认 `user`，并由数据库 `CHECK` 约束和 Python `Role` 枚举共同限制。迁移只把历史用户回填为 `user`，不会自动创建或提升管理员。
- **统一授权**：`get_current_auth_context()` 每次请求从数据库读取最新 `User`；`get_current_admin()` 复用该认证上下文，要求有效登录态、`status=active` 且最新 `role=admin`。未认证返回 401，已认证但不是管理员返回 403。角色降级和账户禁用在下一次请求立即生效。
- **Admin API**：`/api/admin/users` 提供分页、用户名搜索、role/status 过滤；`/api/admin/users/{id}` 提供账户详情和资料、角色、状态修改；`/api/admin/users/{id}/sessions` 与 `/revoke-sessions` 提供登录 Session 元数据查看和批量撤销。响应不包含 `password_hash`、Token Hash、CSRF Token 或 Cookie。
- **CSRF 与认证**：Admin GET 复用 AuthSession 和最新角色检查；PATCH/POST 还复用现有 Origin 校验、`X-CSRF-Token` 恒定时间比较。非管理员即使持有合法 CSRF Token 也返回 403。
- **首任管理员**：先由本地 CLI 创建并设置普通用户，再运行 `python -m backend.cli auth bootstrap-admin --username <name>`。命令要求目标用户已存在且 active，显示数据库路径和目标变更预览，并要求再次输入 username 确认。事务内先取得 SQLite 写锁，再检查是否已存在任何 admin，并以 `admin_bootstrap_completed` 事件记录结果；并发执行最多一个成功。CLI 不接受密码参数。
- **生命周期保护**：Admin API 禁止管理员修改自己的 role/status，也禁止通过该 API 撤销自己的全部 Session；自身会话继续使用 `/api/auth/sessions`。最后 active admin 检查与目标更新在同一 SQLite 写事务中执行，并发管理员操作也不能使 active admin 数量归零。禁用用户时同步撤销其 AuthSession，旧 Cookie 立即失效；不会自动取消其运行中的 Task，也不会绕过 Worker/Supervisor 状态机。
- **结构化审计**：`AuthEvent.user_id` 继续表示事件关联的目标用户，新增可空 `actor_user_id` 表示执行管理操作的认证管理员。记录 `user_profile_updated`、`user_role_changed`、`user_status_changed`、`admin_sessions_revoked`、`admin_user_sessions_viewed` 和 `admin_bootstrap_completed`；管理员操作同时记录 actor 与 subject。CLI bootstrap 没有已认证用户作为 actor，因此 `actor_user_id` 为空，并在 `detail_json` 中记录 `via=cli`。事件不记录密码、哈希、Session Token、CSRF Token、Cookie 或 API Key。
- **业务资源边界**：Project、SessionRecord、Task、Approval、TaskEvent 和 AgentSession 继续只按 owner 过滤。`admin` 访问其他用户的普通业务 API 仍返回 404；不能通过 query、path 或 body 中的 `user_id` 绕过。
- **3B-2-2 时的未实现范围（历史快照）**：该提交没有公开注册、管理员 HTTP 创建/删除用户、密码代改、Impersonation 或 Task Policy Engine，当时 Task 仍由普通业务 API 保守地要求人工审批。该 Task Policy 限制已由第 10 节的 3B-2-3-1/2 实现取代。

## 10. Policy Engine 与 Task 生命周期（3B-2-3-1/2）

- **实现边界**：`backend/security/policy_engine.py` 提供不可变 `PolicyContext`、`PolicyDecision`、`RiskLevel`、`ApprovalScope` 和纯函数规则入口 `PolicyEngine.evaluate()`。它不访问数据库、文件系统、网络、Settings、环境变量、TaskService、Adapter 或模型，不创建 Task、Approval 或 TaskEvent。
- **规则版本**：当前规则版本固定为 `policy-rules-1`。规则语义变化必须更新版本，不提供在线动态规则数据库。
- **Generic Codex**：`agent.generic_prompt` 无论 `task_type`、Prompt、`read-only` 或 `workspace-write` 能力组合如何，均判定为 `high`、需要审批、审批范围 `owner`；规则 ID 为 `generic_agent_prompt`。
- **Mock 测试规则**：只有 `app_env` 为 `development` 或 `test`、operation 为 `mock.execute`、adapter 为 `mock`、capability 精确等于 `mock.deterministic_no_external_io` 时才返回 `low`、无需审批、范围 `none`。production 中的 Mock 操作明确 fail-closed。
- **Fail-closed**：未知或缺失 task/operation/adapter/environment、未知 capability、operation 与 adapter 矛盾、能力集合不完整或矛盾时，均返回 `high + owner approval`。非预期内部异常转换为 `PolicyEvaluationError`，并提供 `policy_engine_fail_closed` 静态高危 fallback 决策，异常原文和上下文秘密不进入 Decision。
- **数据最小化**：PolicyContext 只接受服务端构造的结构化字段，不包含 Prompt、Task description、密码、Session Token、CSRF Token、Cookie、API Key、文件内容或完整环境变量值；Decision 可稳定序列化为 JSON。
- **可信上下文**：TaskService 从服务端 Settings 解析 app_env、配置的 Adapter、sandbox profile 和 capability；客户端 TaskCreate 使用 `extra="forbid"`，提交 `approval_required`、`policy_risk`、`operation_type`、`adapter_type`、capability/profile、`app_env` 或 Decision 字段均返回 422。公开 `/api/tasks` 固定代表 `agent.generic_prompt`，不会因 `task_type` 或 Prompt 切换为 Mock。
- **Decision 持久化**：Task 增加 nullable `policy_decision_json` 和 `policy_decision_required`。新建 Task 必须由 TaskService 写入完整正式序列化快照并设 required=true；迁移前历史 Task 设 required=false、Decision=NULL，不自动补写或重算。`approval_required` 布尔参数已从 TaskService 移除。
- **原子创建**：TaskService 在同一个数据库事务中创建 Task、`task.created`、`task.policy_decision`、按需创建 Approval 和 `task.approval_requested`；low + none 仅在可信内部 `mock.execute` 精确规则下直接 queued 并写 `task.queued`。policy 上下文或评估出现 `PolicyEvaluationError` 时保存静态 `policy_engine_fail_closed` high fallback，数据库异常则不吞并整笔回滚。
- **审批与状态机**：ApprovalService 不重新运行或修改 PolicyEngine；只有持久化 Decision 允许 owner approval 的 medium/high 任务能由 owner 批准，low、critical、owner_and_admin、损坏或矛盾 Decision 均拒绝批准。TaskStateMachine 的 `pending_approval → queued` 还要求匹配且有效的 approved owner Approval，历史 NULL 任务也遵循该审批证据要求。
- **执行前检查**：Scheduler 在领取前严格解析 Decision、rule_version、规则字段一致性和 Approval；Worker 用实际 Adapter 对象及真实 sandbox 解析运行 Profile，比较 adapter、profile 和 capabilities。API 与 Worker 配置不一致、Decision 损坏/矛盾、新 Task 缺少 Decision 或 capability 不匹配时，不调用 Adapter、不创建 Supervisor Job，写入一次 `task.policy_execution_blocked` 并保持 queued。
- **历史 Task 阻断**：迁移前 `policy_decision_required=false AND policy_decision_json IS NULL` 的记录缺少可信 Adapter/Profile/capability 快照，旧 owner Approval 不能证明当前执行权限。Scheduler 一律以 `legacy_policy_context_unverified` 阻断并保留 queued/NULL，不补写 Decision；历史 pending_approval 的 owner approve 返回 409，但仍允许 reject 或 cancel。需要重新执行时，应取消旧 Task，再由新 TaskService 创建带完整 Decision 的新 Task。`true + NULL` 返回 `policy_decision_missing`，`false + 非 NULL JSON` 返回 `policy_decision_marker_inconsistent`，均 fail-closed。
- **Fallback 生命周期**：`policy_engine_fail_closed` 等高危 fallback 会保留为 pending_approval 供审计和人工 reject/cancel，但规则不在可执行白名单内，owner approve 返回 409；即使测试或异常路径将 Task 强制置为 queued，Scheduler 仍以 `unsupported_policy_rule` 阻断，不调用 Adapter 或创建 Supervisor Job。
- **未实现范围**：当前没有可执行 critical Operation；owner + admin 双重审批、管理员审批界面和未来 SSH/arXiv/网盘/文件/配置工具 Operation Registry 尚未实现。Generic Codex 仍始终 high + owner approval。
