# 安全设计

## 1. 威胁边界

RemoteAgent 拥有对本机科研项目、CLI Agent、SSH 和网盘的访问能力，属于高权限本地服务。QQ 内容、Web 请求、项目文件、论文内容和 Agent 输出均视为不可信输入。默认仅本机绑定服务端口；不得无认证暴露公网。

## 2. 身份认证

- QQ：维护允许的 QQ OpenID/发送者标识白名单；消息事件签名/平台鉴权由官方 SDK/协议验证，防重放和幂等去重。不能把昵称作为唯一身份凭据。
- Web：已实现服务端 AuthSession + HttpOnly Cookie、Argon2id 密码、CSRF Synchronizer Token、登录限速（详见第 8 节）；本机部署也应认证。
- 管理员配置 QQ 与 Web 用户的角色和审批权限；审计授权变更。

## 3. 路径与 Agent 权限

- 仅允许已注册项目 root；使用规范化路径、解析 reparse point/symlink，并在操作前再次校验边界。
- RemoteAgent 新项目仅建于 `D:\RemoteAgent\projects\`。
- 进程使用明确 cwd、参数数组和最少环境变量；不要开启 Codex/Claude 的绕过审批选项。
- 注册原项目不改变其结构、Git 配置或工作区内容；任何写入动作交由 Agent 权限和任务审批共同约束。

## 4. 操作审批

以下操作必须绑定具体目标并经用户确认：删除、覆盖、重要文件修改、提交/取消 HPC 作业、远程文件改动、百度网盘上传、覆盖云端文件。审批对象应含项目路径、文件清单/大小或远端任务号、风险说明、过期时间和执行人。审批批准后若参数变更，原批准失效。

百度网盘流程：扫描项目 → 排除敏感文件 → 显示文件数/总大小/目标路径/冲突项 → 用户确认 → 上传 → 以文件路径、大小、哈希/平台返回状态核验结果。默认冲突策略为 fail/跳过，不覆盖。

## 5. 秘密与日志

- 不把 Bot AppSecret、百度 OAuth Token、Provider token、SSH 私钥或密码写入数据库、文档或仓库。
- 优先使用 Windows DPAPI/Credential Manager；若采用秘密文件，限制 NTFS ACL、排除 Git 并做备份加密。
- 日志过滤 Authorization、token、secret、cookie、环境变量和私有路径参数；异常堆栈需检查命令行是否包含秘密。
- Codex/Claude 配置只读检测；不擅自修改用户级配置或关闭现有安全设置。

## 6. 网络与 SSH

- FastAPI 默认绑定 `127.0.0.1`；远程访问优先使用 VPN/SSH 隧道等有认证链路，不直接裸露端口。
- SSH 使用现有 `sustech` Host Alias 与系统 OpenSSH 配置，禁止读写私钥、复制密钥或修改 authorized_keys。
- SSH 命令由操作模板构造；查询类自动执行，写操作审批。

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

生产环境必须经 HTTPS 暴露；不得以关闭 Secure Cookie 的方式适配 HTTP。RBAC、Policy Engine、QQ 绑定与 WebSocket 认证将在后续子阶段实现。
