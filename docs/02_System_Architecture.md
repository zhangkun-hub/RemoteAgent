# RemoteAgent 总体架构

## 1. 架构概览

RemoteAgent 当前是单机模块化后端，不引入分布式服务。FastAPI 提供 HTTP API；SQLite 保存用户、认证、项目、Session、Task、Approval、Policy、Worker 和执行事件；独立 Worker 通过 Windows Process Supervisor 调用 Codex CLI 或显式启用的 MockAdapter。Web 管理界面目前只有静态占位页，QQ、WebSocket 和专用科研工具属于未来规划。

```text
HTTP client / API tests
          |
          v
FastAPI + AuthSession / CSRF / RBAC
          |
          +--> Project / Session / Admin / Auth services --> SQLite
          |
          +--> TaskService --> PolicyDecision + Approval + TaskEvent
                                      |
                                      v
                              Independent Worker
                                      |
                         Scheduler + policy runtime check
                                      |
                                      v
                      Process Supervisor (Named Pipe / Job Object)
                           |                         |
                           v                         v
                    CodexAdapter               MockAdapter
                           |                 (dev/test only)
                  pinned Codex CLI
                           |
                 OpenAI / DeepSeek Provider
```

### 1.1 能力状态

状态用于区分当前实现、部分实现和规划能力：

| 能力 | 状态 | 当前事实 |
|---|---|---|
| FastAPI HTTP API、Argon2id 登录、AuthSession、CSRF、`user/admin` RBAC | implemented | 已接入业务 API、Admin API 和 AuthEvent |
| Project、Session、AgentSession、Task、Approval、TaskEvent | implemented | 业务资源按 owner 隔离，Task 状态与事件使用事务和 CAS |
| Policy Engine、PolicyDecision 持久化、Approval/StateMachine/Scheduler 校验 | implemented | Generic high + owner approval；可信内部 Mock 精确 low；历史 NULL Policy Task 阻断 |
| Validation | implemented | 支持结构化响应规则和受限的项目文件存在性检查，不是通用文件管理 |
| Worker、Scheduler、Windows Supervisor、Named Pipe、Job Object、Recovery | implemented | 真正跨进程执行与故障恢复；真实进程测试使用 Mock/测试 Adapter |
| CodexAdapter、Adapter Factory、ProviderSpec、JSONL、Session Resume | partially_implemented | 代码与单元测试已接入；真实 DeepSeek/OpenAI Provider E2E 尚未验证 |
| Web 管理界面 | in_progress | `frontend/index.html` 目前只是静态占位页 |
| 任务路由 Agent | planned | 当前 `/api/tasks` 直接表示 `agent.generic_prompt`；Router 只有设计文档 |
| WebSocket | planned | 未实现状态推送或 WebSocket 认证 |
| QQ Bot、SSH、arXiv、云盘 | planned | 未注册为 Operation，也不存在对应业务 API |
| 完整文件管理、Browser Automation、Multi-Agent Routing、MCP 业务集成 | planned | 当前没有这些业务能力 |
| Claude Code Adapter | planned | Session 字段允许保留该类型，但没有执行实现 |

## 2. 模块职责

- **API 与认证**：FastAPI 路由、AuthSession、CSRF、RBAC、Admin API 和业务资源 owner isolation。
- **Project / Session**：登记 mapped 或 managed 项目，管理 RemoteAgent 对话 Session 与 Agent Native Session 映射；不直接调用 Agent。
- **Task Service、Policy 与 Approval**：TaskService 在服务端生成并持久化 PolicyDecision，原子创建 Task、Approval 和事件；ApprovalService 与 TaskStateMachine 不重算 Decision，只校验已有证据。
- **Worker / Scheduler**：长期轮询 SQLite，以事务 claim Task；执行前校验 Policy、规则版本、Approval、Adapter/Profile 和 capabilities。
- **Process Supervisor / Adapters**：独立 Windows 进程经 Named Pipe 接收请求并管理 Job Object。当前 Adapter 为 CodexAdapter 和仅限开发/测试的 MockAdapter。
- **Storage / TaskEvent**：SQLite 保存元数据、审计和有序事件；Project 文件、日志和备份保留在文件系统。
- **未来入口与工具**：QQ、完整 Web UI、Task Router、SSH、arXiv、云盘、文件管理、Browser、Multi-Agent 和 MCP 只有在完成身份、Policy、Operation Registry、审批与测试后才会进入当前调用链。

## 3. 调用关系

1. HTTP 请求先经过 Origin/CSRF 和 AuthSession 解析，再进入按 owner 过滤的业务 Service；Admin API 只管理账户与登录 Session，不自动读取其他用户的业务资源。
2. 当前 `POST /api/tasks` 固定创建 Generic Agent Prompt：TaskService 用服务端 Settings 生成 PolicyDecision，并按 Decision 创建 pending Approval 或可信内部 low-risk Mock Task。
3. 用户批准后 Task 进入 `queued`。Worker 的 Scheduler 在同一写事务中校验持久化 Decision、匹配 Approval、当前实际 Adapter/Profile 和项目串行条件，成功后才把 Task 改为 `running` 并绑定 Worker。
4. Worker 调用注入的 Adapter；当前 CodexAdapter 经独立 Supervisor 启动受控 Codex CLI，MockAdapter 只用于显式开发/测试。执行事件、取消、超时、停止确认和结果验证写入 TaskEvent 与 Task 终态。
5. QQ/Web 通知、自然语言 Task Router 和专用工具尚未接入该调用链。

## 4. Windows 目录规划

```text
D:\RemoteAgent\
├── backend\                 # Python 后端
├── frontend\                # 当前仅静态占位页
├── data\remote_agent.db     # SQLite
├── projects\                # RemoteAgent 新建项目
├── config\                  # 非机密配置与模板
├── logs\                    # 脱敏日志
├── downloads\               # 临时下载与处理目录
├── backups\                 # 数据库与配置备份
├── docs\                    # 架构文档
├── .agents\skills\          # 已建立的项目级开发 Skills
├── .conda\                  # 独立 Conda 环境
├── AGENTS.md                # 项目长期开发规则
├── .gitignore
├── requirements.txt
└── environment.yml
```

已有科研项目继续留在原位置，仅登记路径。数据库需启用外键、合理事务和定期备份；备份应在 SQLite 一致性机制下进行。

## 5. 技术栈建议

- Python 3.12，Conda prefix `D:\RemoteAgent\.conda`。
- FastAPI、Pydantic、SQLAlchemy 2.x、SQLite、Uvicorn。
- 当前任务执行由独立 Worker、Scheduler、Windows Process Supervisor、Named Pipe 和 Job Object 管理。
- WebSocket 和完整 Web 管理界面尚未实现；未来前端仍不引入微服务、消息队列或容器编排。
- 依赖版本在开发阶段以 `requirements.txt` 锁定；`environment.yml` 描述 Conda Python 与 pip 依赖。

## 6. 运行与部署

后台服务和 Windows 任务计划程序必须直接调用 `D:\RemoteAgent\.conda\python.exe`（以实际环境为准，必要时用 `where.exe python` 核实），不可依赖交互式终端激活状态。VS Code Workspace Interpreter 指向该环境。当前 CodexAdapter 通过 Supervisor 使用明确 Node/Codex CLI 路径、Task 的 Project cwd、Provider 隔离 `CODEX_HOME` 和受限环境变量；Claude Code Adapter 尚未实现。

## 7. 关键限制

当前没有 QQ、WebSocket、SSH、arXiv、云盘、完整文件管理、Multi-Agent、Browser Automation 或 MCP 业务集成。它们保留在路线图中，不代表已经可用。真实 Codex/DeepSeek Provider 的外部 API E2E 也尚未验证；现有跨进程测试证明的是 Worker、Supervisor、Named Pipe、Job Object 和恢复协议。相关接入条件与风险详见 `08_Technical_Feasibility.md`。
