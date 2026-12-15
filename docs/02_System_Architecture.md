# RemoteAgent 总体架构

## 1. 架构概览

采用单机模块化后端，不引入分布式服务。FastAPI 提供统一 HTTP API 与 WebSocket；QQ Adapter 和 Web UI 是两个入口；SQLite 保存管理元数据；后台 Worker 通过 Windows 子进程管理器调用 Agent CLI 或受限专用工具。

```text
手机 QQ ── QQ Adapter ─┐
                       ├─ API / Auth ─ Router ─ Task Service ─ SQLite
浏览器 ── Web UI ──────┘                      │
                                               ├─ Agent Adapters ─ Codex / Claude CLI
                                               ├─ SSH Tool (allowlist)
                                               ├─ arXiv Tool
                                               └─ Baidu Netdisk Tool (approval gated)
                                               │
                                      Worker / Process Supervisor
```

## 2. 模块职责

- **API 与认证**：统一接收请求、验证用户、返回任务和管理数据。
- **QQ Adapter**：接入官方 QQ Bot WebSocket/API；做事件去重、发送者映射、长度分片和受限回复。不承载任务逻辑。
- **Web UI**：管理项目、会话、任务、审批、文件和系统配置；通过 WebSocket 接收事件。
- **Project Manager**：注册已有项目路径或在新项目根目录创建项目；路径白名单、文件清单与项目配置由此统一管理。
- **Session Manager**：维护 RemoteAgent Session ID 与 Agent Native Session ID、Agent 类型、项目、工作目录之间的映射。
- **Task Router**：将自然语言转为受约束的意图与参数；歧义时创建澄清交互；不产生可执行的任意命令字符串。
- **Task Service / Worker**：事务化创建任务、排队、审批、启动、流式收集事件、停止、重试与结果归档。初版可由独立本机 Worker 进程轮询 SQLite，避免仅依赖进程内后台任务造成服务重启后任务丢失。
- **Agent Adapters**：分别封装 Codex 和 Claude Code CLI 参数、输出解析、会话恢复、停止与错误映射。
- **专用工具**：SSH 操作白名单、arXiv 客户端、百度网盘适配器；每种工具使用明确输入模型和授权规则。
- **Storage**：SQLite 管理数据；论文、项目文档、日志和备份存放在文件系统。

## 3. 调用关系

入口完成身份认证后调用 Task Service。Task Service 先调用 Router，再检查项目、会话和风险策略；需要审批的任务持久化为等待状态。批准后 Worker 选择对应 Adapter 执行，适配器事件更新 tasks/session 状态并写入事件记录，最后由统一通知服务向 QQ 与 Web 广播。两种入口不直接调用 Agent。

## 4. Windows 目录规划

```text
D:\RemoteAgent\
├── backend\                 # Python 后端
├── frontend\                # Web 前端
├── data\remote_agent.db     # SQLite
├── projects\                # RemoteAgent 新建项目
├── config\                  # 非机密配置与模板
├── logs\                    # 脱敏日志
├── downloads\               # 临时下载与处理目录
├── backups\                 # 数据库与配置备份
├── docs\                    # 架构文档
├── .agents\skills\          # 经审核后创建的项目级 Skills
├── .conda\                  # 独立 Conda 环境
├── .gitignore
├── requirements.txt
└── environment.yml
```

已有科研项目继续留在原位置，仅登记路径。数据库需启用外键、合理事务和定期备份；备份应在 SQLite 一致性机制下进行。

## 5. 技术栈建议

- Python 3.12，Conda prefix `D:\RemoteAgent\.conda`。
- FastAPI、Pydantic、SQLAlchemy 2.x、SQLite、Uvicorn。
- WebSocket 用于状态推送；任务执行交由独立 Worker 和 `asyncio` 子进程管理。
- 前端初版选择轻量 HTML/CSS/JavaScript 或单一小型框架，不引入微服务、消息队列或容器编排。
- 依赖版本在开发阶段以 `requirements.txt` 锁定；`environment.yml` 描述 Conda Python 与 pip 依赖。

## 6. 运行与部署

后台服务和 Windows 任务计划程序必须直接调用 `D:\RemoteAgent\.conda\python.exe`（环境创建后用 `where.exe python` 核实实际路径），不可依赖交互式终端激活状态。VS Code Workspace Interpreter 指向该环境。Codex/Claude 启动任务时，由 Worker 使用明确解释器路径、项目 cwd 和受限环境变量。

## 7. 关键限制

QQ 个人开发者消息列表单聊资格、公网 IP 白名单和服务审核需要先解决；本机 SSH 连接在当前沙箱下未能验证。百度网盘正式个人账户接入资格亦未确认。详见 `08_Technical_Feasibility.md`。
