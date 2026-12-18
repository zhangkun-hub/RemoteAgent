# 开发路线图

## 阶段 0：调研与设计（当前）

完成环境只读检查、官方能力核对、系统架构、数据库、路由、安全、Agent Adapter、Skills/Conda 规范和待验证风险。当前不创建 Conda 环境、不安装依赖、不创建 Skills、不实现功能。

## 阶段 1：项目骨架与环境

- 用户审核文档后建立后端/前端/数据目录、`.gitignore`、`requirements.txt` 与 `environment.yml`。
- 使用 `conda create --prefix D:\RemoteAgent\.conda python=3.12` 建独立环境，确认解释器和 pip 指向 prefix 环境。
- 设置 VS Code interpreter 和后台服务的显式 Python 路径。
- 建立 FastAPI、SQLite/SQLAlchemy、日志、配置、迁移和本地认证骨架。

## 阶段 2：项目、Session、Task 基础管理

- 实现 Project Manager、数据库迁移、Session/Task CRUD、状态机和 Web API。
- 先用模拟 Adapter 验证状态与重启恢复流程。

## 阶段 3：Agent 集成

- 先完成 Codex Adapter 和 Claude Code Adapter 的本机隔离验证：创建、按 ID 恢复、事件解析、取消、工作目录约束。
- 针对当前 Codex custom Responses Provider 做专门兼容验证。
- Agent 任务接入统一审批、日志脱敏和进程监督。
- 后端 3B-2-1/3B-2-2 已完成 Argon2id 登录、服务端 AuthSession、CSRF、`user`/`admin` 角色、Admin API、首任管理员 CLI、账户审计和最后 active admin 保护；业务资源仍严格按 owner 隔离。

## 阶段 4：Web 管理界面

- 实现项目/会话/任务历史、状态实时更新、文件浏览和权限审批。
- 绑定本机地址，前端接入已有登录、CSRF 和审计机制；RBAC 尚未包含 Policy Engine 或管理员跨用户业务数据访问。

## 阶段 5：专用工具

- 先上 SSH 只读查询白名单；之后增加需审批的集群写操作。
- 实现 arXiv 搜索、元数据落盘、PDF 下载、项目 README；再增加 Agent 摘要/PPT 流程。
- 只有在确认官方 API/MCP 个人账户接入条件后，开发百度网盘审批式上传和冲突检查。

## 阶段 6：QQ 与通知

- 先确认个人开发者消息列表单聊权限、审核、白名单及主动消息限制。
- 实现 QQ Adapter 与共享 Task Service 对接，验证身份白名单、重复事件和延迟任务回执。
- 若官方能力与个人资格不符，评估其他受支持入口或调整交互需求，不用非官方协议规避平台限制。

## 阶段 7：运维与发布准备

- 配置 Windows Task Scheduler 运行账户、工作目录、环境变量和 `.conda` 解释器路径。
- 建立日志轮转、SQLite 备份、恢复手册、健康检查和故障重启策略。
- 用户审阅风险、部署方式和安全边界后再启用外网入口或云服务。

## 阶段门槛

每个阶段结束先人工审查功能与安全边界，再进入下一阶段。真实 SSH 写操作、云端上传、覆盖和外部发布必须单独审批。
