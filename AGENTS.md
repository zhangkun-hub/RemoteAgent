# RemoteAgent 项目开发规则

本文件适用于 `D:\RemoteAgent` 源码仓库，只记录长期有效的开发边界和协作规则。
具体架构和实现事实以正式文档、当前源码及测试为准。

## 权威知识来源

- 系统能力与实现状态：`docs/02_System_Architecture.md`
- 安全边界：`docs/06_Security_Design.md`
- 核心 Service、Model 与事务：`docs/architecture/04_Core_Services.md`
- Worker、Adapter 与进程执行：`docs/architecture/05_Worker_and_Execution.md`
- Skills 管理：`docs/09_Skills_Management.md`

源码和测试是当前真实实现的直接证据。文档冲突时先检查当前调用链和测试，不得自行扩大权限；安全边界存在疑问时保持 fail-closed 并报告冲突。

## 项目 Skills

以下 Skills 只用于开发 RemoteAgent 本项目，不是 Runtime Operation，也不授予额外权限：

- `$remoteagent-security-audit`：Auth、RBAC、Owner Isolation、Policy、Approval、Worker 和执行安全审计。
- `$remoteagent-task-lifecycle`：Task、Approval、StateMachine、Scheduler、Worker、Recovery 和项目执行锁修改。
- `$remoteagent-testing`：测试分层、隔离环境、跨进程验证、Migration 测试和失败诊断。

仅在任务适用时显式调用；不要把三个 Skill 的全部流程复制到本文件。Skill 与实际源码或安全设计冲突时停止相关判断并报告。

## Git 与用户修改保护

- 开始任务前检查 branch、HEAD、`git status` 和相关 diff；不得假设工作区干净。
- 保留用户已有未提交修改，不覆盖、删除、回退或重置无关内容。
- 未经用户明确授权，不执行 commit、push、reset、clean、stash 或 checkout。
- 不擅自修改 `.gitignore`、Git 配置或已有 Git 历史。
- 提交必须限定在用户确认的文件范围内，先展示变更摘要并再次确认。
- 涉及 3 个及以上文件或跨模块边界时，先给出中文最小实施方案并等待确认。

## 数据库与 Migration

- 未经明确授权，不读取、修改或迁移正式数据库。
- Schema 变更必须使用 Alembic Migration，不得手工改正式数据库掩盖差异。
- Migration 必须在独立临时数据库验证 upgrade、downgrade 和 re-upgrade。
- 不得批量回填历史数据或改写历史 PolicyDecision、Approval、TaskEvent 来消除阻断。
- 测试使用独立临时 SQLite；禁止把测试指向 `data/remote_agent.db`。
- 历史 NULL Policy Task 不得被推测为低风险；重新执行必须先取消旧 Task，再创建带完整 Decision 的新 Task。

## 安全边界

- 不绕过 Authentication、CSRF、RBAC 和 Owner Isolation；admin 不自动获得跨用户业务数据访问权。
- 不绕过 Policy Engine、Approval 或共享 `policy_runtime` 校验，不接受客户端控制 Policy 字段。
- 不以 `task_type`、Prompt、客户端声明或任意布尔参数降低风险。
- 未知、缺失、损坏、版本不支持、矛盾或不完整的 Policy 证据必须 fail-closed。
- PolicyDecision 是创建时的不可变快照；审批、拒绝、取消、失败或恢复不得重算它。
- 不得删除 `task.policy_execution_blocked`、Approval、TaskEvent 来恢复执行；不得直接修改状态或 Worker 归属绕过 Scheduler。
- Scheduler 只能按持久化证据和实际 Worker Adapter/Profile 领取 Task；Worker 不得执行不匹配的 Adapter、sandbox 或 capability。
- 进程结束必须具有匹配 execution 的 durable `process.stop_confirmed`；不得绕过 Supervisor、Named Pipe 或 Job Object 约束。
- Worker/Supervisor 崩溃恢复不得自动重放 Prompt；`PendingFinalization` 只重试 finalization，不得重复调用 Adapter。
- Generic Codex 始终为 high + owner approval；Mock low 仅限服务端可信内部入口和精确规则。
- critical 执行、owner + admin 双重审批和历史 Task 显式重新授权尚未实现，不得宣称可用。

## Provider、凭证与外部操作

- 默认使用 MockAdapter、测试 Adapter 或测试替身；不得默认调用真实 DeepSeek/OpenAI Provider。
- 不自动产生付费 API 调用、网络请求或外部副作用。
- 不读取、打印或持久化 API Key、Cookie、Token、密码、私钥或完整环境变量。
- 不修改 Windows Credential Manager、用户级 Codex 配置或全局 Skills。
- 真实 Provider E2E 必须有用户明确授权、隔离项目和明确的费用/数据边界。
- 不自动执行 SSH、云盘、文件管理、Browser 或其他尚未注册为可信 Operation 的外部操作。

## 修改与测试要求

- 先理解入口、调用链、事务、状态与失败路径，再做最小修改；避免无关重构。
- 安全边界任务优先使用 `$remoteagent-security-audit`；生命周期修改使用 `$remoteagent-task-lifecycle`；测试选择与诊断使用 `$remoteagent-testing`。
- 不确认设计意图就是实现；不得把 planned、in_progress 或未验证能力写成已完成。
- 测试报告区分 Unit、Service/API Integration、Scheduler/Worker、Cross-process 和 External Provider E2E。
- FakeAdapter/FakeSupervisor 测试不等于真实进程或真实 Provider E2E；所有结论区分“已执行测试”“代码审查”和“尚未验证”。
- 测试失败不得通过删除断言、扩大 skip/xfail 或弱化安全检查解决；不得修改无关测试让套件变绿。
- 根据风险选择测试；涉及安全边界、状态机、事务、Schema 或跨进程行为时运行足够集成测试和完整回归。
- 不声称执行过未运行的测试、Migration、CLI Discovery 或 Provider 调用。

## 完成标准

- 说明实际修改文件、保留的既有工作区内容和验证结果。
- 核对业务代码、测试、Migration、Skills 和用户配置没有被越界修改。
- 对阻塞、人工复核、未实现能力和验证边界给出真实现状。
- 除非用户明确要求，否则不提交 Git。
