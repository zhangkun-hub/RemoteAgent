# Worker 与任务执行

## 1. 范围

当前实现包含独立 Worker、SQLite 调度、Adapter 抽象、CodexAdapter、MockAdapter、Windows Process Supervisor、执行事件账本和保守恢复流程。API 只负责提交、审批、查询和请求取消；FastAPI 进程不执行 Task。Worker 启动时通过 Adapter Factory 显式注入 Adapter：默认 `codex`（`CodexAdapter` → Codex CLI）；`mock` 仅在显式配置的开发/测试环境可用。Claude Code Adapter 尚未实现。

```text
FastAPI / API client
        |
        v
TaskService + ApprovalService
        |
        v
SQLite <------ Independent Worker process
                       |
                       v
                   Scheduler
                       |
                       v
          Adapter Factory -> CodexAdapter / MockAdapter
                       |
                       v
              Process Supervisor
                       |
                       v
        Job Object + Task State Machine/Events
```

## 2. Worker 启停、注册与心跳

从项目根目录启动：

```powershell
D:\RemoteAgent\.conda\python.exe -m backend.workers.main
```

Worker 在启动时生成 `instance_id`，以 Windows PID 和 Windows API 返回的进程创建时间注册到 `workers`。`worker_id` 可由 `REMOTE_AGENT_WORKER_ID` 指定；未指定时使用主机名和 PID。已有同名 Worker 若仍存活、身份不可核验或仍持有未解决任务，会拒绝覆盖。

心跳只更新 `last_heartbeat`。心跳过期会触发进程身份检查，但不会单独导致任务中断。正常停止时 Worker 不再领取新任务，当前任务执行完成后退出，并记录停止状态。SIGINT、SIGTERM 和 Windows CTRL+BREAK 会请求正常停止。

## 3. 调度、领取与项目并发

Scheduler 仅选择 `queued` Task。它在同一 SQLite 事务中先获取写锁，再检查项目运行状态、按优先级和等待时间排序、使用 Task State Machine 完成 `queued → running`，绑定 `workers.current_task_id` 并写入 `task.started` 事件。任务状态、Worker 归属和事件任一步失败都会整体回滚。

领取候选时，Scheduler 还必须使用持久化 PolicyDecision、Approval 和 Worker 实际运行 Profile 调用共享 `validate_task_for_execution()`。它拒绝缺失、损坏、版本不支持、规则矛盾、fallback、历史 NULL、审批缺失、Adapter/Profile/capability 不匹配或 Mock 环境不匹配的 Task；失败时写入一次 `task.policy_execution_blocked`，跳过该候选并继续检查其他有效 Task。PolicyDecision 不会在此重新计算，`status=queued` 本身不构成执行许可。

SQLite 的单写者事务和条件状态更新用于防止两个 Worker 重复领取。`workers.current_task_id` 的唯一约束是额外防线。同一项目初期采用保守串行策略：任何 Task 仍处于 `running` 时，该项目的其他 Task 不会被领取。不同项目可以由不同 Worker 并行执行。

调度分数为 `priority + 已等待整小时数`，上限为 9；分数相同时按创建时间优先，避免长期低优先级任务一直饥饿。

SQLite 采用既有 `foreign_keys=ON`、`busy_timeout=5000`、`journal_mode=delete`。数据库写锁竞争会返回明确冲突，调用方可刷新后重试；本阶段不使用 Redis 或外部队列。

## 4. Adapter 与 Mock 执行

`AgentAdapter` 接收不可变 `TaskInput`，并通过回调发送事件、检查取消请求；同时获得 Worker 侧 `SupervisorClient`。生产 Adapter 只能通过该客户端请求 Supervisor 启动或停止进程，不能直接操作 Job Object 或 Task 状态。Worker 调用 State Machine 写入最终任务事件。

`Worker` 构造要求显式传入 `adapter`，不再默认创建 MockAdapter。正式入口 `python -m backend.workers.main` 与 `run_worker()` 均通过 `backend.adapters.factory.create_worker_adapter()` 创建并注入 Adapter。

Adapter 选择与 Codex Provider 分离：

```powershell
$env:REMOTE_AGENT_WORKER_ADAPTER = "codex"   # codex（默认）| mock
$env:REMOTE_AGENT_CODEX_PROVIDER = "deepseek"
```

- `codex`：校验 Provider 名称后构造 `CodexAdapter`；配置或构造失败时 fail-fast，不回退。
- `mock`：仅当显式配置且 `REMOTE_AGENT_APP_ENV` 为 `development` 或 `test` 时允许；`production` 拒绝。

`CodexAdapter` 当前通过 ProviderSpec 解析 OpenAI 或 DeepSeek CLI 配置，校验固定版本/路径并在 RemoteAgent 根目录内维护隔离 `CODEX_HOME`。它通过 Supervisor 启动 `codex exec --json`，将 Task 所属 `Project.root_path` 同时作为 cwd 和 `-C`，只允许 `read-only`/`workspace-write` sandbox；解析 JSONL 事件和最终回答，并在 AgentSession 中保存或恢复 native session ID。子进程环境由白名单构造，Provider 凭据只注入对应子进程，不进入 Task、日志或配置文件。

生产部署约定：

```powershell
$env:REMOTE_AGENT_APP_ENV = "production"
$env:REMOTE_AGENT_WORKER_ADAPTER = "codex"
$env:REMOTE_AGENT_CODEX_PROVIDER = "deepseek"
```

Mock Adapter 从描述字段中读取可选 JSON 配置；普通文本默认为立即成功，仅用于显式开发/测试。公开 `/api/tasks` 不能仅凭 `task_type` 或 Prompt 选择 Mock；只有 TaskService 的可信内部注册入口在精确 Policy 规则匹配时才得到 low-risk Mock Task。

```json
{"mode":"success","duration_seconds":2,"message":"Mock task completed"}
{"mode":"delay","duration_seconds":3}
{"mode":"failure","duration_seconds":1,"message":"Mock failure"}
{"mode":"exception","message":"Simulated adapter exception"}
{"mode":"timeout","duration_seconds":2,"message":"Simulated timeout"}
```

运行期间周期性写入精简的 `task.progress` 事件。输出和进度不写入 Worker 系统日志。常见 token、password、secret 和 api_key 赋值在 Task 事件、结果摘要和错误字段入库前脱敏。

## 5. 取消和超时

取消 `queued` 或待审批 Task 会立即进入 `cancelled`。取消运行中的 Task 只追加一次 `task.cancel_requested` 事件，API 响应仍显示 `running`；Worker/Adapter 确认停止后才进入 `cancelled`。Mock Adapter 通过轮询实现协作式取消。

Mock Adapter 根据 `timeout_seconds` 检查截止时间，停止后进入 `timed_out`。Process Supervisor 的 `wait()` 在取消或超时时终止 Job Object，并等待其中进程句柄结束及 Job Object 变为空；未确认停止时返回错误，不报告成功取消。CodexAdapter 已使用该 Supervisor 协议，JSONL 取消/超时映射由 `FakeSupervisor` 单元测试验证；真实 Windows 多进程测试使用 Mock 或测试 Adapter 验证 Worker/Supervisor，不等同于真实 Codex/DeepSeek Provider E2E。真实外部 Provider CLI 的完整取消、超时和恢复验证仍待执行。

## 6. Windows Process Supervisor

生产 Worker 不持有 Job Object，也不在本进程直接创建外部进程。独立 Supervisor 通过本机 Named Pipe 接收请求并独占 RemoteAgent 应用层的 Job Object 句柄。Supervisor 使用 `Global\RemoteAgent.<job_id>` 名称和创建用户的默认 DACL；Windows 返回的 Job 句柄不可继承。Named Pipe 拒绝远程客户端，并在读取请求前核对客户端进程的用户 SID 和 Windows Session；执行请求再核对 Worker PID、进程启动时间、实例 ID 和数据库归属。该边界不抵御同一 Windows 用户下的恶意进程。

执行协议在 SQLite `task_events` 中依次记录 `execution.created`、`process.start_requested`、`process.job_created`、`process.started`。进程用 `PROC_THREAD_ATTRIBUTE_JOB_LIST` 在创建时加入 Job，创建失败时不回退到事后 Assign。JOB_LIST 不可用、Job 名冲突或 Windows API 状态不明时拒绝执行。Job 未设置 breakaway 许可；普通后代继承 Job 管理关系。通过外部 Broker 创建、脱离 Job 或由其他服务启动的进程不受支持；CodexAdapter 和未来 Adapter 都必须通过同一 SupervisorClient 启动并验证其进程树行为。

停止时先持久化 `process.stop_requested`，Supervisor 终止 Job 并等待进程句柄退出及 Job 活跃进程数归零，然后持久化匹配 `execution_id` 的 `process.stop_confirmed`。Worker 只有收到确认且能读到该事件后，才在一个数据库事务内结束 Task 并清除 `workers.current_task_id`。事件写入失败、IPC 不可达、访问被拒绝或停止状态未知时保留 `Task.running` 和 Worker 归属，阻止同项目后续任务。

## 6.1 子进程标准输入输出（阶段 3A-1B）

Supervisor 可按执行实例为子进程重定向 stdin/stdout/stderr。创建进程时使用
`STARTUPINFOEX` 同时挂载两个属性：`PROC_THREAD_ATTRIBUTE_JOB_LIST`（把子进程放入 Job）
和 `PROC_THREAD_ATTRIBUTE_HANDLE_LIST`（显式白名单仅允许继承三个子进程端标准句柄）。
`bInheritHandles` 设为 `TRUE`，`STARTF_USESTDHANDLES` 置位，`hStdInput/hStdOutput/hStdError`
分别指向 stdin 读端、stdout 写端、stderr 写端。

句柄继承边界：

- 三个子进程端句柄标记为可继承，且是 `HANDLE_LIST` 中的全部内容。
- Supervisor 持有的相反方向句柄（stdin 写端、stdout/stderr 读端）在创建后清除继承位。
- Job Object 句柄由 `CreateJobObjectW` 以默认不可继承方式创建，且绝不进入 `HANDLE_LIST`。
- Named Pipe 控制句柄和其他文件、事件、进程、线程句柄均不进入白名单，避免交叉继承。

`HANDLE_LIST` 是每个执行实例独立构造的白名单，不使用全局继承列表，多执行实例并发启动时
不会互相继承对方管道。`UpdateProcThreadAttribute` 的 `lpValue` 必须存活到
`DeleteProcThreadAttributeList` 为止，因此 JOB_LIST 与 HANDLE_LIST 的后备数组由调用方持有
到属性列表释放之后，避免悬空指针导致的间歇性 `ERROR_INVALID_PARAMETER`。作为纵深防御，
stdio 启动仍保留“全新句柄 + 全新属性列表重试一次”的容错，随后仍失败则拒绝启动，绝不回退到
`CreateProcess(SUSPENDED) -> AssignProcessToJobObject -> ResumeThread`。

stdout 与 stderr 由 Supervisor 两条独立线程并行排空，互不阻塞。输出写入每流有界的
内存缓冲，超出后落盘到每个执行实例独立的 spool 文件；Worker 通过 `read_output` 按
单调递增的字节偏移 `sequence` 续读，断线重连后可从 `after_seq` 继续。stdin 经有界队列
由独立写线程分块写入，支持幂等 `close_stdin` 发送 EOF；队列满时返回明确背压，不阻塞
控制通道、不丢弃输入。

输出限制：每流内存缓冲、Supervisor 全局内存缓冲、每个执行实例 spool 上限、Supervisor 全局
spool 上限均可配置。全局内存预算由所有并发执行共享；单条流会先把自身最旧字节落盘以腾出
内存预算，预算仍不足时按 `output_overflow` 失败关闭，保证并发总内存不超过全局预算。
超过任一上限时抛出 `output_overflow`，Supervisor 持久化 `process.output_overflow` 事件，
终止 Job 并等待真实 Job 活动进程数归零，然后持久化 `process.stop_confirmed`；停止无法
确认时保留 `Task.running`、Worker 归属和项目锁，绝不静默丢弃输出。

spool 位于受控数据目录，目录名嵌入 `execution_id`（`exec-<execution_id>`），Supervisor
重启后可据此把遗留目录映射回 `task_events` 执行账本。清理规则：`running` Task、停止无法
确认的 execution、停止确认事务未完成的 execution 一律不清理；未知 UUID 目录保留并告警，
不自动删除；只有 Task 终态、Job 停止确认完整且执行释放后才删除。本阶段不新增 Schema，
重启后的遗留 spool 扫描回收留待后续批准。

## 7. Worker 崩溃恢复

Supervisor 状态包括 `STARTING`、`RECOVERING`、`READY`、`DEGRADED`。Worker 启动和每次领取任务前都要检查 `READY`；Supervisor 未就绪或无法连接时不得领取。Supervisor 启动后检查所有 `running` Task，并根据事件日志中的 execution/job 身份重新打开 Global Job。

- Worker 身份仍匹配：不将其退出，不因心跳过期单独推断任务结束。
- PID/进程创建时间无法核验、Job 无法打开、访问被拒绝或执行事件序列不完整：Supervisor 进入 `DEGRADED`，保留 Task 和项目锁。
- Job 可打开：终止 Job 并等待其进程数为零后写入停止确认。
- Job 不存在：只有执行事件符合创建时序、Job 唯一命名、JOB_LIST 和 kill-on-close 前提时才可判定为空；部分事件或 API 结果不明时按 unknown 处理。
- 确认停止后，若 Worker 已退出，Recovery 才在事务内将 Task 设为 `interrupted` 并释放 Worker 任务归属。任务不会自动重新入队。

Worker 进程本身不再执行恢复或释放任务的逻辑。旧 `WorkerRecovery` 仅能将失联 Worker 标为 `error`，必须保留其 `current_task_id`；只有 Supervisor 能在匹配 execution 的停止确认后释放它。

### 7.1 PendingFinalization 与人工复核

Adapter 已停止后，Worker 可能需要重试数据库终止事务。`PendingFinalization` 保存当前 claim 与 AdapterResult；后续 `run_once()` 只重试结果验证和数据库 finalization，不再次调用 Adapter、不创建新的 execution。若进程停止确认、绑定 execution 的执行身份或人工复核事件仍不明确，Worker 保留 `current_task_id` 或转交现有 `recovery.manual_review_required` 路径；自动恢复不得重放 Prompt。

## 8. 运行与 Task Scheduler

第一版要求 Supervisor 与 Worker 在同一指定 Windows 用户登录 Session 运行，不使用 Session 0 Windows Service。Supervisor 先启动并完成恢复检查；Worker 的启动等待健康状态变为 `READY`，等待超时则拒绝注册和领取任务。

在 Task Scheduler 为 `D:\RemoteAgent\.conda\python.exe` 配置启动任务：触发器为指定用户登录；操作参数为 `-m backend.process.supervisor_main`；“起始于”设为 `D:\RemoteAgent`；安全选项选择“仅当用户登录时运行”及当前用户；设置“如果任务已在运行则不启动新实例”、失败后每分钟重启最多 3 次，并设置较长的停止超时。不要配置为 Windows Service 或“无论用户是否登录都运行”。系统注销/关机时，Supervisor 尝试停止并确认 Job；无法确认则不释放 Task/项目锁。Supervisor 被强制结束时，Windows 关闭其 Job 句柄并触发 `KILL_ON_JOB_CLOSE`，下次启动仍须重新打开和检查 Job，不能仅根据句柄消失推断停止。

人工部署时在任务计划程序中创建该任务；阶段 2C 不会注册或修改系统计划任务。Supervisor 命令行：

```powershell
D:\RemoteAgent\.conda\python.exe -m backend.process.supervisor_main
```

## 9. 配置

Worker 复用 `REMOTE_AGENT_` 环境变量前缀：

| 变量 | 默认值 | 说明 |
|---|---:|---|
| `REMOTE_AGENT_WORKER_ID` | 主机名和 PID | Worker 逻辑标识；并行 Worker 应配置不同值 |
| `REMOTE_AGENT_WORKER_POLL_INTERVAL` | `0.5` | 空闲时队列轮询间隔，秒 |
| `REMOTE_AGENT_WORKER_HEARTBEAT_INTERVAL` | `5` | 心跳间隔，秒 |
| `REMOTE_AGENT_WORKER_STALE_AFTER` | `30` | 心跳过期阈值，秒；必须大于心跳间隔 |
| `REMOTE_AGENT_WORKER_PROGRESS_INTERVAL` | `1` | Mock 进度事件间隔，秒 |
| `REMOTE_AGENT_SUPERVISOR_PIPE_NAME` | `RemoteAgent.ProcessSupervisor.v1` | 本机 Named Pipe 名称 |
| `REMOTE_AGENT_SUPERVISOR_RECOVERY_INTERVAL` | `3` | 恢复/监测间隔，秒 |
| `REMOTE_AGENT_SUPERVISOR_OPERATION_TIMEOUT` | `15` | Job 终止确认超时，秒 |
| `REMOTE_AGENT_SUPERVISOR_STARTUP_TIMEOUT` | `120` | Worker 等待 Supervisor READY 的最长时间，秒 |
| `REMOTE_AGENT_SUPERVISOR_SPOOL_DIR` | `D:/RemoteAgent/data/spool` | 输出 spool 根目录 |
| `REMOTE_AGENT_SUPERVISOR_OUTPUT_MEMORY_LIMIT` | `8388608` | 每流内存缓冲上限，字节 |
| `REMOTE_AGENT_SUPERVISOR_OUTPUT_MEMORY_GLOBAL_LIMIT` | `268435456` | Supervisor 全局内存缓冲上限，字节 |
| `REMOTE_AGENT_SUPERVISOR_OUTPUT_EXECUTION_LIMIT` | `268435456` | 每执行实例 spool 上限，字节 |
| `REMOTE_AGENT_SUPERVISOR_SPOOL_GLOBAL_LIMIT` | `1073741824` | Supervisor 全局 spool 上限，字节 |
| `REMOTE_AGENT_SUPERVISOR_STDIN_MAX_PENDING` | `32` | stdin 有界队列最大分块数 |
| `REMOTE_AGENT_SUPERVISOR_OUTPUT_CHUNK_SIZE` | `65536` | 单次输出读取最大字节数 |
| `REMOTE_AGENT_DATABASE_URL` | 本地 SQLite URL | FastAPI 与 Worker 必须使用同一个数据库 |

启动前需确保目标数据库已应用经过审核的 Alembic 迁移。测试和部署文档不会授权对正式数据库执行迁移；正式数据库变更必须另行获得明确授权。

## 10. 当前限制与后续接入

- 没有自动重试；`interrupted` Task 需要人工检查。
- 每个 Worker 同时执行一个 Task；通过启动多个独立 Worker 增加并发。
- 同项目不区分读写型 Task，当前全部串行。
- CodexAdapter、ProviderSpec、JSONL 解析和 Session Resume 已接入；Claude Code Adapter 尚未实现。
- 真实外部 DeepSeek/OpenAI Provider E2E 尚未验证。CodexAdapter 测试使用 `FakeSupervisor`；真实 Windows Worker/Supervisor 跨进程测试使用 Mock 或 Process Adapter，只证明进程监督与恢复路径。
- 未实现 WebSocket、任务路由 Agent、Worker 管理 API 或跨主机 Worker。
- Job Object 只能覆盖由 Supervisor 使用 JOB_LIST 创建并留在 Job 内的执行树；外部 Broker、breakaway 和同用户恶意进程不在保证范围。
- Supervisor 是 RemoteAgent 应用设计上的唯一 Job 句柄持有者；Windows 同一用户的进程仍可能通过系统权限获取额外句柄，因此不提供同用户对抗保证。
- Worker 崩溃、Supervisor 崩溃和部分 Windows 多进程恢复路径已有真实进程测试；Windows 登录/注销边界和真实 Provider CLI 故障组合仍需单独验证，未执行的测试不得标为通过。
- 接入或修改 Adapter 时必须使用 Supervisor 管理 CLI 进程；Adapter 仅在进程树停止得到确认后，才能报告取消或超时。
- Policy 执行前校验只接受已注册且一致的 Decision；critical、owner + admin 双重审批、显式历史 Task 重新授权以及 SSH/arXiv/云盘等未来 Operation 尚未开放。
