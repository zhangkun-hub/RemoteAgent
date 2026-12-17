# RemoteAgent

本机 AI Agent 远程管理系统。项目进度、架构和阶段说明见 `docs/architecture/`。

## Python 环境

使用 Anaconda Conda 创建独立环境，不使用 base：

```powershell
conda env create --prefix D:\RemoteAgent\.conda --file environment.yml
conda activate D:\RemoteAgent\.conda
python --version
where.exe python
```

本机 Conda 包缓存若不可写，可在当前 PowerShell 会话临时设置 `CONDA_PKGS_DIRS` 到有写权限的位置后重试。不要为此修改 base 或其他科研环境。

## 启动

```powershell
D:\RemoteAgent\.conda\python.exe -m uvicorn backend.main:app --host 127.0.0.1 --port 8000
```

独立 Worker 使用同一 Conda 环境和数据库，在另一个终端启动：

```powershell
D:\RemoteAgent\.conda\python.exe -m backend.workers.main
```

Worker 的轮询、心跳、超时和身份核验配置见 `docs/architecture/05_Worker_and_Execution.md`。当前 Worker 仅执行 Mock Adapter，不调用真实 Codex 或 Claude Code。

Worker 领取任务前要求独立 Process Supervisor 已处于 `READY`。在 Task Scheduler 中为当前 Windows 用户登录配置 Supervisor，导入模板前将 `config\task_scheduler\RemoteAgentSupervisor.xml` 中的 `__WINDOWS_USER__` 替换为当前用户（例如 `DOMAIN\username`），并选择“仅当用户登录时运行”。不要注册为 Windows Service。Supervisor 与 Worker 必须使用同一用户和兼容的登录 Session。

也可从项目目录手动启动 Supervisor：

```powershell
D:\RemoteAgent\.conda\python.exe -m backend.process.supervisor_main
```

正式 SQLite 数据库仍未应用业务迁移。应用或 Worker 首次使用前，需在后续审核阶段批准并执行 Alembic 迁移；阶段 2C 不会自动修改正式数据库。
