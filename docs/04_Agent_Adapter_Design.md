# Agent Adapter 设计

## 1. 目标与接口

Codex 和 Claude Code 通过独立适配器实现共同生命周期抽象，但每种 CLI 的参数、会话目录、输出事件与停止方式分别处理。

```python
class AgentAdapter(Protocol):
    async def create_session(self, project: ProjectRef, options: SessionOptions) -> NativeSessionRef: ...
    async def resume_session(self, native_id: str, project: ProjectRef, prompt: str) -> TaskHandle: ...
    async def execute_task(self, project: ProjectRef, prompt: str, options: TaskOptions) -> TaskHandle: ...
    async def get_session_status(self, native_id: str) -> AgentSessionStatus: ...
    async def terminate_task(self, handle: TaskHandle) -> None: ...
```

共同结果模型包含 native ID、任务句柄、事件流、退出码、结构化错误和最终输出。实现可按真实 CLI 能力调整，不要求每项能力完全同构。

## 2. Codex Adapter

- 本机版本：Codex CLI 0.148.0。
- 运行环境使用 RemoteAgent 专用 CODEX_HOME（默认 `data/codex_home`），静态模板
  `config/codex/config.toml` 仅在目标运行目录 `config.toml` 不存在时幂等部署；认证与
  Session rollout 只允许落在运行目录，不继承用户默认 CODEX_HOME，也不自动传递
  `CODEX_API_KEY`。运行目录必须解析在 RemoteAgent 根目录内，且不允许符号链接或重解析点。
- `codex exec` 提供非交互任务运行，可通过 `--json` 获取 JSONL 事件；`-C` 绑定工作目录；默认会持久化会话，除非选择 `--ephemeral`。
- `codex exec resume <SESSION_ID> <PROMPT>` 支持按明确 ID 继续。应用持久化 ID 并再次校验项目 cwd；禁止 `--last` 用于生产恢复。
- 也可评估 Codex app-server/官方 SDK 作为长期交互和事件流方案；正式采用前比较当前安装版本的稳定性及自定义 Provider 兼容性。
- 当前 `config.toml` 使用自定义 Provider、Responses wire API、模型标识 `gpt-6-luna`。不复制或覆写用户级配置；优先继承现有配置，若需指定 Provider/model，应在单次进程参数或隔离 profile 中显式设置并由用户审核。
- `disable_response_storage` 当前未显式设置。远端 Responses 存储语义与本地 Codex 会话文件并非同一概念；官方资料显示 `store: false` 下本地 thread history/resume 仍可工作，但该结论不能直接证明当前 CLI 自定义 Provider 的每种设置组合。需在专用测试项目验证原生会话实际落盘、重启后恢复及自定义 Provider 响应行为。
- 停止：优先发出适配器取消请求并等待进程退出；Windows 必要时终止该任务专属进程树，保存取消状态。不要杀整个 Codex 服务或不相关进程。

## 3. Claude Code Adapter

- 本机版本：Claude Code 2.1.263。
- 非交互执行使用 `claude -p`，可用 `--output-format stream-json` 解析事件。
- 新会话可用 `--session-id <UUID>` 建立可映射 ID；继续会话使用 `--resume <session-id>`，并固定项目 cwd。
- `--continue` 指向当前目录最近会话，不适合作为跨项目的唯一恢复定位。
- CLI 支持后台会话（`--bg`）、查询后台 Agent、`claude stop`；适配器需验证非交互、后台模式与 session ID 的组合行为。
- 会话文件位于用户级 Claude 项目存储区，实际路径/格式由 CLI 管理；RemoteAgent 不直接编辑会话文件。

## 4. 多会话和进程管理

每个 RemoteAgent Session 绑定唯一 agent_type、native_session_id、project_id 和规范化 cwd。一个项目可有多个同 Agent 或不同 Agent 会话。每个 Task 保存独立进程句柄及起止状态。Worker 崩溃恢复时先核对任务是否仍运行、进程是否存在及会话映射是否一致；无法确认时标为 `needs_reconciliation`，不盲目重启。

## 5. 安全执行

- 只通过固定可执行文件和参数数组调用进程，不拼接 shell 命令。
- cwd 必须属于注册项目根目录；环境变量采用最小白名单。
- 不启用跳过审批/沙箱绕过选项；Agent 自身权限和 RemoteAgent 审批是两层控制。
- stdout/stderr 流式解析并做 token、密钥、个人数据脱敏。
- 用户点击停止只影响对应 Task 的进程树。

## 6. 后续验证清单

在独立测试项目验证：Codex exec 产生可恢复 ID、明确 ID resume、JSONL 事件与退出码、custom Provider + 本地会话恢复；Claude 新 session ID、resume、stream-json、背景停止和 CLI 进程树回收。当前阶段不运行真实 Agent 任务，不改变任何配置。
