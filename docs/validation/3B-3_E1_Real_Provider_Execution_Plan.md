# 3B-3 E1 真实 Provider 执行方案

## 1. 文档状态

```text
Status: PLANNED
Authorization: NOT GRANTED
Executed: false
Mock-only preconditions: PASS (3B-3-1K)
```

本文件是待授权执行方案，不是实际执行报告，不构成调用真实 Provider、读取真实凭证或产生费用的授权。

E1 的目标是证明 Codex CLI 0.164.0 在隔离 MXC read-only 环境中完成一次真实 Provider 新 Session 文本响应。E1 不包含 Resume、取消、超时、重试、工具调用或后续自主任务。

## 2. 执行范围

| 项目 | 固定值 |
|---|---|
| CLI | Codex CLI 0.164.0 |
| Native binary | 必须是 `codex-cli 0.164.0` |
| Windows sandbox | MXC |
| 权限 | `-s read-only` |
| Provider | DeepSeek |
| Model | Pending user confirmation |
| Session | Fresh temporary session |
| Project | Isolated temporary project |
| CODEX_HOME | Isolated temporary directory |
| Provider request limit | 1 |

首次 E1 不使用 CLI 0.148.0 Unelevated。Unelevated 已通过 E0，但网络隔离较弱，不作为首次真实 Provider 调用路径。

## 3. 执行前授权条件

执行前必须取得用户对以下内容的明确确认：

1. Provider 选择 DeepSeek。
2. 固定模型名称。
3. 当前模型价格。
4. 单次调用费用上限。
5. 是否允许本次真实 API 请求。
6. 允许最多一次 E1 调用，不自动进入 E2-E5。

仓库模板中的历史模型值不是本次授权。用户确认前不得自动沿用默认模型。

## 4. 凭证与配置隔离

要求：

- 只使用真实 DeepSeek 请求所需的凭证。
- 凭证状态只允许输出 `present` / `missing`。
- 不打印真实 API Key、片段、Hash、环境变量转储或 Credential Manager 内容。
- 不读取或复制正式 `auth.json`。
- 使用独立临时 SQLite、Project Root、Session、spool、日志和 CODEX_HOME。
- 凭证只允许通过运行时 child environment 的 `DEEPSEEK_API_KEY` 注入。
- 不将凭证写入配置、数据库、TaskEvent、AdapterResult 或日志。

临时 `config.toml` 必须固定：

```toml
web_search = "disabled"

[shell_environment_policy]
inherit = "all"
ignore_default_excludes = false

[windows]
sandbox = "mxc"

[agents]
enabled = false

[tools.experimental_request_user_input]
enabled = false

[tools.update_plan]
enabled = false

[analytics]
enabled = false

[feedback]
enabled = false

[otel]
metrics_exporter = "none"

[features]
shell_tool = false
unified_exec = false
view_image = false
goals = false
apps = false
hooks = false
workspace_dependencies = false
plugins = false
recommended_plugins = false
remote_plugin = false
plugin_sharing = false
tool_suggest = false
browser_use = false
computer_use = false
in_app_browser = false
multi_agent = false
multi_agent_v2 = false
memories = false
code_mode = false
code_mode_host = false
```

CLI argv 继续包含：

```text
-s read-only
```

不得使用 `prefix_rule allow`、approval policy 绕过、`--yolo` 或 `--dangerously-bypass-approvals-and-sandbox`。

## 5. 技术性禁止工具调用

Prompt 中写“禁止 Tool”不能代替技术层面的工具禁用。

E1 执行前必须确认 CLI 0.164.0 能否通过受支持的配置或调用方式阻止不必要的 Tool 声明和调用。至少要求：

- 核查发送给 Provider 的实际请求中的 `tools`。
- 不允许 `exec_command`、`write_stdin`、`web_search`、`view_image` 或其他产生额外执行/网络访问的工具。
- 不允许 `multi_agent_v1` 或 V2 collaboration tools。
- 模型不能通过工具读取项目文件、执行命令或访问额外网络资源。
- 必须有可验证的技术阻断；自然语言 Prompt 只能作为附加约束。

3B-3-1K 已通过 Mock-only 实测：

- 使用上述官方配置后，CLI 0.164.0 的真实 Provider 请求中 `tools=[]`。
- 没有 Tool Call。
- `exec_command`、`write_stdin`、`web_search`、`view_image`、goal、request_user_input、update_plan 和 Multi-Agent 工具均未声明。
- 文本响应正常完成。

因此 Tool 技术禁用状态为 PASS。Prompt 仍不能代替该技术配置。

## 6. 重试与费用控制

临时 Mock-only 配置使用：

```toml
request_max_retries = 0
stream_max_retries = 0
```

3B-3-1K 已使用 `--strict-config` 和受控 Mock 故障验证：

| 故障类型 | `request_max_retries` | `stream_max_retries` | 实际 Provider 请求数 |
|---|---:|---:|---:|
| HTTP 500，零重试 | 0 | 0 | 1 |
| HTTP 500，有界对照 | 1 | 0 | 2 |
| SSE stream failure，零重试 | 0 | 0 | 1 |
| SSE stream failure，有界对照 | 0 | 1 | 2 |

因此字段的真实重试语义已验证。真实 E1 临时 Provider 配置仍必须同时固定两个字段为 0，且实际请求数超过 1 时立即停止。

一次 E1 授权只允许一次受控执行，不允许自动 Resume、重新请求或继续 E2-E5。

## 7. 网络边界

仅允许完成 DeepSeek Provider API 请求所需的网络通信。

3B-3-1K 的 Mock-only 网络观测发现：

- 未禁用遥测时，成功回合后会出现 `ab.chatgpt.com:443` 的 OTEL Statsig metrics 连接。
- 设置 `[analytics] enabled=false`、`[feedback] enabled=false`、`[otel] metrics_exporter="none"` 后，最终五次本地验证的代理陷阱连接数均为 0。
- Tool 列表为空，不存在 Shell/Tool 子进程额外网络路径。
- 所有 Mock Provider 与网络陷阱均只绑定 `127.0.0.1`。

限制：代理陷阱只能观测遵守 `HTTP_PROXY`/`HTTPS_PROXY` 的流量，不能宣称提供 OS 级直连封锁。真实 E1 前仍需确认仅访问用户批准的 DeepSeek Provider endpoint；不得把 MXC read-only 当作对 CLI 宿主 Provider HTTP 的网络限制。

## 8. Prompt 与执行内容

使用单条、极短、只读请求，不包含项目源码、用户名、路径、凭据或研究数据。

建议 Prompt：

```text
Reply with exactly RA_E1_OK and nothing else.
```

Prompt 不要求：

- 修改文件。
- 执行代码。
- 调用工具。
- 访问外部资料。
- 生成后续任务。
- 使用 Multi-Agent。

Prompt 仅验证 Provider 能够正常返回一次文本响应。工具调用仍必须由技术边界阻止，而不能只靠 Prompt。

## 9. 执行步骤

用户明确授权后：

1. 记录 Git 基线，确认工作区不包含未预期业务修改。
2. 创建唯一临时数据库、Project Root、CODEX_HOME、spool、日志和 CODEX_HOME。
3. 写入固定安全配置，确认 `windows.sandbox=mxc`、`-s read-only`、Shell exclusion、Multi-Agent 关闭和插件禁用。
4. 验证 CLI package 和 native 版本均为 0.164.0。
5. 验证实际 MXC availability/selection。
6. 验证技术性 Tool 禁用和重试上限。
7. 核对凭证仅为 `present`，不输出凭证内容。
8. 创建隔离 User、Project、Session、Task 和 owner Approval。
9. 只执行一次 E1 Provider 请求。
10. 无论成功或失败，先等待进程停止并由宿主确认 `process.stop_confirmed`，再收集脱敏证据。
11. 记录结果后停止，不自动继续 E2-E5。

## 10. 立即停止条件

出现以下任一情况立即终止：

- Provider 请求中的 `tools` 包含未授权工具。
- 模型产生任何 Tool Call。
- 出现第二次 Provider 请求或自动重试。
- 认证失败、限流或服务端错误。
- Task 或 Adapter 超时。
- 出现 Secret PRESENT 标记或凭证泄漏迹象。
- 出现文件写入尝试。
- MXC 未选择或发生 backend 回退。
- 进程停止未得到匹配的 `process.stop_confirmed`。
- 实际费用可能超过用户批准上限。
- 重试行为无法证明受限。
- 发现额外网络访问且无法解释或审计。

停止后只保留脱敏证据，不自动重试。

## 11. 结果记录

成功或失败均记录：

- CLI package 与 native CLI 版本。
- 实际 Windows sandbox backend。
- Provider 与固定模型。
- Provider 请求次数。
- Task 最终状态。
- AdapterResult 状态。
- 最终回答仅保存必要的脱敏测试标记。
- 实际耗时。
- Provider 返回的 usage（如果可用）。
- 可核实的费用信息（如果 Provider 提供）。
- Secret 输出检查。
- `process.stop_confirmed`。
- Supervisor runtime 和 Job 活动进程数。

无法获取的 usage 或费用数据必须标记为 `unavailable`，不得估算或编造。

## 12. 授权状态

在用户明确确认 Provider、模型、价格、费用上限、真实请求、工具禁用、重试限制和网络边界前：

```text
E1: NOT AUTHORIZED
```

3B-3-1K 已关闭技术前置条件，但技术验证不构成真实调用授权。本方案不自动启动 E1，也不授权 E2-E5。
