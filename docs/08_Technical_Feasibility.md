# 技术可行性与环境检查

检查日期：2026-12-15（Asia/Shanghai）。检查为只读；未修改任何配置。

## 1. Windows 与本机工具

| 项目 | 结果 |
|---|---|
| Windows | Windows 10 Home China，24H2，Build 26100.3476 |
| 当前 Python | 3.9.13，路径 `D:\Anaconda\python.exe`，属于 Conda base |
| Git | 2.55.0.windows.3 |
| Codex CLI | 0.148.0，已安装 |
| Claude Code | 2.1.263，已安装 |
| OpenSSH | 系统路径存在 `C:\Windows\System32\OpenSSH\ssh.exe`；PATH 优先命中沙箱拦截 shim，`ssh -V` 和连接验证未完成 |
| SSH alias | 用户 SSH 配置中存在 `Host sustech`；未读取密钥内容，也未发起远程连接 |
| 项目目录 | `D:\RemoteAgent` 存在且为空；指定 `.conda` 和 `docs` 尚不存在 |
| 相关项目 | 常见检查路径中未找到 `DMRGtJModel`、`DMRG-data-processing`；Claude 元数据中有 `Desktop-DMRG` 项目目录标记，具体实际路径未确认 |

Codex 版本查询时出现临时 PATH alias 创建被拒绝的提示，但版本读取成功。系统版本通过注册表成功读取；WMI 查询遭拒。

## 2. Conda 与 Python 兼容性

- Anaconda 根目录：`D:\Anaconda`；Conda 22.9.0。
- `conda env list` 显示 base、Automation、Calculation、DL、git-tools 及 Julia 管理的 Conda 路径。未读取或改动其他环境。
- 当前终端未激活 Conda prefix；当前 `python` 指向 base 的 Python 3.9.13。
- 目标 `D:\RemoteAgent\.conda` 尚不存在。
- Python 3.12 与 FastAPI/Pydantic 当前版本生态、SQLAlchemy 2.x 兼容；SQLAlchemy 2.x 官方支持 Python 3.7+。Python 3.12 处于安全修复阶段，官方预计支持至 2028-10。建议按用户指定使用 Python 3.12；后续锁定 FastAPI、Pydantic、SQLAlchemy、Uvicorn 的具体版本并在干净 prefix 环境解析依赖。
- Conda 管理解释器，pip 只在激活 RemoteAgent prefix 或调用 prefix 下 Python 时使用。维护 `environment.yml` 与 `requirements.txt`，避免 base 安装。服务计划任务显式使用环境 Python，不依赖 shell 激活。
- 当前 Conda 22.9.0 版本较旧；不要为此阶段升级或修改 base。开发阶段先验证它能否解析 Python 3.12 和目标依赖；若不能，再提交单独的环境管理方案供用户审核。
- `.gitignore` 应排除 `.conda/`、`__pycache__/`、`*.py[cod]`、`.pytest_cache/`。

## 3. Codex CLI

本机 `config.toml` 中有模型 `gpt-6-luna` 和自定义 provider 段，`wire_api="responses"`；provider endpoint 与 token 值未读取/输出。`disable_response_storage` 未显式设置。Codex CLI 帮助确认：

- `codex exec` 可非交互运行，支持 `--json` JSONL 事件、`-C` 指定目录、`--ephemeral` 不持久化。
- `codex exec resume` / `codex resume` 可按 Session ID 恢复；`--last` 只是最近会话选择，不能作为项目会话映射。
- 按 ID 恢复和多会话管理具备 CLI 能力基础；自定义 Provider 下本地历史落盘与恢复需用隔离测试项目验证。
- 官方 Codex 资料说明本地 thread history/resume 可在 Responses `store:false` 下继续工作；这不等于已验证当前 CLI 配置中的 `disable_response_storage=true` 行为。

## 4. Claude Code

CLI 帮助确认 `-p/--print` 非交互模式、`--output-format stream-json`、`--session-id`、`--resume`、`--bg`、`claude agents` 与 `claude stop`。用户级目录 `C:\Users\ZhangKun\.claude\projects` 存在 6 个会话目录。会话原始数据由 Claude CLI 管理，不直接编辑。应基于明确 Session ID 恢复，固定 cwd；非交互+恢复+停止的完整组合仍需在后续隔离验证。

## 5. QQ 机器人

腾讯官方文档列有 QQ 单聊、频道私信、群聊和频道场景的 API/WebSocket；个人开发者默认仅开放 QQ 频道，消息列表单聊和群聊暂不开放。消息列表单聊和频道私信不是同一种入口。部分回复依赖收到消息后的有效期，主动消息有数量限制；正式环境新增机器人还可能要求公网 IP 白名单。官方 Bot 文档仓库可查看附件和媒体能力，但个人资格下的收发范围、当前频控和审核结果必须在开发者控制台核实。

结论：技术协议可行，个人用户通过私聊使用的资格未确认，属于阶段 1 前置风险。需要确认官方个人开发者是否允许目标消息列表私聊；若不允许，考虑 QQ 频道私信或替代渠道，不使用未授权协议。

## 6. 百度网盘

百度网盘 MCP 官方仓库列出 OAuth 授权、查询、建目录、上传等操作；本地文件上传要求 stdio。文档明确个人用户是限时体验，正式服务申请以企业开发者为前提。官方工具描述支持 ondup 冲突策略，需配置为 fail/newcopy，不能默认 overwrite。

结论：接口能力足够，但长期个人账户资格、正式 OAuth 授权/限额和 MCP 分发条件未确认。开发前先验证账号资格、授权和目标目录访问，再实现文件扫描、审批、冲突检测和上传后校验。

## 7. SSH、arXiv 与其他模块

- SSH：Host Alias 存在；因 sandbox shim 拦截 SSH 命令，无法验证认证、集群返回或 `squeue`/`sinfo` 实际输出。必须保留只读命令白名单并后续在本机验证。
- arXiv：公开 API 支持按关键词查元数据和下载 PDF；具体查询字段、排序、节流与重试策略应依官方 API 用户手册实现，下载文件落项目目录。
- FastAPI + SQLAlchemy + SQLite + WebSocket 适合单机管理服务；较长任务应由可恢复 Worker 管理，避免依赖 Web 请求生命周期。

## 8. 参考资料

- [QQ Bot 官方文档仓库](https://github.com/tencent-connect/bot-docs/blob/main/docs/README.md)
- [QQ Bot 消息发送与限制](https://github.com/tencent-connect/bot-docs/blob/main/docs/develop/api-v2/server-inter/message/send-receive/send.md)
- [Codex Agents API 概览](https://developers.openai.com/api/docs/guides/agents-api/overview)
- [Codex 本地 thread 与 store=false 说明](https://developers.openai.com/siwc/token-sharing-open-source/preview-limitations)
- [Codex CLI 与 app-server 集成方向](https://developers.openai.com/blog/codex-as-a-platform)
- [百度网盘 MCP 官方仓库](https://github.com/baidu-netdisk/mcp)
- [SQLAlchemy 2.x 概览](https://docs.sqlalchemy.org/en/20/intro.html)
- [Python 3.12 生命周期](https://www.python.org/downloads/release/python-31215/)
- [Python 版本支持状态](https://devguide.python.org/versions/)

## 9. 未决风险

1. QQ 个人开发者私聊场景资格、审核与网络白名单。
2. 百度网盘个人账户长期正式授权资格。
3. Codex 自定义 Responses Provider 和禁用响应存储设置的会话恢复组合行为。
4. 当前沙箱无法验证 SSH 真实连接与集群 API 输出。
5. Claude 非交互/后台任务停止与会话落盘在目标使用模式下的细节。
6. Conda 22.9.0 较旧；Python 3.12 上最终锁定依赖的 Conda/pip 解析与 Windows wheel 兼容性，需在获准创建新环境时实测，不能通过升级 base 来规避。
