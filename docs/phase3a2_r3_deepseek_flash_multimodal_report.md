# 阶段 3A-2-R3：DeepSeek Flash 切换与多模态兼容性审计报告

## 1. R2 修复后的 Worker 恢复完整性结论

结论：**R2 只解决了“Worker 不再崩溃”，没有解决“任务恢复/续接”。**

- 修复后：`_execute` 捕获 `SupervisorUnavailable` 后返回并保留 `current_task_id`；`run_once` 通过 `_has_owned_task()` 不再调用 `claim_next`，Worker 进入轮询等待，不会因 `DomainError(409)` 崩溃。
- 未解决：`_execute` 已退出，原 `read_output` 序列游标、`RemoteManagedProcess` 句柄、Adapter 内部状态全部随该次调用丢失；Worker 没有任何路径“重新附着到原 execution_id”并恢复读取 stdout/stderr 或完成终态。
- 后果：只要 Worker 进程存活，任务会一直保持 `running` 且永久持有执行锁；只有 Worker 进程退出后，Supervisor 的 `_monitor_workers` 才会把任务置为 `interrupted`。
- 安全结论：**不允许自动重新执行 Prompt**。原执行不可安全续接时，应进入“人工恢复/interrupted”路径，而不是重放 Agent 任务；不得为自动恢复绕过 `process.stop_confirmed`。
- 建议（后续 R4，本次不实现）：Worker 侧增加“有限次恢复探测 → 失败则 close() 确认停止 → 任务转 interrupted（人工复核）”的 fail-closed 收口，或 Supervisor 对“Worker 存活但执行无法续接”的超时监测。

## 2. 当前 Codex 0.148.0 图片输入能力

实测证据（只读，未发真实请求）：

- `codex exec --help`（0.148.0）包含 `-i, --image <FILE>...`：`Optional image(s) to attach to the initial prompt`。
- 0.148.0 原生二进制包含以下字符串：`model_catalog_json`、`model_catalog`、`input_modalities`、`minimal_client_version`、`--image`、`input_image`、`image_url`。
- 二进制不包含 `deepseek-flash`、`deepseek-v4-pro`（模型名非内建，符合预期）。

结论：

- 0.148.0 **有** `--image` 参数与模型目录/模态机制（`model_catalog_json`、`input_modalities`、`minimal_client_version`）。
- DeepSeek 官方 Flash 模型目录声明 `minimal_client_version = 0.164.0`。0.148.0 < 0.164.0，因此按官方目录**大概率会拒绝 `deepseek-flash` 或退化为无目录的 fallback 元数据**（与本项目此前观察到的 `Model metadata ... not found. Defaulting to fallback metadata` 一致）。
- 即使通过本地自定义目录绕过版本门槛，0.148.0 能否真正把图片以 `input_image` 发给自定义 Responses Provider，**尚未验证**（需真实但受限的测试）。

| 能力层 | 状态 |
| --- | --- |
| DeepSeek 模型本身支持图片（Flash） | 官方支持（JPEG/PNG/GIF/WebP） |
| Codex CLI 0.148.0 识别图片 | 部分：有 `--image` 与模态机制，但受 `minimal_client_version` 门槛约束 |
| CodexAdapter 能传递图片 | 未实现（argv 构造未加 `--image`） |
| RemoteAgent API 能接收图片 | 未实现（Task 仅 `description` 文本） |
| 完整多模态 E2E | 未验证 |

## 3. DeepSeek Flash 配置方法

当前 `deepseek-v4-pro` 出现位置（源码/配置/测试/文档，排除 `__pycache__`）：

- `backend/settings.py`：`codex_deepseek_model = "deepseek-v4-pro"`（默认值）
- `config/codex/deepseek_config.toml`：`model = "deepseek-v4-pro"`
- `data/codex_home_deepseek/config.toml`：运行期部署副本，与模板一致
- `tests/test_codex_provider.py`：`assert spec.model == "deepseek-v4-pro"`
- `docs/phase3a2_deepseek_provider_report.md`：文档描述

切换为 `deepseek-flash` 的最小改动：

1. `backend/settings.py`：`codex_deepseek_model = "deepseek-flash"`。
2. `config/codex/deepseek_config.toml` 模板：`model = "deepseek-flash"`。
3. `tests/test_codex_provider.py`：断言改为 `deepseek-flash`。
4. `docs/phase3a2_deepseek_provider_report.md`：同步描述。
5. 运行期 `data/codex_home_deepseek/config.toml`：该文件与旧模板逐字节一致，可安全做一次“仅替换 `model =` 行”的受控迁移；**不得覆盖其他任何内容**。由于部署逻辑是“仅不存在时写入”，改模板不会自动改运行文件，迁移步骤需显式执行或由用户手工编辑。

保持：OpenAI Provider 与 `data/codex_home` 完全不受影响；DeepSeek 独立 CODEX_HOME 与 Credential Manager 凭证不变；模型名不写死在业务逻辑中，仍由 `ProviderSpec.model` 从 settings 注入。

## 4. 需要修改的文件及最小改动

仅模型切换（无图片）：

- 见第 3 节 5 个位置。

若需要模型目录声明图片能力（`models.json`）：

- 新增静态模板 `config/codex/deepseek_models.json`（声明 `deepseek-flash` 的 `input_modalities=["text","image"]`），并在 `config/codex/deepseek_config.toml` 中通过 0.148.0 实际支持的字段引用；该字段的精确键名与 schema **需先在本机隔离环境验证**，未验证前不得写入运行配置。

## 5. 是否需要并行升级 Codex

建议：**是，但并行安装独立版本，不覆盖 0.148.0**。

- OpenAI Provider 继续固定 0.148.0。
- DeepSeek Provider 使用独立目录安装的 0.164.0（官方 Flash 目录的 `minimal_client_version` 起点），验证图片输入；若后续官方更高稳定版有明确收益，再在隔离环境评估。
- 配置上为每个 Provider 增加独立的 Node/Codex JS/期望版本路径（`codex_deepseek_node_exe` / `codex_deepseek_js_entry` / `codex_deepseek_expected_version`），默认值暂时指向现有 0.148.0 路径以保持兼容；切到独立版本时仅改配置。
- 不使用全局 PATH 隐式选版本；不修改现有 npm 全局安装；**不运行 DeepSeek 官方一键脚本**（其示例会把 `experimental_bearer_token` 写进 config.toml，破坏本项目 Credential Manager + `env_key` 安全方案）。

## 6. 完整多模态任务输入架构（设计，不实现）

现状：`TaskCreate` 仅有 `description: str`；Task ORM 无附件字段；CodexAdapter 未构造 `--image`。

最小设计：

1. API：`POST /api/tasks` 增加可选 `image_paths: list[str]`（先接受已上传到受控目录的路径；完整 multipart 上传后续再做）。
2. 存储：专用附件目录（如 `data/attachments/<task_id>/`）或已注册项目目录内的受控位置；不把图片字节写进 SQLite。
3. 限制：单任务图片数量上限（如 ≤8）、单张大小上限、白名单格式 JPEG/PNG/GIF/WebP；超限即 422。
4. 安全：路径 `resolve` 后必须位于授权项目 root 或专用附件目录；拒绝重解析点/符号链接逃逸；复用现有 Path 校验。
5. 传递：CodexAdapter 按序构造 `argv + ["--image", path1, "--image", path2, ...]`（或 `-i path1 -i path2`）。
6. 审计：只记录“图片路径 + 大小 + 校验结果”到 TaskEvent metadata，不记录 Base64/二进制，不写普通日志与 JSONL 审计。
7. 失败：路径无效、格式不支持、CLI 版本不支持图片时明确报错终结，**不得静默忽略图片附件**。

## 7. API Key 安全方案

- 继续使用 `env_key = "DEEPSEEK_API_KEY"` + Windows Credential Manager（`RemoteAgent/Codex/deepseek`）。
- Key 只在 `build_provider_env` 读取并注入当次子进程环境；不写 TOML/JSON/源码/日志/TaskEvent；不使用 `experimental_bearer_token`。
- 本轮不读取、不打印、不修改现有凭证。

## 8. 离线测试结果

- 本阶段**未做代码改动**，因此未新增测试，也未运行真实 API。
- 已有离线测试基线：R2 的 48 项（IPC 重试、Worker 所有权保留、EOF 收尾超时、Provider/凭证/CLI/JSONL）仍有效。
- 待授权实现模型切换后，应更新 `tests/test_codex_provider.py` 并补齐：OpenAI 默认不变、DeepSeek 默认 `deepseek-flash`、Key 仍从 Credential Manager、两套 CODEX_HOME 隔离、Provider 与 Model 可分别配置、`--image` argv 顺序、不支持图片的 CLI 明确报错、文本 Task 兼容。

## 9. 当前已知限制

- 0.148.0 对 `deepseek-flash` 受官方 `minimal_client_version=0.164.0` 门槛限制；图片输入的端到端行为未验证。
- 运行期 `data/codex_home_deepseek/config.toml` 需要一次受控迁移（模板改动不会自动生效）。
- 自定义 `models.json`/`model_catalog_json` 的精确配置键名在 0.148.0/0.164.0 下的实际行为需隔离验证。
- Worker 故障后的“任务恢复/续接”未实现，当前只能人工中断复核，不可自动重放 Prompt。

## 10. 推荐的分阶段实施顺序

1. 仅模型切换（`deepseek-v4-pro` → `deepseek-flash`），不含图片；离线测试全绿。
2. 隔离安装独立 Codex 0.164.0 供 DeepSeek 使用；配置 per-provider CLI 路径；验证 `deepseek-flash` 文本调用与官方模型目录。
3. 验证图片：`codex exec --image` 在 0.164.0 + DeepSeek 下真实（但受控）E2E。
4. 实现 RemoteAgent 图片附件最小链路（API/校验/存储/`--image` argv/审计），离线测试。
5. Worker 恢复收口（R4）：不可续接时人工中断路径，不自动重放。

本阶段为审计与设计，未修改代码、未修改数据库与凭证、未执行真实 API、未做 Git 提交。
