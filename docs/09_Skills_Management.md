# Skills 与 Python 环境管理

## 1. Codex 已有 Skills

当前 Codex 环境已提供 `skill-creator` 与 `skill-installer`，并提供其他系统能力。阶段 0 不安装重复 Skill。将来需要新增 Skill 时先检查已有 Skill 与项目文档，优先复用。`skill-creator` 用于按需创建 Skill，`skill-installer` 用于发现/安装已有 Skill；两者都不能替代后端实际工具能力或权限校验。

## 2. 项目级 Skills 规划

项目级路径：`D:\RemoteAgent\.agents\skills\`。当前只做规划，不创建目录或 Skill 文件。

| 候选 Skill | 计划职责 | 创建条件 |
|---|---|---|
| `python-backend` | RemoteAgent Python 结构、配置与日志约定 | 多次开发任务反复需要项目特定步骤时 |
| `fastapi-development` | API、依赖注入、WebSocket、认证模式 | 现有技能无法覆盖项目约束时 |
| `database-design` | SQLite/SQLAlchemy schema、迁移和事务规则 | 数据库实现约定稳定后 |
| `agent-integration` | Codex/Claude CLI Adapter 调试和会话映射流程 | 两个 Adapter 的验证流程沉淀后 |
| `security-review` | RemoteAgent 权限边界与审批审查清单 | 规则需被多个任务稳定复用时 |
| `testing` | 项目验证命令、隔离测试环境与覆盖重点 | 测试方案形成后；不重复通用测试知识 |

这些是候选，不代表都应创建。创建需由用户审核，Skill 应精简、可复用、只写项目专属工作流，不复述根目录 `AGENTS.md`。

## 3. Claude Code 兼容性

Codex Agent Skills 通常以 `SKILL.md` 及其资源目录描述。Claude Code 有自己的 Skills/commands 发现约定，二者不应被假设完全兼容。后续若两端都需调用同一工作流，优先维护单一规范化内容并通过薄包装/文档链接复用；只有发现格式或发现机制不兼容时才维护 Claude 兼容入口，避免复制维护全文。真实目录、frontmatter 和加载行为需按当时官方文档验证。

## 4. Skills 与 AGENTS.md 的分工

- `AGENTS.md`：长期有效的项目级行为约束与通用边界，说明仓库规则、权限原则、编码约定。
- Skill：按需触发的具体流程或知识包，说明如何完成某类重复任务、调用什么已授权工具、如何检查结果。
- Skill 不授予权限，不执行外部服务操作，也不得绕过 RemoteAgent 后端审批。SSH、arXiv、网盘等能力必须由后端模块实现并授权。
- 不能用 Skill 取代 API 输入校验、身份认证、项目路径白名单或操作审批。

## 5. Conda 环境规范

- Anaconda 根目录为 `D:\Anaconda`，Conda 版本 22.9.0，当前 base Python 3.9.13。RemoteAgent 不使用 base 或系统 Python。
- 环境 prefix：`D:\RemoteAgent\.conda\`；推荐 Python 3.12。当前目录不存在，阶段 0 不创建。
- 经用户授权进入开发阶段后运行：

```powershell
conda create --prefix D:\RemoteAgent\.conda python=3.12
conda activate D:\RemoteAgent\.conda
python --version
where.exe python
```

- 仅在激活该环境后用 pip 安装项目依赖；也可显式调用 `D:\RemoteAgent\.conda\python.exe -m pip`（需环境创建后验证实际解释器位置）。禁止在 base 中安装 RemoteAgent 依赖。
- 项目根维护 `requirements.txt`（Python 包依赖）和 `environment.yml`（Conda 环境规格及 pip 包列表）；开发时更新并锁定可复现版本。
- 当前 Conda 为 22.9.0，版本较旧。创建环境前先评估对 Python 3.12 的求解能力；不得为升级 Conda 而擅自修改 base，若无法求解则先另行审核环境管理方案。
- VS Code Python Interpreter 指向该 prefix 内 Python。Worker、Uvicorn 和 Windows Task Scheduler 使用绝对解释器路径、明确 cwd 和最小环境变量；不依赖终端激活。
- `.gitignore` 必须排除 `.conda/`、`__pycache__/`、`*.py[cod]`、`.pytest_cache/`，禁止提交环境二进制。
- 不升级或修改 base、Automation、Calculation、DL、git-tools 等其他科研环境。

## 6. Python 版本依据

FastAPI/Pydantic 当前生态支持 Python 3.12，SQLAlchemy 2.x 支持 Python 3.7 以上。Python 3.12 已处于安全维护阶段，官方生命周期预计到 2028 年 10 月；因此符合当前需求并比本机 base Python 3.9 更新。最终具体依赖版本与 Windows wheel 兼容性必须在独立 prefix 环境中解析验证。

参考：[Python 3.12 生命周期](https://www.python.org/downloads/release/python-31215/)、[SQLAlchemy 2.x](https://docs.sqlalchemy.org/en/20/intro.html)、[FastAPI 发布说明](https://fastapi.tiangolo.com/release-notes/)。
