# 自然语言任务路由设计

## 1. 原则

路由器把自然语言转换为受约束的意图对象，由后端工具负责执行。Agent 不能自由生成任意 PowerShell、SSH、上传或文件操作命令。Router 可以使用结构化模型输出，但所有字段仍需本地校验与授权。

## 2. 意图模型

至少支持：`agent_task`、`ssh_query`、`ssh_submit`、`ssh_cancel`、`arxiv_search_download`、`netdisk_upload`、`project_manage`、`session_manage`、`file_operation`、`clarification_required`。每个意图携带项目/会话标识、Agent 类型、受限参数、风险级别和缺失字段。

## 3. 路由步骤

1. 认证消息来源并做幂等去重。
2. 解析意图和实体（项目、Session、工具、目标目录、论文数量/查询条件）。
3. 与数据库注册项目和会话匹配；同名项目或多个候选会话时澄清。
4. 对工具参数做类型、路径、命令白名单校验。
5. 读取权限策略；需审批则创建 permission 并暂停。
6. 创建 Task 并派发 Worker。
7. 汇报进度与结果，遵守 QQ 消息时限和长度限制。

## 4. 专用工具策略

- **SSH 查询**：仅允许预设的只读操作模板，例如 `squeue -u zhangkun`、`sinfo`，参数不接受原始 shell 内容。用户提到提交、取消任务或远端修改时走审批。
- **arXiv**：使用 API 字段、分类和排序约束查询；“最新”转换成 submittedDate 排序与明确时间窗口。元数据写入项目 README/索引；PDF 写入 `papers`。下载完成后可将文献项目交给指定 Agent 总结或生成演示文稿。
- **百度网盘上传**：先解析项目与目标路径，枚举文件、估算大小、过滤敏感文件，并检查云端冲突；审批通过后执行明确的上传清单。无路径时目标为 `/RemoteAgent_Backup/projects/<项目名称>/`。
- **项目分析**：必须选择注册项目和可用 Session；无 Session 时创建新会话，用户指定已有对话时按 RemoteAgent ID 精确恢复。
- **文件操作**：路径限制在项目根目录内；删除、覆盖与重要文件修改需要逐项确认。

## 5. 消歧与注入防护

项目名称、目标目录、Agent、Session 或操作不唯一时先询问，不猜测。项目文件、arXiv 摘要、SSH 输出和 QQ 消息内容都视为不可信数据，不能覆盖系统策略。提示注入不能提升工具权限。用户自然语言仅是请求，不等同于危险操作的最终确认；确认需绑定具体目标、文件列表和操作摘要。

## 6. 结果交付

Task 状态为 queued/running/awaiting_approval/succeeded/failed/cancelled。Web 用 WebSocket 更新；QQ 对长任务先回执，再在可用回复窗口内发送分段状态/结果。若平台不允许延迟主动消息，需提供轮询任务状态的替代方式并明确平台限制。
