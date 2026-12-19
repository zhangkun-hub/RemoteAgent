# RA-P1 浏览器人工验收记录

## 验收范围

本记录汇总 RA-P1 本地 Web 前端在真实浏览器中的最终人工验收结果。验收使用：

- 本机 Chrome / Edge。
- 仅监听 `127.0.0.1` 的隔离 FastAPI 服务。
- 系统临时目录中的独立 SQLite 数据库。
- 专用合成账户。
- 未创建 Project、Session、Task 或 Approval。
- 未启动 Worker、Supervisor、Scheduler 或真实 Provider。

Node Mock DOM / Mock Fetch 测试继续作为自动化回归证据，但不替代本记录中的真实浏览器人工验收。

## 基础页面与认证

| 检查项 | 结果 |
|---|---|
| 首页加载 | VERIFIED |
| CSS / JavaScript 加载 | VERIFIED |
| 合成账户登录 | VERIFIED |
| 浏览器刷新后的 Session 恢复 | VERIFIED |
| Logout | VERIFIED |
| Project 空状态 | VERIFIED |
| Session 空状态 | VERIFIED |
| Task 空状态 | VERIFIED |
| Approval 空状态 | VERIFIED |
| History 空状态与状态筛选 | VERIFIED |

## 网络异常与恢复

| 检查项 | 结果 |
|---|---|
| 正常网络下 `GET /api/tasks?offset=0&limit=100` 返回 HTTP 200 | VERIFIED |
| 脱机状态下请求失败并显示符合预期的错误提示 | VERIFIED |
| 恢复网络后重新请求成功，页面恢复正常 | VERIFIED |

## 响应式视口

以下尺寸均在真实浏览器中完成检查，结果正常：

| 视口 | 结果 |
|---|---|
| `360 × 800` | VERIFIED |
| `390 × 844` | VERIFIED |
| `768 × 1024` | VERIFIED |
| `1366 × 900` | VERIFIED |

## 键盘交互与无障碍基础检查

| 检查项 | 结果 |
|---|---|
| Tab 导航 | VERIFIED |
| Shift + Tab 反向导航 | VERIFIED |
| Enter 激活 | VERIFIED |
| 方向键操作 | VERIFIED |
| Space 激活 | VERIFIED |
| 键盘焦点具有明显视觉提示 | VERIFIED |

## 自动化与代码审计基线

以下结果来自 RA-P1-Final-Fix 的自动化回归；本次文档更新没有重新运行测试：

```text
Frontend tests: 122 passed
Full regression: 709 passed, 3 skipped
JavaScript syntax: PASS
git diff --check: PASS
RA-P1-Final code audit: PASS WITH NOTES
```

## 验收边界

- 本次浏览器验收没有创建真实 Task。
- 没有执行真实 Approval 或 Cancel。
- 没有启动生产 Worker、Supervisor 或 Scheduler。
- 没有调用真实 Provider。
- 没有访问或修改正式数据库。
- 没有启用公网或局域网访问。
- 远程手机访问、QQ Bot、真实 Provider E1 和 RA-P2 不属于本轮已验证范围。

## 最终状态

```text
Real desktop browser: VERIFIED
Real mobile viewport: VERIFIED
Remote phone access: NOT IMPLEMENTED
QQ Bot: NOT IMPLEMENTED
Real Provider E1: NOT AUTHORIZED
RA-P2: NOT STARTED
```
