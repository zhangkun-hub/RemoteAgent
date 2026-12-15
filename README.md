# RemoteAgent

本机 AI Agent 远程管理系统。当前为阶段 1 项目骨架，架构设计见 `docs/`。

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

该骨架暂不包含 Agent 执行、QQ、SSH 或网盘功能。
