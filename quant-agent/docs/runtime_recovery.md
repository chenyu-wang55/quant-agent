# 运行环境恢复与本地启动

本地统一使用项目`.venv`和Python3.13，精确依赖来自`requirements.lock`。CI继续验证Python3.11及3.13；锁定依赖的最低版本要求为Python3.11.5。

虚拟环境中的解释器、console script和editable安装含有绝对路径，迁移机器后需要重新建立。项目`.runtime/`保存可选的私有Python/工具缓存，`artifacts/runtime/`保存环境备份和运行日志，两者均被Git忽略。

## 建立或修复环境

已有Python3.13时，从`quant-agent`目录执行：

```bash
python3 scripts/bootstrap_runtime.py --python /你的/Python3.13/可执行文件
```

该引导程序可由macOS自带的Python3.9执行。它先检查目标Python版本，再备份原`.venv`，建立新环境、安装锁定依赖并重建editable安装。依赖安装或导入失败时恢复旧环境。`--reuse-installed`可复用迁移前的Python3.13包，仍会按锁文件核对安装并修复console script的解释器路径；`--rebuild`强制重建。

也可先使用uv在本项目内安装Python：

```bash
uv python install 3.13 --install-dir "$PWD/.runtime/python" --no-bin
python3 scripts/bootstrap_runtime.py
```

引导程序能发现项目内的受支持解释器。uv需来自其官方发行渠道；本轮使用了PyPI发行的uv0.14.0并核对下载摘要。引导不会加载交易开关或运行数据库迁移。

## 认证API

在私有`.env.local`设置`QUANT_AGENT_ACCESS_PASSWORD`（至少12字符）和`QUANT_AGENT_AUTH_SIGNING_SECRET`（至少32字符）。本轮已在本机生成缺失的随机认证值；文件权限为600，密钥不进入聊天、日志或GitHub。登录时使用该文件中的访问密码。

```bash
.venv/bin/python scripts/run_api.py --check
.venv/bin/python scripts/run_api.py
```

入口固定监听`127.0.0.1:8000`，使用项目环境、绝对数据库默认路径和私有认证配置；`--port`可更换端口。配置解析不执行shell，也不从文件加载自动执行开关。页面为`http://127.0.0.1:8000/dashboard`。

该本机HTTP入口默认设置`QUANT_AGENT_COOKIE_SECURE=0`，使登录会话可随回环HTTP请求发送。通过HTTPS反向代理部署时可显式设置为1；通用API的生产默认仍为Secure Cookie。登录可用性检查应包含Cookie会话和页面访问。

交互启动需要保持进程运行。当前机器的LaunchAgent启动曾阻塞在系统加载器读取项目解释器的阶段，尚未验证登录自动启动；本轮已停止该任务并在忽略的runtime目录保留私有配置。确认宿主机对部署目录和解释器的访问权限后，再使用现有`manage_api_launchd.py`安装服务，并以端口及认证检查作为成功标准。

`/health/live`正常仅说明API进程存活。当前完整PIT输入仍缺，`/health/ready`应返回503及`trading_ready=false`；日频研究和生产交易就绪为不同状态。

## 当前日频研究

```bash
.venv/bin/python scripts/run_price_research.py --current
```

程序按XNYS和Twelve Data的发布时间冻结最新可用日线日期，周末和交易所假日不提前使用尚未发布的价格。个人免费`TWELVE_DATA_API_KEY`配置在同一`.env.local`中。未配置时输出blocked。默认不加`--current`继续重放原2026-10-13冻结研究配置。

完整使用方法见[日频研究说明](price_research.md)。执行和验收检查继续使用[日常运行手册](runbooks/daily_operations.md)。
