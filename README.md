# CryptoMonitor - 加密货币监控系统

📊 **实时市场监控 + LLM 智能分析**

---

## 📊 核心功能

### 1. 实时监控

- WebSocket 连接 Binance Futures
- 实时价格、成交量、持仓量监控
- 多维度数据采集

### 2. LLM 智能分析

- 集成大语言模型分析
- 市场情绪判断
- 交易信号生成

### 3. 连接管理

- 自动重连机制
- 心跳检测
- 故障恢复

---

## 🔧 技术栈

- **语言**: Python 3.12
- **WebSocket**: Binance Futures WebSocket
- **LLM**: 大语言模型 API
- **数据处理**: pandas, numpy

---

## 📁 项目结构

```text
CryptoMonitor/
├── main.py                 # 服务入口
├── monitors.py             # 行情和持仓监控
├── connection_manager.py   # WebSocket 连接管理
├── symbol_manager.py       # 监控合约筛选
├── signal_deduplicator.py  # 同类信号去重
├── signal_window.py        # 提醒间隔和启动边界
├── llm_agent.py            # 模型调用
├── utils.py                # 报警记录、图表和消息发送
├── config.py               # 运行配置
├── shared/                 # 共用的币安请求限流器
├── tools/                  # 手动维护、审计和发布工具
├── tests/                  # 自动化测试
├── deploy/                 # 部署和同步脚本
├── alerts.db               # 报警历史
└── top_rank_snapshot.json  # 排名快照
```

主服务仍从仓库根目录的 `main.py` 启动。历史回测、画图脚本和研究数据已单独归档。

### 维护工具

从仓库根目录运行下列命令。统计工具只读已有的 `alerts.db`，不会在工作目录里创建新库。

```bash
python3 tools/view_stats.py
python3 tools/analyze_alerts.py
```

更新报警后的行情数据时，`python3 tools/update_alert_outcomes.py 100` 单次最多处理 100 条，`python3 tools/reanalyze_all.py` 连续分批处理。两者都会查询行情并写入 `alerts.db`。

如果已配置定时任务，请用 `crontab -l` 检查更新和分析命令，将旧脚本路径改为 `tools/update_alert_outcomes.py` 和 `tools/analyze_alerts.py` 的绝对路径，保留原有的解释器、执行时间和日志设置。

### 其他工具

- `tools/refresh_tradifi_whitelist.py` 查询币安并打印白名单候选。
- `tools/audit_signal_completeness.py` 核对历史信号，`tools/rebuild_signals.py` 使用缓存重建信号并写入 `backtest_results/`。两个命令在系统临时目录下共用 `backtest_cache_v8/`，应在同一个环境中运行。
- `tools/push_report_to_tg.py` 和 `tools/upload_release_assets.py` 分别发送报告和上传发布附件，使用前请核对目标与文件。

---

## 🚀 快速开始

### 1. 安装依赖

```bash
cd /root/CryptoMonitor
python3 -m venv venv
source venv/bin/activate
pip install websockets requests pandas numpy aiohttp
```

### 2. 配置

```bash
# 编辑配置文件
vim config.py

# 关键配置
LLM_API_KEY = "YOUR_LLM_API_KEY"
LLM_MODEL = "qwen-plus"
BINANCE_WS_URL = "wss://fstream.binance.com/ws"
```

### 3. 启动

```bash
# 手动启动
source venv/bin/activate
python -u main.py > monitor.log 2>&1 &

# 或使用 systemd
systemctl enable cryptomonitor
systemctl start cryptomonitor
```

### 4. 查看状态

```bash
# 查看服务状态
systemctl status cryptomonitor

# 查看日志
tail -f monitor.log

# 查看进程
ps aux | grep "python.*main.py"
```

---

## 📈 监控维度

### 1. 价格监控

- 实时价格更新
- 价格异动检测
- 突破信号识别

### 2. 成交量监控

- 实时成交量
- 量比计算
- 放量信号检测

### 3. 持仓量监控

- 未平仓合约数
- 持仓量变化
- 大户动向分析

---

## 🔐 安全配置

Git 已跟踪 `config.py`。请通过运行环境提供密钥和连接信息，避免将它们写入仓库。将已跟踪的文件加入 `.gitignore` 不会停止跟踪。

提交前请检查暂存内容，排除凭据、日志、运行数据和研究导出文件。

---

## 📝 模块说明

### main.py

主程序入口，负责：
- 初始化各模块
- 启动监控循环
- 异常处理

### monitors.py

监控器实现，负责：
- 多维度数据采集
- 实时监控逻辑
- 信号生成

### connection_manager.py

连接管理，负责：
- WebSocket 连接
- 自动重连
- 心跳检测

### llm_agent.py

LLM 代理，负责：
- 调用大语言模型 API
- 市场情绪分析
- 交易建议生成

### symbol_manager.py

币种管理，负责：
- 币种列表维护
- 成交额筛选
- 动态添加/删除

### utils.py

工具函数，负责：
- 数据处理
- 图表生成
- 日志记录

---

## 🐛 已知问题

1. **字体文件大** - SimHei.ttf 约 9MB，已加入 .gitignore
2. **LLM API 成本** - 高频调用可能产生较高费用
3. **WebSocket 断连** - 已添加自动重连，但极端情况可能丢失数据

---

## 📝 版本历史

### v1.0.0 (2026-03-23)

- ✅ WebSocket 实时监控
- ✅ LLM 智能分析
- ✅ 多维度数据采集
- ✅ 自动重连机制
- ✅ 币种动态管理

---

## 📞 支持

- **GitHub**: https://github.com/SuoLuo1/CryptoMonitor
- **问题反馈**: 提交 Issue

---

## 📄 License

MIT License
