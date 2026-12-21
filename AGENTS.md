# zsdtdx — Agent 工程指南

本文件面向需要阅读和修改本项目的 AI coding agent。项目全部源码、注释与文档以**中文**为主，新增注释/文档请保持中文。

## 1. 项目概述

`zsdtdx` 是一个面向 A 股/期货行情场景的 Python 封装库，参考 pytdx 生态提供统一 API、连接池、重试和并行抓取能力。部分请求组包与回包解析已按实盘抓包重新实现，并非对 `pytdx` 的直接二次封装或运行时依赖；归属说明见 `THIRD_PARTY_NOTICES.md`。

- **名称**：`zsdtdx`
- **版本**：`3.0.18`（同时定义在 `pyproject.toml` 与 `src/zsdtdx/__init__.py`）
- **许可证**：MIT（见 `LICENSE`）
- **Python 要求**：`>=3.10`
- **核心依赖**：`numpy`、`numba`、`pandas`、`PyYAML`、`six`。手工资源基准使用可选依赖 `psutil`

主要对外能力：

- 标准/扩展行情连接管理（`get_client`、`set_config_path`）
- 股票代码表、期货列表查询
- 股票所属板块（`get_stock_concepts`：`infoharbor_block.dat` 概念/风格/指数，`tdxhy.cfg` + `zhb.zip` 内 `tdxzs.cfg`/`tdxzs3.cfg` 基础行业与研究行业中类/小类；不含补充成分）
- 股票/指数/板块指数 K 线（同步 + 异步并行；任务类见 `kline_task.py`）
- 商品期货 K 线
- 全市场股票统计宽表（`get_stock_stat`）与期货实时最新价
- 历史除权除息、分红送转与股本变动（`get_stock_his_xdxr`，支持全市场和指定股票）
- 公司信息
- 运行时失败/元数据 introspection

## 2. 目录结构

```
.
├── pyproject.toml              # 项目配置、pytest 入口、setuptools 打包
├── MANIFEST.in                 # 打包时额外包含的静态文件
├── README.md                   # 完整 API 文档与默认 config.yaml 示例
├── CHANGELOG.md                # 版本变更记录
├── LICENSE / THIRD_PARTY_NOTICES.md
├── src/zsdtdx/                 # 主包
│   ├── __init__.py             # 对外导出入口
│   ├── simple_api.py           # 最外层 get_* 风格 API
│   ├── kline_task.py           # 股票/指数/板块 K 线任务类（用户构造入口）
│   ├── biz/                    # 各领域业务门面（由 simple_api 调用）
│   │   ├── stock_kline.py      # 股票 K 线
│   │   ├── stock_stat.py       # 全市场股票统计宽表
│   │   ├── stock_his_xdxr.py   # 历史除权股本事件明细
│   │   ├── index_kline.py      # 指数 K 线
│   │   ├── block_kline.py      # 板块指数 K 线
│   │   ├── future_kline.py     # 期货 K 线（codes/freq 批入口）
│   │   └── company_info.py     # 公司信息
│   ├── net/                    # TCP 与标准/扩展行情协议
│   │   ├── base_socket_client.py
│   │   ├── hq.py
│   │   └── exhq.py
│   ├── engine/                 # 统一客户端与并行调度
│   │   ├── unified_client.py
│   │   ├── parallel_fetcher.py
│   │   └── adaptive_scheduler.py
│   ├── cache/                  # 码表与板块文件磁盘缓存
│   │   ├── catalog_disk_cache.py
│   │   └── block_file_cache.py
│   ├── util/                   # 异常、工具、日志（内部地基）
│   │   ├── errors.py
│   │   ├── helper.py
│   │   └── log.py
│   ├── params.py               # 市场/K线类型等协议常量
│   ├── config.yaml             # 包内默认配置
│   └── parser/                 # 通达信协议解析器集合
│       ├── base.py
│       ├── infoharbor_block.py  # 板块正文与通达信基础行业
│       ├── get_security_bars.py
│       ├── get_xdxr_info.py    # 批量 0x000F 历史除权股本
│       ├── get_index_bars.py
│       ├── ex_get_instrument_bars.py
│       └── ...（每条协议一个文件）
├── tests/                      # pytest 自动收集
│   ├── test_*.py               # 离线/单元/回归测试
│   └── manual/                 # 手工执行脚本（pytest 不进入）
└── dist/                       # 已构建的 wheel/sdist 产物
```

## 3. 构建与安装

项目使用 `setuptools` 构建：

```bash
# 开发安装（推荐）
pip install -e .

# 构建 wheel/sdist
python -m build
```

打包关键点：

- `pyproject.toml` 中 `tool.setuptools.dynamic.version` 从 `zsdtdx.__version__` 读取版本号。
- `MANIFEST.in` 包含项目说明、许可证及包内 YAML，排除 `tests/`（含 `tests/manual/`）。wheel 只发现 `src/zsdtdx` 及其子包。发布前使用 `py -m pytest tests/test_distribution.py -q` 检查两种产物，需预先安装 `build`。
- 安装后 `config.yaml` 随包分发，作为未调用 `set_config_path()` 时的默认配置。

## 4. 测试命令

### 4.1 pytest（自动收集）

```bash
# 纯离线回归
py -m pytest tests/ -q --ignore=tests/test_simple_api_retry_e2e.py --ignore=tests/test_user_acceptance_tcp_config.py

# 完整回归（包含真实 TCP 探测）
py -m pytest tests/ -q
```

- 3.0.18 发布时完整回归共 633 个用例。离线环境使用上面的纯离线命令。
- `pyproject.toml` 已配置 `pythonpath = ["src"]`、`testpaths = ["tests"]`、`norecursedirs = ["manual", ...]`。
- 不要修改 `tests/` 下现有用例的语义，除非修复接口变更导致的编译/调用错误。

### 4.2 手工脚本（需网络或长时运行）

`tests/manual/` 下脚本不由 pytest 收集，需直接 `py tests/manual/<脚本名>.py` 运行：

```bash
py tests/manual/smoke_index_kline_sync_async_demo.py
py tests/manual/weaknet_inject_retry.py            # 弱网注入，离线
py tests/manual/run_stock_kline_async_full_compare.py
```

注意：

- 多数手工脚本需要访问真实行情服务器，运行前确认网络可达。
- 全量基准脚本会创建 `tests/manual/artifacts/` 产物，验收条件见 `tests/manual/README.md`。
- 手工脚本产生的日志/JSON 产物已被 `.gitignore` 排除。

## 5. 运行与调用约定

### 5.1 配置

启动阶段建议调用：

```python
from zsdtdx import set_config_path
set_config_path(r"D:\configs\zsdtdx.yaml")
```

- 不调用时自动使用包内 `src/zsdtdx/config.yaml`。
- `set_config_path(..., async_background_probe=True)` 默认后台探测 TCP host，不阻塞启动。
- 用户 YAML 可为不完整：以包内默认为底深合并覆盖同名键，丢弃内置不存在的字段；列表（如 `hosts.standard.szshbj`）整段替换。
- 配置文件格式与完整示例见 `README.md`。

### 5.2 主进程连接上下文

需要主进程连接的 API 应包裹在 `with get_client():` 中：

```python
from zsdtdx import get_client, get_stock_stat

with get_client() as client:
    # 市场列表仅保留客户端方法，不再有独立 get_supported_markets 封装
    markets = client.get_supported_markets(return_df=True)
    board = get_stock_stat()
```

属于主进程上下文的 API：

- `get_stock_code_name`
- `get_stock_concepts`（`infoharbor_block.dat` 加 `tdxhy.cfg` 与 `zhb.zip`/`tdxzs.cfg`/`tdxzs3.cfg` 的基础行业与研究行业；不含补充成分；当日码表换成股票名；返回 `{names, map}`；写入共享 `block_catalog.pkl`）
- `get_etf_code_name`（ETF+LOF 并集：`spec/specetfdata.txt` + `spec/speclofdata.txt`；名称优先 `infoharbor_ex.name` 与 `zhb.zip`/`ilong.dat` 合并且同码取 ilong，板块缺名回退 std/`0x044D` 版面短名；当日 `etf_code_name.pkl`；空列表不落盘；不读银河安装目录；不扩宽 `get_stock_code_name`）
- `get_block_names`
- `get_all_future_list`
- `get_future_kline`
- `get_company_info`（sync 返回全文；async 正文只在队列 data 事件，`job.result()` 返回 `total_codes`、`success_codes`、`failed_codes`）
- `get_stock_stat`（默认 054B 同站 4 连接，zhb 与行情重叠，0010 在行情页结束后并发；`quotes_only=True` 只返回 054B 实时列，不拉 0010/zhb；zhb 复用板块命名文件 6h 缓存）
- `get_stock_his_xdxr`（默认取标准码表沪深北股票，指定代码跳过码表。0x000F 每包最多请求 200 只，按声明组数续取。含北交所的查询只走 `szshbj`。返回扁平 `list[dict]`，每条含 `code`、`date`，同日多事件保序，无事件返回 `[]`）
- `get_future_latest_price`
- `get_runtime_failures`
- `get_runtime_metadata`

### 5.3 股票/指数/板块 K 线（任务类 + sync/async）

用户对外入口分两层，均可从 `zsdtdx` 导入：

1. **调用**：`simple_api` 的 `get_stock_kline` / `get_index_kline` / `get_block_kline`。
2. **任务构造**：`kline_task` 的 `StockKlineTask` / `IndexKlineTask` / `BlockKlineTask`（也可用等价 dict）。

sync/async **都不要求**前置 `with get_client()`。抓取连接由并行层进程内常驻 client 管理，不复用 with 内主进程 client：

- `mode="sync"`：在线程执行器中调度，阻塞等待结果，返回 payload 列表。
- `mode="async"`：全局 worker 线程池。行情从 `job.queue` 消费到 `done`；`job.result()` 返回 `total_tasks`、`success_tasks`、`failed_tasks`，不保留行情正文。任务异常仍由 `result()` 抛出。

线程执行器生命周期：

- `prewarm_parallel_fetcher()`：预热 worker（默认不要求全部成功；业务连接按任务侧懒建）。
- `restart_parallel_fetcher(...)`：强制重启线程执行器。
- `destroy_parallel_fetcher()`：释放资源（建议脚本退出前调用）。

K 线数据契约：

- 仅传日期时，股票/指数/板块任务补齐为 `09:30:00` / `16:00:00`。
- `rows` 中 `datetime` 固定为 `YYYY-MM-DD HH:MM:SS`，秒位 `:00`。

## 6. 代码风格与开发规范

### 6.1 语言

- 源码注释、docstring、提交信息、README/CHANGELOG 均以**中文**为主。
- 代码标识符（类名/函数名/变量名）保持项目现有风格（snake_case）。

### 6.2 格式化

- 使用 `ruff format` 对 `src/` 进行格式化（CHANGELOG v1.4.9 起已统一）。
- 当前没有显式的 `ruff.toml` 或 `[tool.ruff]` 配置，使用 ruff 默认规则。
- 提交前建议执行：

  ```bash
  ruff format src
  ruff check src --fix
  ```

### 6.3 模块注释风格

每个模块顶部通常包含：

```text
"""
模块：`xxx.py`。

职责：
1. ...
2. ...

边界：
1. ...
2. ...
"""
```

新增模块或重大修改时，请保持该结构。

### 6.4 依赖管理

- 新增依赖前先在 `pyproject.toml` 的 `[project] dependencies` 中声明。
- 避免引入不必要的重量级第三方库；项目仅依赖 `numpy/numba/pandas/PyYAML/six`，`psutil` 仅用于手工基准。

## 7. 关键架构说明

### 7.1 连接与重试

- `BaseSocketClient` 管理底层 TCP 连接、流量统计。
- `TdxHq_API` / `TdxExHq_API` 分别封装标准/扩展行情协议。
- `UnifiedTdxClient` 在之上提供持久化连接池、自动 host 切换、TCP 延迟探测。
- 重试策略已收敛为固定三步：同连接再试 → 同 host 重连 → rotate 到新 host 重复三步。

### 7.2 TCP 可用地址探测

- 由 `_ensure_availability_hosts_cache` 统一写入进程内缓存。
- 线程间共享探测快照，避免每个 worker 重复探测。
- 标准行情按 `szshbj`（深沪北）和 `szsh_only`（仅深沪）分别探测裁剪，再保序合并为物理连接池；北交所行情、码表、F10 及 `get_stock_stat` 的 054B/0010 只使用 `szshbj`。
- 每个能力组的探测结果：剔除不可达 → 按延迟升序 → 仅当**组内配置侧**地址数 > 3 且可达数 ≥ 2 时去掉最慢 1 个；组内配置侧 ≤ 3 的短池保留全部可达站（阈值写死为 3）。

### 7.3 并行抓取

- `parallel_fetcher.py` 维护全局线程执行器与任务调度。
- 任务按 `(code, freq)` 或 `(index_name, freq)` 分 chunk。
- worker 直接执行受限时保护的列式 chunk，不嵌套协程或线程池。
- 全局线程数由 `thread_workers` 指定；标准/扩展实际连接配额由 `threads_per_host_std/ex` 分开配置。提交窗口倍率只扩大待办容量，不放大连接并发；换站同样必须获取目标站配额。
- 能力分组只过滤租约候选地址，不复制物理 host 状态；同一地址的连接上限、拥塞降配额与冷却始终只统计一次。
- 重试耗尽后的连接不可用、超时或 watchdog 降低对应地址配额并冷却；chunk 重试成功或成功切站不降配额。冷却结束后成功时每次 +1 回到拥塞前上限，不再向外探测更高上限。
- chunk 级超时与重试由配置驱动；连接不可用时固定在重试前按路由重建连接。
- 指数路由在使用时从当日 std/ex 码表过滤得到，进程内保留名称映射。

## 8. 安全与部署注意事项

- 配置文件 `config.yaml` 可能包含真实行情服务器地址，不要提交含敏感内网地址的自定义配置。
- 码表磁盘缓存使用 pickle，std / ex / etf 分文件按自然日保存；ETF 为名称与板块成分，加载时校验格式版本、kind 与非空记录。
- 包内默认 `config.yaml` 中的 host 为公网行情节点，通常可直接使用。
- 发布新版本时同步更新三处版本号：
  1. `pyproject.toml` 中的 `version`
  2. `src/zsdtdx/__init__.py` 中的 `__version__`
  3. `CHANGELOG.md`

## 9. 常用修改入口

| 修改目标 | 推荐入口文件 |
|---|---|
| 新增/调整对外 API | `src/zsdtdx/simple_api.py` |
| K 线任务类 | `src/zsdtdx/kline_task.py` |
| 各领域业务门面 | `src/zsdtdx/biz/*.py` |
| 协议/域常量 | `src/zsdtdx/params.py` |
| 连接池/重试/TCP 探测 | `src/zsdtdx/engine/unified_client.py` |
| 异步并行调度 | `src/zsdtdx/engine/parallel_fetcher.py` |
| TCP/行情协议 API | `src/zsdtdx/net/` |
| 码表磁盘缓存 | `src/zsdtdx/cache/catalog_disk_cache.py`（含 `etf_code_name.pkl`） |
| 协议解析字段/数值刻度 | `src/zsdtdx/util/helper.py` + `src/zsdtdx/parser/*.py` |
| ETF 完整名称（0x02C5/0x06B9） | `src/zsdtdx/parser/get_report_file.py` + `engine.unified_client.get_etf_code_name_map` |
| 股票统计宽表 | `src/zsdtdx/biz/stock_stat.py` + `parser/get_board_quote_page.py` / `get_finance_info_batch.py` / `tdxstat.py` |
| 历史除权股本 | `src/zsdtdx/biz/stock_his_xdxr.py` + `engine/unified_client.py` + `parser/get_xdxr_info.py` |
| 股票所属板块 | `src/zsdtdx/parser/infoharbor_block.py` + `engine.unified_client.get_stock_concepts` |
| 默认配置项 | `src/zsdtdx/config.yaml` + `README.md` 中的示例 |
| 版本号 | `pyproject.toml`、`src/zsdtdx/__init__.py`、`CHANGELOG.md` |
