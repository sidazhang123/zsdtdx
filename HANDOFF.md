# zsdtdx 交接文档（工程维护）

更新时间：2026-12-21

## 1. 接管基线

1. 对外入口：`src/zsdtdx/simple_api.py` 的 `get_*` 系列函数；K 线任务类在 `src/zsdtdx/kline_task.py`。
2. 推荐调用方式：`with get_client() as client:` 中复用同一上下文。
3. 并行核心：`src/zsdtdx/engine/parallel_fetcher.py`；线程准入在 `src/zsdtdx/engine/adaptive_scheduler.py`。
4. 数据封装核心：`src/zsdtdx/engine/unified_client.py`。
5. 配置入口：`src/zsdtdx/config.yaml`；协议/域常量在 `src/zsdtdx/params.py`；内部地基在 `src/zsdtdx/util/`（errors/helper/log）。

## 2. 分层结构

1. API 层：`simple_api.py`、`kline_task.py`
2. 业务门面：`biz/`（股票/指数/板块/期货 K 线、公司信息、历史除权股本）
3. 并行与客户端：`engine/parallel_fetcher.py`、`engine/adaptive_scheduler.py`、`engine/unified_client.py`
4. 协议解析：`parser/*.py`
5. 网络层：`net/base_socket_client.py`、`net/hq.py`、`net/exhq.py`
6. 磁盘缓存：`cache/catalog_disk_cache.py`、`cache/block_file_cache.py`
7. 内部地基：`util/errors.py`、`util/helper.py`、`util/log.py`

## 3. K 线任务与分片

`task` 表示一项行情请求，股票、指数和板块分别以 `code`、`index_name` 和 `block_name` 标识，另有 `freq`、`start_time`、`end_time`。同一标的、周期及路由的任务合成一个 `chunk`，同一分片可以复用行情页。

## 4. 关键调用链

1. `simple_api` 将股票、指数或板块任务交给 `biz`。业务层传入同步、异步方法名，`biz/_kline_dispatch.py` 通过 `getattr(fetcher, ...)` 分派。
2. `engine/parallel_fetcher.py` 分组并将任务交给 `engine/thread_runtime.py` 的共享工作线程。`adaptive_scheduler.py` 控制各行情站的租约，连接在工作线程内按需建立。
3. `engine/columnar_kline.py` 的 `fetch_chunk_columns` 解析路由、请求和合并列式页，`materialize_task_columns` 按任务交付数据。版面行情走 `get_board_quote_rows_parallel`，测试用 `workers=1` 验证单连接终止条件。

### 生产动态调用保留清单

`PersistentFailoverPool` 的 `call` 和 `call_current_host` 最终执行 `getattr(api, method_name)(...)`。下表给出了生产传入的方法名，排查孤儿代码时须同时核对字符串和实际路由。

| 调用位置 | 必须保留的方法或字段 |
| --- | --- |
| `biz/stock_kline.py`、`index_kline.py`、`block_kline.py` | `fetch_stock_tasks_sync`、`fetch_stock_tasks_async`、`fetch_index_tasks_sync`、`fetch_index_tasks_async`、`fetch_block_tasks_sync`、`fetch_block_tasks_async` |
| `columnar_kline._page` 和 `UnifiedTdxClient._std_bars_api_name` | 标准行情 `get_security_bars`、`get_index_bars`、`get_block_bars`，扩展行情 `get_instrument_bars` |
| `UnifiedTdxClient` 市场、码表和期货最新价 | 两侧的 `get_markets`，标准行情 `get_security_list`，扩展行情 `get_instrument_info`、`get_instrument_quote` |
| 版面、股本及财务分页 | `get_board_quote_page`、`get_xdxr_info_batch`、`get_finance_info_batch` |
| 同站 F10 和命名文件 | `get_company_info_category`、`get_company_info_content`、`get_report_file_by_size`，最后一项内部直调 `get_report_file_meta` 与 `get_report_file` |
| 套接字、解析器与事件转换 | `connect` 调用两类协议的 `setup`。解析基类回调具体协议的 `setup`、`parseResponse`。`vars(row)` 读取 `_XdxrEvent` 所有事件字段。 |

`get_board_quote_page.py` 在生产中仍复用 `GetSecurityQuotesCmd.parseResponse`。仅在脚本按名分派的 `send_raw_pkg`、`get_security_quotes`、`get_security_count` 及扩展码表探测的 `get_instrument_count` 由 `tests/manual/_probe_hq.py` 提供，脚本使用独立连接池。入口隔离及换站由 `tests/test_parser_frame_io.py` 验证。

### 历史除权股本

`simple_api.get_stock_his_xdxr(codes=None)` 调用 `biz/stock_his_xdxr.py`，由 `UnifiedTdxClient.get_stock_his_xdxr_groups` 通过 `TdxHq_API.get_xdxr_info_batch` 逐包取数。只消费 0x000F 回包声明的证券组。空组计入进度，跨包重复尾组不计入结果。业务层直接合并各组事件，返回扁平 `list[dict]`，无事件时返回 `[]`。详见[全市场比对记录](docs/stock_his_xdxr_validation_2026-12-21.md)。

## 5. sync/async 当前语义

股票、指数和板块 K 线在两种模式下都使用共享工作线程，无需先调用 `get_client()`。同步返回任务结果列表。异步返回 `StockKlineJob`，消费方从 `job.queue` 读取 `data` 直至 `done`，再调用 `job.result()` 取任务统计或接收异常。

## 6. 关键配置项（`config.yaml.parallel`）

- `thread_workers` 控制总工作线程数，`task_chunk_max_inflight_multiplier` 只控制提交窗口。
- `threads_per_host_std`、`threads_per_host_ex` 分别控制标准、扩展行情的单站配额。`adaptive_decrease_factor`、`adaptive_cooldown_seconds` 控制拥塞退让和冷却。
- `chunk_timeout_seconds`、`chunk_retry_max_attempts` 控制单次尝试预算和重试次数。超时从实际执行开始计时。

## 7. 文档联动约束

1. 修改 `simple_api` 参数或返回结构时，同步更新 `README.md` 示例。
2. 修改并行调度语义（chunk、线程及队列）时，同步更新本文档和 `README.md`。
3. 修改 `config.yaml` 键名或默认值时，同步更新两份文档说明。

## 8. 常见风险与排障

1. 连接风险：hosts 不可达会导致全链路失败，先检查 `hosts.*` 连通性与配置内容。
2. `get_future_kline` 的批量总预算为 300 秒，按标的与周期提交任务。失败写入上下文，不做串行补拉。
3. 吞吐异常先检查可达站点数和租约配额。脚本结束时调用 `destroy_parallel_fetcher()` 释放线程池。

## 9. 建议回归清单

[3.0.17 与清理后的 simple_api 对照](docs/simple_api_cleanup_validation_2026-12-21.md)覆盖原有 19 个函数和 34 个场景。

1. 纯离线回归使用 `py -m pytest tests/ -q --ignore=tests/test_simple_api_retry_e2e.py --ignore=tests/test_user_acceptance_tcp_config.py`。
2. 完整回归使用 `py -m pytest tests/ -q`，包括 TCP 探测。手工脚本见 `tests/manual/README.md`。
3. 资源基准额外安装 `py -m pip install -e ".[benchmark]"`。

## 10. 发布流程（PyPI）

1. 更新版本号：`pyproject.toml` 与 `src/zsdtdx/__init__.py` 保持一致。
2. 预先安装 `build` 和 `twine`，运行 `py -m pytest tests/test_distribution.py -q`。测试须实际通过，检查源码包和 wheel 均排除 `tests/` 及其手工脚本，且包含全部生产模块与 `config.yaml`。
3. 在仓库根目录选择本次版本专用的新输出目录，执行 `py -m build --outdir <本次输出目录>`。默认从源码包构建 wheel，避免混入旧版本文件。
4. 对本次生成的两个文件执行 `py -m twine check --strict <本次输出目录>/*`。安装 wheel 后，在仓库外验证 `simple_api`，不要把仓库的 `src` 或测试目录加入导入路径。
5. 发布时只上传已验收的两个文件。
