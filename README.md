# Tushare Plus

目前主要面向方正数立方（DataCube）开发和验证，保留既有 Tushare 客户端和包名。
离线测试覆盖两种客户端，Tushare 服务端的实时兼容性未持续验证。

## 客户端结构和兼容性

`DataCubeAPI` 和 `TushareAPI` 并列继承抽象基类 `BaseAPI`，共用请求、分页、重试、并发和分区续跑。
既有导入、构造参数和具体类的模块路径保持不变。在请求条件相同时，原有有效分区仍可续跑。

| 客户端 | 凭据环境变量 | 网络和频率控制 | 业务码 40203 |
|---|---|---|---|
| `DataCubeAPI` | `DATACUBE_TOKEN` | HTTPS 直连，不主动探测频率 | 权限不足，立即停止 |
| `TushareAPI` | `TUSHARE_TOKEN` | 沿用原地址，可配置环境代理和频率控制 | 沿用原有重试规则 |

需要同时接受两种客户端的代码可从 `tushare_plus` 导入 `BaseAPI` 用于类型注解或
`isinstance(client, BaseAPI)`。原先的 `isinstance(client, TushareAPI)` 对 DataCube 实例将返回
`False`。只使用具体客户端的调用方无需迁移。

## 特点

- **自动探测限制**：自动探测并记录各接口的单次传输限制和访问频率限制
- **自动分页**：自动处理分页请求，支持获取超过单次传输限制的数据
- **并发请求**：支持并发请求，提高大量数据获取效率
- **频率控制**：实现访问频率控制，避免触发API调用限制
- **错误处理**：内置错误处理和自动重试机制
- **完整性审计**：严格分页终止、跨页schema/主键检查和逐页报告
- **可恢复分区**：原子文件、哈希sidecar、执行manifest和跨进程排他锁

## 0.1.15 请求重试与 DataCube 权限错误

`max_retries` 表示首次数据请求之后允许的重试次数。每页的网络异常和可重试业务错误共用一个计数，
例如设为 2 时该页最多请求 3 次。最后一次仍返回非零业务码时，抛出保留 `.code` 的 `APIResponseError`。

DataCube 返回 `40203` 表示接口访问权限不足，收到后立即停止当前请求。自动探测分页大小时也立即停止，
不再缩小请求量或发起后续数据请求。探测超时仍按既有独立档位降档。Tushare 的错误码规则保持不变。

## 0.1.14 DataCube 默认使用 HTTPS

`DataCubeAPI` 默认直连 `https://datacubeapi.foundersc.com`，通过 HTTPS 发送令牌和查询参数。
分区检查点的请求指纹包含完整 URL。从 HTTP 迁移时，请使用新的分区目录重新下载。
原先已使用相同 HTTPS 地址的作业，在其他请求条件一致时可以继续断点续跑。

## 0.1.13：兼容分页多返回一行

兼容 DataCube 个别接口偶发比请求量多返回一行的情况。顺序分页按服务端实际返回量推进
offset，并在超量行与上一页边界重复时先去重、再应用调用方总 `limit`，避免数据遗漏和重复。
并发分页及超过一行的异常超量响应仍按严格协议校验处理。

## 0.1.12：恢复必要参数传递和零值缓存语义

修正 0.1.11 先发空参请求的回退策略：必要参数由调用者准备，库不推断或补全。
`_detect_api_limits()`、`get_api_info()` 和 `PartitionPlan` 的自动探测从第一次请求起
就原样携带 `add_api_params()` / 参数配置文件中已配置的参数，不先试空参。
当前查询和首个分区的筛选条件仍不会被自动提升为接口级探测参数。

已核对 DataCube 原生接口文档：[daily_basic（doc_id=32）](https://datacube.foundersc.com/document/2?doc_id=32)
要求 `ts_code` / `trade_date` 二选一；[daily（doc_id=27）](https://datacube.foundersc.com/document/2?doc_id=27)
将这两个参数列为可选。调用者应据此配置，不应要求库忽略已经提供的参数。

**内存及 CSV 中的 `limit_per_request=0` 仍表示无限制。** 读取零值不会重新探测或改写缓存；
普通查询和分区执行都按无限制单请求处理，不自动添加分页 `limit` / `offset`。
缺失记录与零值不再混淆。缓存决定请求方式，不代替响应的完整性校验。

### 保留的探测优化

修复 0.1.10 对已取尽的小表反复探测的问题。非空成功结果都会缓存到当前对象和限额 CSV；
后续查询、分区计划和新对象复用分页大小，不再每换一个日期就重新探测。空响应和全部探测失败的
降级值不持久化。分区计划仍只在工作线程启动前解析一次分页大小，不额外探测访问频率。

超时仍按原来的顺序回退：无界请求失败后依次尝试
50 万、20 万、10 万、5 万、2 万、1 万、5 千条；每次重试保留同一组必要参数，仅调整 `limit`。
实际查询保留调用者的筛选条件。`get_api_info(..., probe_params=...)` 的显式探测始终使用
指定参数，既不读取也不覆盖接口缓存。

分页大小是**后续请求的目标大小，不是已证实的服务端硬上限**：

- 非空且 `has_more=False`：返回行数加 25% 增长余量，向上取整；若该次探测指定了 `limit`，
  不超过该成功请求的 `limit`。例如 5,482 行缓存为 6,853，增长到 5,500 行仍可一次获取。
- `has_more=True` 或缺失：复用实际返回行数，不添加未被取尽证据支持的余量。
- 本次探测已明确取尽，且 API、字段和业务参数与当前查询完全一致、无显式切片时，
  直接使用这份响应并执行 schema/主键校验，不重复下载。缓存只保留大小和频率，不保留数据快照。

顺序分页仍按实际返回行数推进 offset；严格并发分页若遇到服务端静默缩小非末页，继续报错，
不会按较大的预估步长跳行。缺少 `has_more` 时仍需空页证据，不能因为“短于目标大小”就宣称取尽。
批量任务仍可显式传入 `limit_per_request` 跳过探测。

**已有偏小缓存按接口更新。** 升级不会删除全部历史记录。若 `daily` 等接口此前被日期筛选
或无增长余量的探测写入了偏小的值，先由调用者修正该接口的探测参数，再执行一次：

```python
client.force_redetect_api_limits("daily")
```

也可以用 `client.clear_api_limits("daily")` 清除该接口记录，让下次调用自动探测。
该操作只影响指定接口；若重新探测一次取尽，则保存带增长余量的请求页大小。

## 安装

### 从源代码安装

```bash
# 克隆仓库
git clone https://github.com/yzhq0/tushare_plus.git
cd tushare_plus

# 安装
pip install -e .
```

或者直接从源代码安装：

```bash
pip install git+https://github.com/yzhq0/tushare_plus.git
```

项目继续支持 Python 3.6。构建依赖会在 Python 3.6 使用兼容的
`setuptools<60`/`wheel<0.38`，较新Python使用现代setuptools。当前代码会做
Python 3.6语法门禁；发布前仍建议在真实Python 3.6环境运行完整测试矩阵。

## 快速开始

```python
from tushare_plus import TushareAPI

# 初始化客户端
client = TushareAPI(token="your_token_here")

# 获取股票基本信息
df = client.get_data(
    api_name="stock_basic",
    fields="ts_code,name,industry,area",
    list_status="L"
)

# 获取大量日线数据（自动处理分页）
df_daily = client.get_data(
    api_name="daily",
    fields="ts_code,trade_date,open,high,low,close,vol",
    limit=240000  # 自动处理分页
)

# 使用并发模式获取数据
df_concurrent = client.get_data(
    api_name="daily",
    fields="ts_code,trade_date,open,high,low,close,vol",
    concurrent=True,  # 启用并发模式
    limit=240000
)
```

## 高级用法

### 禁用频率限制

```python
# 在本地测试环境中可以禁用频率限制
client = TushareAPI(token="your_token_here", enable_rate_limit=False)
```

### 自定义并发数量

```python
# 设置最大并发请求数
client = TushareAPI(token="your_token_here", max_workers=10)
```

### 自定义重试策略

```python
# 设置最大重试次数和重试延迟
client = TushareAPI(token="your_token_here", max_retries=5, retry_delay=2)
```

### 长任务稳定性

```python
client = TushareAPI(
    token="your_token_here",
    request_timeout=60,  # 单次HTTP请求超时，None表示不设置
    max_retries=5,
    retry_delay=1,
    retry_backoff=2.0,   # 指数退避
    retry_jitter=0.1,    # 随机抖动，降低并发重试同步冲击
)
```

### 跳过或覆盖限制探测

首次使用某个接口时，建议保留默认探测逻辑。DataCube 或 Tushare 页面上的限制参数可能滞后，运行时探测结果更可靠。

如果接口已经通过历史运行或本地缓存验证过分页大小，可以显式传入 `limit_per_request`，避免重复探测带来的额外耗时。`detect_limit=False` 只适合已验证接口的复跑；未验证接口的大批量生产不要直接跳过探测。

```python
df = client.get_data(
    api_name="daily",
    fields="ts_code,trade_date,open,high,low,close,vol",
    start_date="20260101",
    end_date="20260131",
    limit_per_request=5000,
)

df = client.get_data(
    api_name="daily",
    fields="ts_code,trade_date,open,high,low,close,vol",
    start_date="20260101",
    end_date="20260131",
    detect_limit=False,  # 已验证接口复跑时，使用默认分页大小5000，不触发自动探测
)
```

### 返回类型

`get_data` 默认返回 `pandas.DataFrame`。如果下游计算使用 Polars、Arrow，或需要保留原始 API 结构，可以通过 `return_type` 切换。

```python
df = client.get_data("daily", fields="ts_code,trade_date,close")

raw = client.get_data(
    "daily",
    fields="ts_code,trade_date,close",
    return_type="raw",  # {"fields": [...], "items": [[...], ...]}
)

polars_df = client.get_data(
    "daily",
    fields="ts_code,trade_date,close",
    return_type="polars",  # 需要安装 polars
)

arrow_table = client.get_data(
    "daily",
    fields="ts_code,trade_date,close",
    return_type="arrow",  # 需要安装 pyarrow
)
```

### 严格分页与逐页报告

`get_data` 的默认返回值保持不变。设置 `return_report=True` 后返回
`(data, PaginationReport)`；声明 `primary_key` 可在服务端offset分页发生重叠时立即失败。

```python
from tushare_plus import PaginationIncompleteError, PaginationProtocolError

df, report = client.get_data(
    "daily",
    fields="ts_code,trade_date,close",
    start_date="20260101",
    end_date="20260131",
    limit_per_request=5000,
    max_pages=100,
    primary_key=("ts_code", "trade_date"),
    strict_paging=True,
    return_report=True,
)

print(report.request_satisfied, report.source_exhausted)
print(report.pages)  # 每页offset、请求量、返回量、has_more和可选首末主键
```

严格模式会拒绝以下情况：达到 `max_pages` 但仍有更多数据、空页却
`has_more=True`、跨页字段变化、并发页被服务端静默缩短，以及同一并发批次中
较低页声称取尽但更高页仍返回数据。顺序和并发模式都会拒绝在新offset重复出现的
相同非空页，以防服务端忽略offset后产生无限循环或把重复行误计为显式limit。
顺序模式会按实际返回行数推进 offset，因此可兼容服务端在某一页（通常是末页）
返回超过自动分页请求量的数据。若调用方指定总 `limit=N`，客户端会保留前 N 行，
并在分页报告中记录 `server_row_count` 以标示服务端超量返回；并发模式仍会拒绝
这种响应，因为预先规划的 offset 无法据此安全调整。
顺序分页会兼容恰好多返回一行的响应；若额外行是与上一页末行完全相同的页首行，
客户端会将其删除，并以 `duplicate_row_count` 记录。去重先于调用方总 `limit` 裁剪，
offset 始终按服务端实际返回量推进，避免重复行占用返回额度或因去重而跳过后续数据。
未超量的页面、页内以及非边界位置的相同行会原样保留。
无 `has_more` 的旧接口在顺序模式下会继续请求到
空页，并以 `exhaustion_inferred=True` 记录“推断取尽”；并发模式不会用非空短页推断安全offset。

`auto_paging=False` 明确表示只执行一次请求。无显式 `limit` 时，单次调用成功即
`request_satisfied=True`，即使服务端仍有更多数据；若指定 `limit=N`，严格模式会拒绝
返回超过N行，或返回少于N行却同时声明 `has_more=True` 的矛盾响应。

`complete`/`request_satisfied` 表示调用方声明的请求已经完成，例如达到显式 `limit`；
这不等于整个数据源已经取尽。`source_exhausted` 只记录服务端明确的取尽声明。
业务数据集是否完整仍需调用方根据预期主键、日期或截面基数验证。

### 可恢复的分块下载

`PartitionPlan`/`execute_partition_plan` 是生产长任务的执行接口。调用方负责按业务场景
构造日期块、代码块或其他参数块；库负责路径预检、并发执行、原子落盘和可恢复审计。
计划在构造时深拷贝参数并冻结配置，执行期间使用同一份完整快照。

```python
from tushare_plus import PartitionPlan

chunks = [
    {"trade_date": "20260105"},
    {"trade_date": "20260106"},
]

plan = PartitionPlan(
    api_name="daily",
    param_chunks=chunks,
    output_dir="output/daily",
    fields="ts_code,trade_date,close,vol",
    file_format="parquet",
    limit_per_request=5000,
    primary_key=("ts_code", "trade_date"),
    partition_workers=4,
)

result = client.execute_partition_plan(
    plan,
    resume=True,
    continue_on_error=False,
)
print(result.complete, result.written, result.resumed, result.manifest_path)
```

每个数据文件都有 `<filename>.meta.json` sidecar，记录无凭据的source identity、请求指纹、
计划指纹、行数、SHA-256和分页报告。请求指纹绑定client class、完整API URL的SHA-256
及domain-separated认证身份哈希；展示的origin不含userinfo、path或query，token不落明文。
轮换token会使旧checkpoint不再匹配并要求重新下载。`resume=True` 还会交叉验证脱敏参数、
`row_count`与分页`rows_fetched`，只接受合同和哈希均匹配的checkpoint：孤立文件、
不可解析sidecar或指纹不匹配会失败关闭；合同匹配但数据哈希损坏时会原子重拉并在
manifest标记 `invalid_checkpoint_replaced`。使用 `resume=False` 才会显式覆盖不匹配产物。

执行manifest列出所有分区的 `written`、`resumed`、`failed` 或 `not_run` 状态。
数据、sidecar和manifest都通过同目录临时文件原子替换并严格fsync文件；支持目录fsync的
平台还会同步目录项，不支持的平台会安全降级。output及外部manifest使用
跨进程排他锁，冲突执行会立即失败并提示检查stale lock。token、password、secret、
api_key等参数会从默认文件名、sidecar、manifest和错误文本中递归脱敏；敏感主键的
首末值只记录为`***REDACTED***`，不会改变原始DataFrame或数据文件。

兼容接口 `download_partitions` 仍返回路径列表，但内部使用同一执行引擎：

```python
paths = client.download_partitions(
    "daily",
    chunks,
    "output/daily_csv",
    fields="ts_code,trade_date,close,vol",
    limit_per_request=5000,
    primary_key=("ts_code", "trade_date"),
    partition_workers=4,
)
```

`iter_data` 保留为不落盘的轻量流式原语：

```python
for params, df in client.iter_data(
    "daily",
    chunks,
    fields="ts_code,trade_date,close,vol",
    limit_per_request=5000,
):
    print(params, len(df))
```

## 与官方SDK的区别

相比官方的Tushare SDK，Tushare Plus提供了以下增强功能：

1. 自动处理分页，无需手动编写循环代码
2. 支持并发请求，大幅提高数据获取效率
3. 智能频率控制，避免触发API限制
4. 自动探测各接口的限制参数
5. 更完善的错误处理和重试机制
6. 可审计、可恢复且失败关闭的分页与分区执行

## 已知问题

客户端只能验证服务端实际返回的页。若服务端在不产生重复键的情况下遗漏未知记录，
客户端无法凭 `has_more` 或总行数还原缺失键；生产任务必须提供业务侧expected-key或
截面基数合同。重复页签名采用失败关闭策略；如果两个不同offset的合法页内容完全相同，
且调用方未提供可区分的主键，也会被保守地判为协议错误。另有以下已知问题：

1. 错误代码处理不完善，当前实现的错误代码与Tushare实际的错误代码可能不一致

## 许可证

MIT
