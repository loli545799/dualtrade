# 测试设计

CTest 管理 77 项离线测试，包含原有 72 项、4 项模块行为测试和 1 项依赖检查。运行环境需要 C++20 工具链、CMake、Bash、Python 3、OpenSSL 命令行工具及支持系统调用注入的 `strace`。构建依赖见[快速开始](../README.md#快速开始)。

行情输入来自录制的公开消息和固定种子生成的数据。网络测试使用模拟传输或本机 TLS 回环。回环服务实现测试所需的限流和成交规则，用于观察网关在给定输入下的行为。测试无需交易所密钥。

## 运行

从仓库根目录构建并运行全部用例。CTest 失败时打印对应进程的输出。

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --parallel 3
ctest --test-dir build --output-on-failure -j2
```

### 按改动选择测试

构建后按需执行以下命令。把 `--output-on-failure` 换成 `-N` 可先查看匹配的用例。要排查单个失败，用 `ctest --test-dir build -R '^order_boundary_offline$' -V` 查看测试命令和完整输出。

```bash
# 模块接口和头文件依赖
ctest --test-dir build --output-on-failure -R 'boundary_offline$|^module_boundaries$'

# 行情解析、深度订单簿和双路合并
ctest --test-dir build --output-on-failure -R '^(decoder|market_boundary|depth_model|twin)_offline$'

# 订单状态、风控、额度和停机处理
ctest --test-dir build --output-on-failure -R '^(order_boundary|risk_boundary|quota|outbox|close)_offline$'

# 策略、母单、记录与回放
ctest --test-dir build --output-on-failure -R '^strategy_|^(engine|parent|recording|replay)_offline$'

# 历史问题回归与本机模拟交易所
ctest --test-dir build --output-on-failure -R '^regression_'
ctest --test-dir build --output-on-failure -R '^loopback_'
```

[测试注册表](../tests/targets.cmake)把用例名映射到可执行文件和输入参数。例如，28 个 `regression_*` 用例共用 [regression_test.cpp](../tests/regression/regression_test.cpp)，每个场景单独报告结果。每次修改源码后，先运行 `cmake --build build --parallel 3` 更新测试程序。

## 设计原则

1. **固定输入。** 回放使用虚拟时钟和固定种子，允许线程以不同顺序运行，比较各品种的订单轨迹。
2. **独立对照。** 解析器与 Boost.JSON 比较，订单簿与 `std::map` 比较，报文与独立生成的向量逐字节比较。
3. **验证断言有效。** 分配探针先检测一次已知分配。回归用例固定故障触发条件，关键分支用变异检查验证。
4. **隔离外部操作。** 正式程序的参数保护测试在清空环境的临时目录中运行，拦截并检查联网尝试。
5. **先核对结果，再测延迟。** 同版本对照交替执行两个路径。跨版本对照使用相同编译参数，交替执行两个版本的同一策略。

## 分层

| 模块 | 输入与对照 | 通过条件 | 主要用例 |
|---|---|---|---|
| 行情解析 | [512 条 BBO](../tests/data/bbo.jsonl) 和 [320 条深度消息](../tests/data/books.jsonl)，两类各生成 12 万条变异输入 | 快速解析和 DOM 解析的返回状态一致，有效消息逐字段相同。单侧 800 行通过，801 行拒绝 | `decoder_offline` |
| 订单簿与撮合 | 对 [参考订单簿](../tests/unit/depth_model.cpp) 和生产实现施加 1,000 次随机更新。撮合使用[无价格索引的模型](../tests/unit/model.cpp)作对照 | 逐档价量、深度变化及撮合结果符合模型 | `depth_model_offline`、`model_offline` |
| 双路合并 | 两路接收重复、乱序、缺帧和重连消息 | 重复数据只应用一次，前序链断开时触发恢复 | `twin_offline`、`okx_offline` |
| 订单与风控 | 3 个线程各执行 5,000 轮额度操作，另有 16 种停机故障场景 | 每轮额度守恒。拒绝无效回报，核对停机时的撤单与终态处理 | `quota_offline`、`execution_offline`、`close_offline`、`ws_offline` |
| 策略与母单 | 生成 2,000 个 TWAP 和冰山母单，注入部分成交和恢复事件 | 已成交量与在途量之和不超过母单量，回调不重入 | `parent_offline`、`engine_offline`、`strategy_offline` |
| 记录与回放 | 同一份录制回放两遍，再验证截断、重复编号和记录丢失 | 规范化的意图逐字节一致，损坏的输入被拒绝 | `recording_offline`、`regression_record_*` |
| 并发 | [12 个品种](../tests/integration/runner_test.cpp)先用单线程建立基线，随后用 3 个线程和 10 个种子重放。另用两个线程传递 200 万条队列消息 | 各品种订单轨迹与基线一致，队列消息内容校验通过 | `runner_offline`、`replay_offline`、`concurrency_offline` |
| 内存分配 | [计数器](../tests/fixtures/count_allocations.hpp)重载全局 `operator new`，按线程和采样段计数 | 正向对照能观察到分配，预热后的被测路径计数为零 | `allocations_offline`、`ws_allocations_offline`、`hot_paths_offline` |
| 安全边界 | [库层保护](../tests/integration/live_guard_test.cpp)与[命令行参数组合](../tests/cli.sh) | 公开行情连接仅允许只读操作，危险参数在联网前被拒绝 | `live_guards_offline`、`cli_guards`、`cli_demo_conflicts` |
| 本机压测 | [回环测试](../stress/test.py)检查双路行情、限流、统计、构建图和参数 | 模拟交易所核对订单与撤单，正式程序拒绝压测选项 | `loopback_*` |
| 性能基准 | 用固定报价或采集的深度样本驱动基准程序 | CTest 核对样本数、意图、簿状态或分配次数。分位数门槛由独立脚本判定 | `tick_offline`、`strategy_tick`、`burst_offline`、`captured_*_offline` |

### 模块边界

[依赖检查](../tests/integration/layers.py)调用配置 CMake 时选定的编译器，用 `-MM` 展开公共头和策略引擎的直接及间接依赖。脚本把路径解析到实际文件，再按模块检查禁止引入的目录和头文件。

| 测试 | 要拦住的错误 |
|---|---|
| [market_boundary_offline](../tests/unit/market_boundary_test.cpp) | 盘口接收跨来源、错序或无效更新，失败后污染后续状态 |
| [order_boundary_offline](../tests/unit/order_boundary_test.cpp) | 重复回报产生重复事件，无效回报推进时钟，终态回退 |
| [risk_boundary_offline](../tests/unit/risk_boundary_test.cpp) | 按交易所名称猜测规则，混淆持仓成本与敞口基线 |
| [runtime_boundary_offline](../tests/integration/runtime_boundary_test.cpp) | 只读注册取得私有权限，品种重复分配，不兼容的会话部分启动 |
| [module_boundaries](../tests/integration/layers.py) | 通过间接包含引入具体交易所、网络或示例策略，订单簿依赖订单管理 |

## 关键用例

### 差分与参照实现

- [行情解析](../tests/integration/decoder_test.cpp)使用 Boost.JSON 的 DOM 结果作对照。变异包括位翻转、截断、字段重排、空白变化、十进制边界、序号边界、随机字节和额外字段。针对转义、未知字段和指数写法的用例还会检查回退次数。
- [订单簿](../tests/unit/depth_model.cpp)使用种子 `2048` 生成更新，逐档核对买卖盘。增量计算的失衡特征还要与每次重新求和的结果一致。
- [订单报文](../tests/unit/unit.cpp)按字节比对。签名使用独立生成的 HMAC 向量，名义金额使用 `boost::multiprecision` 计算参考值。

### OKX 报价校验

[行情边界测试](../tests/unit/market_boundary_test.cpp)分别构造现货和永续的 `bbo-tbt` 报价。外层订阅为 BTC 时，数据行指定 ETH、传入空值或使用非正时间戳均应拒绝。数据行省略品种或重复正确品种均可接受。

[解码测试](../tests/integration/decoder_test.cpp)还对 512 条采集的永续报价逐条验证两个入口。原始消息和补入正确 `instId` 的消息共 1,024 条，要求价格、数量、序号、时间戳和来源保持一致。另生成 1,536 条异常输入，分别使用错误品种、空品种和零时间戳。`try_quote` 必须返回 `malformed` 且不覆盖上次报价，`parse_frame` 必须抛出异常。这些用例独立于 24 万条随机变异输入。

以下命令同时检查行情、订单、私有回报、断线恢复、停机和只读保护。

```bash
ctest --test-dir build --output-on-failure -R '^(market_boundary|decoder|order_boundary|okx|ws|runner|close|live_guards)_offline$'
```

### 订单回报的顺序

[订单状态测试](../tests/unit/order_boundary_test.cpp)模拟一笔数量为 2 的订单。它先记录部分成交，再插入两条时间更晚、与已有订单信息冲突的回报，检查后续有效撤单能否正常处理。

| 输入 | 预期结果 |
|---|---|
| 时刻 10，成交 1，订单号为 `order-1` | 进入部分成交状态，记住订单号和手续费 |
| 时刻 11，重复收到同一笔成交 | 更新时间推进到 11，不重复发送成交事件 |
| 时刻 40，订单号冲突。时刻 41，手续费币种冲突 | 两次都拒绝，更新时间仍为 11 |
| 时刻 12，有效撤单 | 接受撤单，保留已成交数量、均价和手续费 |
| 时刻 13，收到全部成交回报 | 保持已撤销终态，更新时间仍为 12 |

### 校验测试本身

- **分配计数。** `allocations_offline` 先运行未预留容量的路径，确认计数器能观察到堆分配，再断言预留容量后的计数为零。`ws_allocations_offline` 先执行一次 `new` 并检查计数为 1。
- **回归与变异。** 先用固定输入复现问题，再检查修复。以自成交检查为例，在临时副本中删掉 [撮合实现](../src/simulation/matching.cpp) 的 `self ||` 条件后，`regression_self_cross` 必须失败，原实现必须通过。

### 沙箱里的安全测试

1. [库层测试](../tests/integration/live_guard_test.cpp)验证公开行情连接的主机和端口限制。构造交易网关、签名、登录、访问私有路径、发送 POST、构造带正文或额外头部的 GET、用实盘报价校验模拟单均应被拒绝。
2. [参数测试](../tests/cli.sh)用 `DT_GUARD_FIXTURES` 编译 `cli_guard`，从标准输入读取参数，屏蔽环境凭据。每组非法参数必须产生指定报错。
3. `cli_demo_conflicts` 和 `loopback_guards` 在空目录、空环境中启动正式程序。`strace` 注入 `socket()` 失败，并检查跟踪记录中没有 `socket(`、`connect(` 或 `.env`。程序还须输出预期报错，退出后目录仍为空。缺少 `strace` 时直接判失败。

[warm_offline](../tests/integration/warm_test.cpp) 用链接器的 `--wrap=RAND_bytes` 统计订单号生成次数，检查保温期间的订单号、日志、OMS 和风控状态。

### 确定性与回放

策略从 `Context` 读取事件时间。`strategy_clock` 扫描 `strategies/` 中的 `Clock::now` 和 `now_ms(` 调用。记录队列满时，写入端丢弃记录并计数，交易线程继续执行。回放端拒绝存在丢失标记的录制，逐事件恢复有效录制的上下文和回报，再按字节比较规范化的策略意图。

### Sanitizer

- **ASan/UBSan** 在 Debug 构建上运行完整 CTest，开启泄漏检测，遇到未定义行为即停。由 `strace` 跟踪的子进程单独关闭泄漏检测。
- **TSan** 用 RelWithDebInfo 构建。[并发专项脚本](../scripts/check_tsan.py)运行 17 个目标，包含跨市场线程分片测试。脚本仅重试已识别的启动期地址映射冲突，或 gdb 回溯同时含有 `internal_mmap`、`InitializeAllocator` 和 `_dl_init` 的初始化段错误。出现 `WARNING: ThreadSanitizer` 或其他失败立即终止。结论限于本轮实际执行的线程交错。

### 性能测试的口径

[离线脚本](../scripts/strategy_offline.py)在 CPU 3 上交替运行五轮。先核对订单价格、方向和数量的哈希及被测线程的零分配计数。再对 t0→t2 的 P50 和 P99 分别取五轮中位数，任一值超过对应基线的 105% 即失败。延迟门槛单独执行，采样期间暂停编译和其他基准。

| 对照方式 | 脚本参数 | 比较对象 |
|---|---|---|
| 同一构建 | `--build build` | 同一程序的 `sample_order` 与策略路径 |
| 跨版本 | `--baseline-build build-old --build build` | 两个不同的 Release 构建均执行 `tick_bench --strategy`，使用同一编译器和编译选项 |

[公开行情测量](../scripts/strategy_live.sh)独立于 CTest。每个 600 秒窗口开始前核对二进制哈希，三种配置交替运行三轮。两组各轮取值范围重叠或端点相接时，报告观测值，不判断优劣。

### 本机压测

[本机模拟交易所](../stress/mock_exchange.cpp)通过 TLS 和 WebSocket 与独立的压测客户端通信。客户端只连接 `127.0.0.1`，只信任当次生成的自签证书。换用其他证书必须连接失败。

- **构建隔离。** [回环构建](../stress/CMakeLists.txt)使用独立的连接和额度头文件重新编译核心代码。编译期标记阻止混用两套头文件。`loopback_graph` 读取 `compile_commands.json` 核对头文件目录，再用 `nm` 检查正式二进制中的符号。
- **订单校验。** 每个 `clOrdId` 只能下单一次，每次连接期间每笔订单只能撤一次。批量消息最多 20 笔。常规场景检查产品级和子账户级限流，专门的超限用例检查拒绝行为。
- **限流复现。** 模拟交易所按到达时刻计数。令牌恰好在发送 2 秒后归还时，传输延迟波动可能让第 61 笔请求进入同一窗口，触发 50011。正式程序将归还时间延后 10 ms，压测版沿用相同周期，`outbox_offline` 检查 2,010 ms 的边界。

## 复核验收结果

[2026-12-27 验收记录](PLAN_DAG.md#2026-12-27-验收记录)分别列出 Release、ASan/UBSan、TSan 和备用解码构建的结果。[内存与并发检查命令](PERFORMANCE.md#离线并发与内存检查)使用独立目录，`scripts/check_tsan.py` 接受 TSan 构建目录作为参数。

执行 `ctest --test-dir build -R '^recording_offline$' -V` 可查看[回放测试](../tests/integration/record_test.cpp)的完整输出。以下是本次验收中 `imbalance` 策略对合成录制的回放摘要。

```text
REPLAY strategy=imbalance events=104 intents=100 hash=3351006446026216079 mismatches=0
```

这里的 `events` 是回放事件数，`intents` 是策略生成的交易意图数。该样本的 100 条意图均与录制内容匹配。订单价格、方向和数量的性能基准哈希另见[跨版本对照](PLAN_DAG.md#离线行情到决策延迟)。
