# Dualtrade

C++20 交易网关，支持 Binance 与 OKX 的 USDT 现货、线性永续。包含实时行情、订单簿、本地撮合、订单管理和模拟交易。OKX 支持双路行情、按品种分片和 WebSocket 挂撤。实盘连接仅接收公开数据。

[架构与设计取舍](docs/ARCHITECTURE.md) · [测量口径、分段数据与复现](docs/PERFORMANCE.md)

## 构建与离线演示

需要 Linux、CMake 3.22+、C++20 编译器、Boost 1.81+（含 JSON）、OpenSSL 3、Bash 和 Python 3。依赖已安装时，以下命令均可离线执行。

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --parallel 3
ctest --test-dir build --output-on-failure
./build/runner_test     # 多品种回放、并发额度和断线恢复
./build/twin_test       # 双路首达、缺帧与前序链接
./build/tick_bench      # 一档报价到示例决策
./build/burst_bench --levels okx-swap tests/data/BTC-USDT-SWAP.tsv
```

## 只读实盘行情

无需密钥。`--live-data` 仅支持 `probe`、`feed`、`paper`、`sweep` 和公开 `multi`。前两条命令覆盖四个市场。`paper` 和 `sweep` 只在本机模拟成交。

```bash
./build/dualtrade probe all BTC 3 --live-data
./build/dualtrade paper all BTC 5 --live-data
./build/dualtrade feed okx-swap BTC 12 --dual --live-data
./build/dualtrade sweep okx-spot BTC 2 --live-data
./build/dualtrade multi okx-swap BTC,ETH,SOL,XRP,DOGE,ADA,LINK,LTC 2 --dual --shadow --seconds 60 --live-data
```

`--shadow` 将每条接受的一档报价送入示例决策、规则检查和临时编码，输出各品种及合并分布。可加 `--cpus 1,2` 指定两个执行线程的逻辑 CPU。省略 `--live-data` 时使用测试网或模拟盘行情。影子模式禁止提交委托。

## 模拟账户

所有私有连接只连测试网或模拟盘。运行 `./scripts/demo.sh account okx-swap` 可通过隐藏输入提供模拟账户信息并只读查验。也可在进程环境中设置下表变量。不要使用真实交易凭据。

| 环境 | 变量前缀 | 后缀 |
|---|---|---|
| OKX 模拟盘 | `DT_OKX_DEMO_` | `KEY`、`SECRET`、`PASSPHRASE` |
| Binance 现货测试网 | `DT_BINANCE_SPOT_TESTNET_` | `KEY`、`SECRET` |
| Binance 永续模拟盘 | `DT_BINANCE_UM_DEMO_` | `KEY`、`SECRET` |

OKX 还支持项目根目录的 `.env.okx-demo`，必须是当前用户所有、权限为 600 的普通文件。每行一个完整的 `变量名=值`，不加引号和 `export`。不同账户隔离工作目录，保护本地 `demo.journal`。

显式执行 `./scripts/demo.sh ws-cycle okx-swap BTC 1 --submit-demo` 会提交并尝试撤销一笔模拟委托，可能产生成交。下单永不重发。单笔上限 250 USDT，价格偏离上限 3%。`multi` 共享 250 USDT 额度，准入间隔至少 200 ms。`ws-cycle` 触发间隔至少 700 ms。异常退出后先用 `./scripts/demo.sh recover okx-swap BTC` 只读对账。

## 关键数字

Linux x86_64，AMD EPYC 9R14，4 vCPU，GCC 13.3，Release。单位为 µs，各分位数取各次测量的中位数。详细边界见[性能说明](docs/PERFORMANCE.md)。

| 路径 | 绑核、次数与样本量 | P50 | P99 |
|---|---|---:|---:|
| 离线 BTC 现货解析 | CPU 2，5 × 100,000 帧 | 0.170 | 0.170 |
| 离线 BTC 现货读帧到决策 | CPU 2，5 × 100,000 帧 | 0.370 | 0.380 |
| OKX 八品种永续影子决策 | CPU 1、2，3 × 600 s，233,648 条 | 2.560 | 7.136 |
| 同组影子决策及编码 | CPU 1、2，3 × 600 s，233,648 条 | 3.120 | 8.704 |
| 同组深度解码及应用 | CPU 1、2，3 × 600 s，127,339 帧 | 4.736 | 16.768 |
| 永续 800 行乱序回放，含 JSON | CPU 2，5 × 2,000 帧 | 28.480 | 37.450 |

影子计时从用户态完整读帧开始，截止本地计算完成，不含网络传输、委托发送、交易所确认或成交。

## 局限与展望

以下数字均来自上表同一台机器，样本量和绑核方式见[性能说明](docs/PERFORMANCE.md)。

### 客观限制

- **运行在云虚拟机上。** 4 个 vCPU，可以在虚拟机内绑核，但控制不了宿主机的调度、频率和其他租户的干扰。虚拟机也不提供 L1 指令缓存计数，冷路径里缓存、TLB 和分支预测各占多少无法拆开。所有数字只代表这台机器。
- **没有就近部署。** 模拟盘下单回执 P50 约 7.2 ms（现货）和 7.5 ms（永续），交易所网关自报的处理时间只有 0.29 ms，其余主要是公网往返。进程内 t0→t3 P50 为 53–68 µs，不到回执时延的 1%。在这台机器上，进程内再省几微秒看不出端到端收益。
- **只连模拟盘和测试网。** 真实撮合的回执时延、排队位置和成交行为没有测过，实盘只接公开行情。
- **实盘行情比基准测试稀疏。** 八品种永续实测中，58% 的报价到达前执行线程已空闲 1–10 ms，29% 空闲 10–100 ms。即使间隔不到 100 µs，t0→t2 P50 也有 1.744 µs，离线连续循环是 0.370 µs。离线数字是下限，不是实盘常态。
- **OKX 已停用深度 checksum。** 字段固定为 0，只能靠 TLS 和 seqId/prevSeqId 链检测缺帧；序号连续但某档内容出错的情况发现不了。
- **计时起点在用户态。** t0 是读完一帧的时刻，内核收包和 TLS 解密不在计时范围内。测这一段需要网卡硬件时间戳或 eBPF，本机未测。

### 优化难度较高的部分

- **发送路径。** 这是进程内最大的一段：模拟盘 t2b→t2c（TLS 加密加 `send`）P50 为 26.9–29.6 µs，公开连接上发 ping 的同一段为 35.3 µs。OKX 强制 TLS，记录必须按序加密，无法提前准备好密文。可选方向是 kTLS 或内核旁路：Asio 的 SSL 流在用户态加密，启用 kTLS 需要另写流层；内核旁路需要专用网卡。两者都要在裸机上验证。
- **空闲后的冷启动。** 离线空闲 700 ms 后，t0→t2 P50 从 0.840 µs 升到 15.150 µs。保温能把在线 t0→t2 P50 降到 5.5–5.8 µs，代价不到 3% 的 CPU；忙轮询占满一个核，只降到 12.5–14.4 µs。再往下要靠独占物理核、关闭深度节能状态等宿主机层面的控制。
- **解析已接近下限。** 离线 t0→t1 P50 为 0.170 µs，实盘为 1.328 µs。实盘的差距随空闲时间增大，主要来自缓存变冷，而不是解析算法本身，继续优化解析器收益有限。
- **跨进程和跨机。** 风控额度只覆盖本进程。跨机主备需要共享订单号和日志、单写者租约以及接管前对账，目前没有实现。
- **本地撮合。** 只能根据可见深度和逐笔成交估计排队，还原不了交易所内部的排队顺序。

### 后续方向

1. 在交易所附近的裸机上复测，把虚拟机噪声和公网时延分开。
2. 用 eBPF 或 `perf trace` 拆分 `sendmsg` 里 TLS 和内核各自的耗时，再评估 kTLS。
3. Binance 下单从 REST 改为 WebSocket，与 OKX 路径对齐。
4. BBO 先到合并会把序号不大于上一条的报价当作迟到帧丢弃。交易所若在不断线的情况下重置序号，目前没有按时间戳识别新纪元，可以补上检测和重新订阅。
5. 为了遵守限流，受控退出遇到限流时会停止撤单。可以改成按交易所要求的等待时间退避后，再补发一次撤单。
6. 影子模式的直方图按分钟滚动输出，用于长期监控时延漂移。
