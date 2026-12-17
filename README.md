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
