# 策略与母单

`run` 面向 OKX 的 USDT 现货和线性永续。公开实盘行情只能进入影子端口或本地撮合。模拟下单使用独立的模拟账户、模拟行情和私有连接。策略看不到传输层、密钥和可写 OMS。

## 注册一个策略

在 `strategies/` 放头文件，包含 `dualtrade/strategy.hpp`，然后在 [注册表](../src/strategy/strategy_registry.hpp) 加入类型。下面的策略只在没有活动子单时，尝试在买一价挂最小数量。最小名义金额、步长、总额等仍由引擎检查。

```cpp
namespace dt::strategy {
struct AtBid {
    static constexpr std::string_view name="at_bid";
    explicit AtBid(Parameters) {}
    void on_quote(Context& c,const Quote& q) noexcept {
        if (!c.trading_status().ready() || !c.orders().empty()) return;
        if (!c.place({Side::buy,q.bid,c.rules().min_qty,OrderType::post_only}))
            ++overflow;
    }
    unsigned overflow{};
};
}
```

启动时查找名字。每个品种构造一个实例，由一个执行线程独占。挂单时不要缓存回调内的引用、迭代器或 span。下一条消息可能覆盖它们。

| 回调 | 含义 |
|---|---|
| `on_quote(Context&, const Quote&)` | 合并器接受的完整 BBO 快照。序号允许跳变 |
| `on_book(Context&, const DepthBook&, BookEvent)` | 已应用的快照或增量。心跳不触发。启用变动跟踪后用 `changes(Side)` 读取本次前 N 档的净变化 |
| `on_trade(Context&, const Trade&)` | 去重后的单笔主动成交。深度和逐笔使用不同的连接，不保证跨频道因果顺序 |
| `on_exec(Context&, const ExecEvent&)` | 子单受理、更新、增量成交或拒绝。local 为真的拒绝没有发送。成交量取累计差，derived 表示按累计成交额推算了单价 |
| `on_parent(Context&, const ParentEvent&)` | 接收、拒绝、进度、暂停、恢复、结束。working 为在途剩余数量 |
| `on_status(Context&, const FeedStatus&)` | 频道状态或纪元变化。独立于是否允许下新单 |
| `on_status(Context&, const TradingStatus&)` | 交易状态变化。恢复、停机、报价过期和风控暂停阻止新单 |
| `on_timer(Context&)` | 到期入队时清空旧期限。已排队的定时器照常派发，`set_timer(Time::max())` 只取消尚未入队的期限。同批其他回调或 `on_timer` 新设的期限保留 |
| `on_command(Context&, const Command&)` | 所属线程接收的外部命令。提交、撤销和停机已由引擎处理 |
| `warm(const Quote&,const Rules&) const` | 可选纯计算，返回 `ChildRequest`。也支持只取报价的重载。保温只写临时缓冲 |

回调均可省略。编译期检测决定是否连接深度和逐笔。纸面撮合自身需要两者，即使策略没有相应回调。默认 `levels=5` 时只需快照的策略使用 `books5`。指定 `--full-depth`、超过五档或使用本地撮合时订阅 `books`。

## 回调约束

- `c.now()` 是本次调度的单调时间。回放时取记录的值。禁止在策略里调用系统时间，禁止动态分配、异常、阻塞 I/O、锁和跨线程写入。
- `rules()`、`quote()`、`book()`、`position()`、`orders()`、`trading_status()` 提供只读视图。价格和数量为八位定点数，合约数量按张计算。持仓为净额，盈亏以 USDT 计，手续费按币种分别累计。已有现货余额的开仓成本无法从钱包余额推断。
- `place`、`cancel`、`submit_parent`、`cancel_parent` 每次最多缓冲 16 个意图。返回 true 只表示写入缓冲。回调返回后按序风控和执行，产生的通知进入有界队列。128 项通知队列溢出会触发进程级故障停机，所有引擎停止准入，`resume` 无法解除。避免在拒单回调里无条件递归下单。
- 子单撤销请求在恢复期间保留。对账后仍有活动单，才按新的连接代次执行。端口受理或返回结果未知时消耗本连接代唯一的撤单机会。本地拒绝不消耗机会，下个 tick 重试。撤销已移出活动表的编号会收到本地 `cancel_reject`。成交事件优先使用成交时间，其他更新使用 OMS 收到的交易所更新时间。缺失时间为零。
- `POSITION` 中的 `fees` 以 USDT 表示，`base_fees` 以现货基础币表示。`basis_known=0` 时无法确定全部期初成本。`CHILD` 与 `PARENT` 的 `fee_ccy` 指出累计费用的币种。母单遇到非零费用币种冲突时会停机，不混加。
- 现货持仓风控使用当前净额减启动时的基础币余额。卖出原有币会产生负向敞口。永续使用含期初仓位的净额。沿本笔方向加上同方向挂单剩余量及本笔数量，按委托价和卖一价中较高者及合约乘数检查 250 USDT 上限。此差额仅用于准入，持仓均价、已实现盈亏与 `basis_known` 保持原口径。
- 报价超过 2 s 即单独报告 `bbo stale`，即使交易状态正在恢复，默认也会在可发送时撤单。下单或撤单结果未知会报告 `orders gap`，只有连接可以恢复且对账成功才报告 `orders live`。真实端口记录无法继续处理的异常后，下一次 `service()` 会重新抛出，执行线程中止。
- `run` 的 BBO 与五档在连续三次序号回退且时间前进时报告 `Health::resync`，分别对应 `Channel::bbo` 和 `Channel::books`。日志格式为 `EPOCH BTC-USDT-SWAP channel=bbo epoch=1 seq=3 ts=...`，五档写 `channel=books5`。每个频道切换纪元时先报告一次 `resync`。新报价恢复过期 BBO 时只发一次 `live`。五档首帧通过深度校验后才在 `on_book` 前发 `live`，校验失败时直接报告缺口。完成决策与派发后才打印日志。`multi` 会打印 `BBO resync epoch=N`，`feed` 没有 BBO 纪元处理。
- `budget_ns` 默认 5000。超预算只计数，无法抢占阻塞的策略。时间直方图按回调类型隔离。不要把保温写成再次执行有状态的回调。
- [sample](../strategies/sample.hpp) 使用买一价下方约 1% 的最小合规报价。[imbalance](../strategies/imbalance.hpp) 比较前 N 档总量与主动方向，`--param incremental=1` 打开净变动跟踪。档位进出前 N 档时，缺失一侧的数量按零计。默认全量重算。

## 母单和控制

[twap_once](../strategies/twap_once.hpp) 在第一次允许交易的报价上提交母单。可用 `--param qty=0.03`、`--param side=buy`、`--param limit=45000` 指定数量、方向和价格上限或下限。省略数量时，先按约 5 USDT 的目标和最小委托规则向上取整得到 `lot`，总量取 `lot × slices`。因此每片目标约 5 USDT，最小数量和步长可能使实际值更高。省略限价时用对手价外约 1% 并按最小价位取整。最终还须通过 3% 偏离检查。

- TWAP 在 `duration_ms` 内分 `slices` 片，默认 6000 ms、3 片。累计目标按步长向下对齐。下一片先撤旧单，余量合并，`sweep=1` 允许最后一片以对手价限价 IOC。
- `algo=iceberg` 使用 `display` 指定显示量，最优价偏离 `ticks` 个最小价位时先撤后挂。不会同时悬挂旧单和替代单。
- 每个品种每次运行累计最多受理 8 个母单，结束后槽位不复用。同时最多 8 笔活动子单，每母单最多 64 个子单，每个母单一次只维护一个活动子单。已成交加在途余量始终不大于母单量。未知状态保留全部未确认余量。恢复后先对账，已过期则撤余单。停机、过期都要等到全部子单终态才能结束。
- 限价乘总量先过母单上限检查。每次下单再从 250 USDT 上限扣除累计成交额，按本次实际委托价计算可挂量，计入合约乘数，向下取整到数量步长。缩量后不足最小数量或最小名义金额就发送 `paused` 和 `Reason::budget`，价格允许时恢复，截止时间不顺延。
- `ExecEvent.local` 为真时，拒绝码 `code` 取自 `Block`。价位、步长、数量、最小金额、偏离超限或重复编号为 `invalid`，子单号池耗尽为 `capacity`，都会让母单失败。子单数触顶也会结束母单。间隔、暂时无额度或暂存满为 `risk`，报价或暂存到期、交易所时间窗不符为 `stale`，连接未准备好或簿未同步为 `recovering`。这些临时拒绝使母单至少等待 200 ms 再试，仍需重新准入。交易所明确拒单仍按失败处理。
- 网关与进程沿用同一准入时刻，各自检查 200 ms。暂存 1.5 s 过期或断线时仍未交给写路径的下单记本地 `rejected`，通知策略并结算预占。已出队交给写路径的订单可能发出，保留额度并严格对账，查不到也不重发。后续获准的新子单使用新编号。
- `pool` 为会话预留的子单号数，取 1 到 256，默认 256。模拟盘启动批量登记，结束批量写终态或 unused。进程异常退出后，未使用的保留号也可能需要人工核实。不得盲目重发。

使用 `--control stdin` 后每行一条指令。前缀为基础币种。数量和限价使用十进制，参数调整使用 int64 原始值。下面的价格是语法示例，偏离当前行情会被拒绝。

```text
BTC submit 7 twap buy 0.03 45000 6000 3 1
BTC cancel 7
BTC submit 8 iceberg sell 0.03 45000 6000 0.01 2
BTC set quantity=1000000
stop
resume
```

提交的公共字段依次为母单号、算法、方向、总量、限价和时长毫秒。TWAP 的尾部为片数和是否扫尾，冰山的尾部为显示量和偏离档数。`quantity` 调整 imbalance 的子单数量。stop 作用于整个进程，撤单仍可执行。resume 只能解除控制命令设置的停机，已撤母单不会复活。SIGINT 或 SIGTERM 走受控退出。

## 四种执行环境

```bash
./build/dualtrade run okx-spot BTC --strategy sample --shadow --live-data --seconds 15
dir=$(mktemp -d)
./build/dualtrade run okx-swap BTC --strategy twap_once --paper --live-data \
    --seconds 10 --param sweep=1 --record "$dir"
./build/dualtrade replay-strategy "$dir/worker-0.dts" --strategy twap_once
bash scripts/run_strategy_demo.sh
```

影子端口仅编码，不产生交易状态。纸面端口使用独立的本地撮合、订单号和持仓，不访问真实 OMS、账户额度或日志。记录文件是同版本、同 ABI 的本地格式，每线程一份，包含交易数据，应保存在受控目录。记录线程按序写入，队列满时丢弃并计数。回放恢复行情、持仓、工作订单和已记录的回报，逐个比较固定字段顺序下的意图字节。回放还检查子单序列。受理序号从 1 递增，影子受理保留 0，本地拒绝使用最高位为 1 的独立序号，不占用真实编号。尾记录完整且发生丢失时报告 `recording lost N records`。任意缺帧、截断、校验错误或意图不一致都会失败。回放验证同一策略的确定性，不用于替换成交模型。

最后一条只预览。使用专用 OKX 模拟账户、净持仓模式和本地模拟配置。确认没有其他写入者后执行 `bash scripts/run_strategy_demo.sh --confirm` 并按提示输入 DEMO。该命令可能成交并留下仓位，不会自动平仓。脚本独立读取起始仓位，再提交 BTC 永续 0.03 张的三片 TWAP，最后逐子单核实累计成交、持仓变化和未结委托。审计失败时保留目录与日志，先查原始订单，避免重复提交。可单独运行 `python3 scripts/audit_strategy.py <审计目录>` 重查。

该脚本覆盖正常永续流程，不能代替现货启动余额或断线故障注入验证。它逐单要求交易所终态。如果会话含暂存过期、断线丢弃等本地拒绝，交易所可能没有相应记录，独立审计会失败。保留会话输出与订单日志，人工核对本地拒绝、已发布的子单、持仓和未结委托。禁止仅凭查询返回 51603 推断订单未发送。

以下为输出格式示例，未执行模拟盘审计。片间补量、提前成交和拒单会影响子单数。审计按实际子单逐笔查询，不预设一定成交。

```text
AUDIT PASS parents=1 children=3 pending=0 positions=matched fills=matched
```

`WRITE` 记录每笔已尝试写入的子单号、操作、插入等待队列时的位置、t2q→t2c 和 t2c→t3 纳秒数。位置从 1 开始，不含已经在写的消息。批量中的子单各自保留入队时间，共用发起与完成时间。缺失时刻输出 -1。中断后不要根据本地计时判断交易所是否接受订单。

## 局限

- `ExecEvent.code` 对本地拒绝只给出大类。`risk` 包含准入间隔、资金、持仓和活动单数上限、暂存队列已满、非 post-only 的自身交叉以及停机，`stale` 包含报价过期、交易所时间窗与暂存过期。
- 登记后因暂存过期或断线而在本地拒绝的子单仍占用母单的 64 个子单名额和会话的子单号池（最多 256 个）。反复发生会耗尽名额并使母单失败。
- 纸面撮合要求决策 BBO 新鲜。本地撮合不检查深度簿的更新时间，只要求已同步。[OKX 增量簿](https://www.okx.com/docs-v5/en/#order-book-trading-market-data-ws-order-book-channel)约 60 s 无变化才发空档心跳，序号与前序号均等于最近序号，可能由合并器去重。自交仅做本地简化，post-only 受理后撤销，其他类型临时拒绝。交易所自成交保护语义未核实。

## OKX v5 字段和限额

以下为 2026-12-17 核对的普通账户、非期权规则。特殊账户可能另有限额。

- [订单簿频道](https://www.okx.com/docs-v5/en/#order-book-trading-market-data-ws-order-book-channel)的 `books5` 在有变化时按 100 ms 推送每侧五档快照，包含 `seqId`，没有 `prevSeqId` 链。需要深度增量时使用 `books`。
- [订单频道](https://www.okx.com/docs-v5/en/#order-book-trading-trade-ws-order-channel)的 `accFillSz` 和 `avgPx` 描述累计成交。`fillSz`、`fillPx`、`fillTime`、`tradeId` 描述最近一笔。`fee` 为累计费用，`feeCcy` 为其币种。`fillFee` 只描述本次更新，负值扣费、正值返佣，不重复相加。现货除 maker 卖单外的 `fee` 只含累计扣费，独立的 `rebate` 未并入。永续和现货 maker 卖单的 `fee` 可含返佣。超过八位的会计小数向零截断，成交数量不允许有损舍入。
- [单笔下单](https://www.okx.com/docs-v5/en/#order-book-trading-trade-ws-place-order)使用 `post_only`、`limit`、`ioc`、`fok`，四种均带价格并检查偏离。协议列出的 `market`、`optimal_limit_ioc`、`mmp`、`mmp_and_post_only`、`rpi` 均不开放。旧示例命令保持 post-only。
- [单笔下单](https://www.okx.com/docs-v5/en/#order-book-trading-trade-ws-place-order)、[撤单](https://www.okx.com/docs-v5/en/#order-book-trading-trade-ws-cancel-order)、[改单](https://www.okx.com/docs-v5/en/#order-book-trading-trade-ws-amend-order)各为 60 次/2 s。用户 ID 和产品 ID 共同确定额度，REST 与 WS 共享。[批量下单](https://www.okx.com/docs-v5/en/#order-book-trading-trade-ws-place-multiple-orders)、[批量撤单](https://www.okx.com/docs-v5/en/#order-book-trading-trade-ws-cancel-multiple-orders)、[批量改单](https://www.okx.com/docs-v5/en/#order-book-trading-trade-ws-amend-multiple-orders)各为 300 笔/2 s，每次最多 20 笔，单条按单笔限额计。策略端口每个产品的下单、撤单各有 60 个令牌，单笔与批量合并计数，跨重连保留。用过的令牌在 2.010 s 后归还，给到达时间的抖动留 10 ms 余量。独立进程和其他客户端用量不可见。
- [子账户](https://www.okx.com/docs-v5/en/#overview-rate-limits-sub-account-rate-limit)基础上限为下单及改单合计 1,000 笔/2 s，不含撤单。50011、50061 触发限流处理。[请求有效期](https://www.okx.com/docs-v5/en/#overview-transaction-timeouts-websocket)限制滞留的下单。进程每 200 ms 最多放行一笔下单，模拟账户应由本程序独占。
- [改单](https://www.okx.com/docs-v5/en/#order-book-trading-trade-ws-amend-order)要求至少有 `newPx` 或 `newSz`，后者包括已成交部分。`cxlOnFail` 默认为 false，`reqId` 最长 32 位字母数字。此版本只支持先撤后挂。
