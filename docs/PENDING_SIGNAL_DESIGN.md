# Pending 优先信号：设计与只读验证

日期：2026-10-25。基线：`9deedb8`。状态：研究方案，尚未接入交易。

本轮授权仅为方案和只读比较。生产引擎保持停止；不改配置、不迁移生产数据库、
不恢复交易、不提交或撤销真实订单。既有“链上仅审计”的执行规则仍有效。
未来允许 pending 触发执行是单独的架构/风险决策，需评审实现和明确启用授权。
“40ms、98%”来自他人建议，节点、样本、分母、计时起点未知，不作验收结论。

合约与订阅语义依据见 [`@docs/PENDING_SIGNAL_SOURCES.md` · Pending signal: primary-source findings](PENDING_SIGNAL_SOURCES.md#pending-signal-primary-source-findings)，现有链路见
[`@docs/DUAL_ACTIVITY_EXECUTION.md` · Dual Activity execution feeds](DUAL_ACTIVITY_EXECUTION.md#dual-activity-execution-feeds)，实测见 [`@docs/PENDING_SIGNAL_DESIGN.md` · 本轮验证](#本轮验证)。

后续已完成增加活跃 BTC 5 分钟研究地址的 45 分钟只读比较，见
[`@docs/PENDING_SIGNAL_LONG_REPORT.md` · Pending 信号只读比较与减少歧义方案](PENDING_SIGNAL_LONG_REPORT.md#pending-信号只读比较与减少歧义方案)。其中包含第二交易所回放、
公共 RPC 的覆盖/限额、完整成交组关联，以及现有保守键折叠不同订单的实际证据。
后续重点是减少可消除的身份歧义；早期全网短测不能替代该报告的目标账户分母。

## 1. 目标与范围

候选路径：独立 RPC 的 pending 优先发现；官方 Activity WS 多连接取最早可用
观察并补漏；REST 补历史；已入块日志用于身份/金额校验和覆盖率基准。
优先是“最早收到且完整通过对应验证的候选”，不是等待 pending 才允许其他源继续。
未知、歧义或过期的候选不能利用后到消息刷新时效。

本轮先做隔离观察：所有来源只进入独立研究数据集，不调用 `apply_trade`、planner、
runner、signer 或任何下单接口，不向生产业务表插入模拟事件。
最终原子准入、固定份额、原始价格上限和共享资金约束沿用现有执行链，不随信号源放宽。

```mermaid
flowchart LR
  P1[RPC A pending] --> O[隔离观察记录]
  P2[RPC B pending] --> O
  W[官方 WS A/B/C] --> O
  R[Activity REST] --> O
  L[已入块日志与回执] --> V[独立证据校验]
  O --> D[完整解码与身份归并]
  D --> V
  V --> M[提前量 / 覆盖率 / 歧义 / 失败报告]
```

## 2. 免费节点的选择方法

先对不同运营方各开一条连接，官方 Activity WS 暂用三条错开建立的连接做实验。
这些数量是研究规模，不是新增生产参数。多连接不保证不同后端，品牌不同也不证明
底层节点完全独立；以独有捕获数、到达次序和共同时段故障来评价互补价值。

| 候选 | 本轮证据 | 暂定用途 / 限制 |
|---|---|---|
| PublicNode Polygon Bor 公共 WSS | chainId 正确；pending 订阅可返回完整对象 | 主要观察候选；无长期覆盖或稳定性保证 |
| dRPC Polygon 公共 WSS | chainId 正确；接受 full 参数但样本实际只返回哈希 | 独立哈希可见性对照；未补全前不算完整信号 |
| Alchemy 免费账户 | 文档支持 Polygon、按目标地址筛选、完整 pending；未注册或实测账户 | 后续有需要再验证；只见该服务 mempool，不能承诺覆盖率 |
| Chainstack 免费账户 | 官方页面描述 Polygon pending / WebSocket 支持；未注册或实测 | 第二家完整交易候选，需核实实际套餐与计费 |

能力探测逐项记录：链 ID、订阅 ACK、通知是否持续、完整对象字段、未入块字段、
目标地址过滤行为、`eth_getTransactionByHash` 空值/耗时、日志补洞、限流和连接上限。
ACK 不能代替字段能力验证。标准 pending 哈希没有目的合约，不能在补全前按领单者过滤。
直接结算交易应按已绑定交易所目的地址筛选；交易发起者通常是撮合操作方，不能用
`from=领单钱包` 过滤。包装合约必须单独覆盖，否则计为未支持。

优先服务端按目的合约过滤并推完整对象。只有哈希的端点不能无限补全全网交易；
研究设定总量、速率、字节预算，达到预算停止相应采集并记录缺口，不静默采样后声称完整。
另一路已拿到完整对象时，可以归并同哈希用于可见性统计；不能把它冒充本节点自己
已完成解码，更不能据此给该节点计算完整信号延迟。

免费不等于可无限运行。以 Alchemy 当前文档为例，免费月额度 30M CU，普通订阅
0.04 CU/字节：即使全给订阅也只有约 750MB/月（十进制），还未扣除 RPC 查询。
本地过滤已经收到的数据不能节省其传输计费。先测真实目标流量，再外推用量；
没有自动升级或付费兜底。公共端点本次没收密钥不代表永久免费、无配额或有 SLA。

资料：[PublicNode](https://polygon.publicnode.com/)、
[dRPC](https://drpc.org/chainlist/polygon-mainnet-rpc)、
[Alchemy pending](https://www.alchemy.com/docs/reference/alchemy-pendingtransactions)、
[免费额度](https://support.alchemy.com/articles/5827006872-what-is-included-in-the-free-tier)、
[订阅计量](https://www.alchemy.com/docs/reference/compute-unit-costs)、
[Chainstack Polygon](https://chainstack.com/build-better-with-polygon/)。

## 3. 完整成交解码

### 3.1 支持范围必须显式绑定

建立 `(chain_id, destination, runtime_code_hash, ABI_version, adapter_version)`
支持清单。当前代码的两个交易所属于 CTF Exchange V2；固定官方资料版本，不能
看到“V2”就换用另一协议的 ABI。代码变化、未知 selector、包装/批处理、数组长度
不一致、异常偏移和不支持的签名形式均分类留存，不自动执行。

分层标记 `hash_seen → full_tx_received → abi_decoded → semantic_candidate →
receipt_matched`，每层独立记录失败原因。`semantic_candidate` 不是最终成交。
重建 EIP-712 domain/order hash，校验 chain、交易所、订单资金所有者和签名语义；
合约钱包签名或适配器状态无法静态确认时必须标记该验证缺口，不能降级为“通过”。
历史块上的调用成功也不能证明当前 pending 状态下必然成功。

优先让完整对象直接到达。hash→交易补全本身就是额外 RPC，必须算入信号延迟，
不能藏在“解码前”而声称热路径没有网络开销。签名域、资产元数据和已验证合约绑定
预先缓存；不能为追求 40ms 跳过检查，也不默认每笔执行远端 simulation。
若特定路径依赖无法及时证明的状态，先标成只观察/待确认，不强行生成可执行候选。

### 3.2 逐订单角色计算

- 解析全部 taker 和 maker legs，领单者可以位于任意 maker 索引，或同时占据多个角色。
  `maker` 是订单资金归属，`signer` 另存；交易 `from` 不是领单者身份。
- 金额用原始整数和资产精度，保留舍入顺序。签名订单总量与本次 fill 参数分开。
- Maker：本次 making 为对应 `makerFillAmounts[i]`；taking 为
  `floor(making * order.takerAmount / order.makerAmount)`。
- 全 complementary：taker making 为各 maker taking 之和，taking 为各 maker
  making 之和；`takerFillAmount` 仅是 making 上限。
- mint / merge / mixed：逐 leg 重建资产流和整数舍入；BUY/SELL taker 的实际 event
  taking 从结算路径推导，不能直接按 taker 签名比例计算。公式与边界见原始资料。
- 单独记录 `gross_shares / principal / fee / refund / net_wallet_delta`，不能混用。
  混合路径退款受合约已有资产余额影响；仅凭 calldata 不能普遍证明净钱包变化。
  同一钱包兼任多个角色须汇总全部腿，避免把自成交当成新增方向仓位。
- `OrderFilled` 与 taker 的 `OrdersMatched` 是成交和汇总，不能重复扣量。
  回执逐日志保留 multiplicity；字段 multiset 相等只是中间验证，不等于订单哈希已匹配。

合格的最终成交校验包含：成功回执、canonical block、精确 order hash、role、token、
side、本次数量、本金、费用，以及必要的退款/净资产归属验证。严格区分已入块与达到
既有最终性要求；不得用“收到 pending”降低共享资金模块的证明门槛。

## 4. 跨源去重：分层身份，不使用一个万能 key

| 身份 | 键 / 用途 | 不允许的推断 |
|---|---|---|
| 观察 | provider、connection generation、本地序号 | 新连接不是新成交 |
| 交易版本 | chain + transaction hash | 换 gas / 换 nonce 不一定是新业务 |
| 竞争组 | chain + sender + nonce | 一个批次可含多个订单，不能当成交 key |
| 订单 | chain + exchange + EIP-712 order hash | 同一订单可多次部分成交，不能全局只跟一次 |
| 候选腿 | transaction version + call path + role/index | 替换版本的 index 不保证指向原订单 |
| 确认腿 | block hash + transaction hash + log index | reorg 后旧日志不再是 canonical |
| 执行权 | durable signal group + account | 每个源不能单独生成一份跟单 |

新来源不能直接写入现有 `activity:` key 空间。先保留每条候选和观察，再建立带证据的
映射；同源重复、多 RPC 重复、两个 Activity 类型重复、重连重播都不增加执行额度。
数据库唯一约束和事务内 claim 是最终保障；进程内 seen cache 只是加速，重启必须安全。

Activity 缺少统一 order hash / log index。同交易同钱包可能对应多个相同价格/数量的腿，
也可能将多腿聚合；用交易哈希、钱包、资产、方向和精确金额做候选集合约束，
**只有唯一且数量守恒的映射才能确定归并**。不按邻近时间或浮点价格猜测。
一对多映射保存各腿分配数量；整数/精度语义不确定、合法 outcome 冲突时进入歧义状态。

未来 pending 执行须先持久化 provisional 执行权，再与资金预留/intent 原子绑定。
同一交易替换、同一订单跨 nonce 重试或后到 WS 不能再获得新执行权。对于未决订单，
设订单级 provisional exposure fence；无法证明是额外部分成交时只观察，不追加执行。
确认后把已有执行量分配给真实腿，只对证明为新增且仍有效的部分评估增量。
这会延迟某些同订单连续部分成交，需要测量代价，不能以吞掉这些成交来美化去重率。

后到 WS/REST：若确定关联已处理候选，则只补证据；若没有 pending 且无歧义，按正常
信号时效评估；若疑似与未决 exposure 重叠，则先隔离该范围，不能因匹配失败再下一单。
最初的决策时间和原始价格边界不被后到观察刷新。

## 5. pending 失败、替换与不确定性

候选事实状态和我们自己订单的状态是两个独立状态机。

| 外部事件 | 候选状态 / 只读阶段 | 将来若已提前跟单 |
|---|---|---|
| hash 暂不可查询、连接断开、超时 | unknown / observation gap；记录未决 | 停止追加暴露，不能当成无成交释放资金 |
| 同 sender/nonce 出现新 hash | competing versions；保留所有版本 | 冻结该组新增执行，逐订单比较新旧批次；不因 hash 变化重下 |
| canonical receipt status=0 | 本交易版本 reverted；仍查订单是否在其他交易成交 | 将已跟单暴露标记为需处置，不假装成交可以回滚 |
| 某版本 canonical 成功 | 按真实日志数量归并，退休竞争版本的候选资格 | 已执行量抵扣对应执行权；差额不能自动追单或反向平仓 |
| 日志 removed / reorg | 撤销该证据有效性，保留历史关联 | 保留真实资金义务，重新核实；不重新触发同一跟单 |
| 窗口结束仍未确认 | right-censored，不能归为成功/失败 | 保留人工/后台恢复任务，不能静默遗忘 |

对我们自己的订单分别处理：

1. 尚未越过提交边界：原子撤销尚未提交的 intent/预留；需证明未提交，不能依据领单失败猜测。
2. 提交结果不确定：沿用 query-first 与现有恢复规则；不自动重发，不释放义务。
3. GTD 仍挂单：未来策略可以请求撤销剩余量，但必须经过现有认证撤单和终态核实流程；
   撤单确认不释放旧现金义务，仍等原有链上对账。这不是本轮撤单授权。
4. FAK 或 GTD 已成交：是真实持仓/现金流水，保留并进入异常暴露处置。不能自动抹账，
   也不能未经明确策略授权卖出；需要另定损失上限、是否减仓等风险政策。

因此“允许 pending 提前执行”本身具有领单最终失败但我们已经成交的风险。
观察阶段输出这类潜在暴露的次数、金额、持续时间，先量化再决定启用。

## 6. 共用资金安全边界

- 所有策略与信号来源共用一个 account 账本、lane/token 序列化和原子预留入口。
- pending 到达不是现金流，不改变余额基准、不确认本方成交、不增加可用信用。
- 已签名/可能提交/旧撤单的义务均保留；异常只能收紧准入，不能以提高覆盖率清闸。
- 固定份额来自已经持久化的决策；更晚的 pending 版本不能悄悄抬高数量、价格上限或预算。
- 跟单数量预测变化与最终本方 receipt 扣账独立，不能把领单数量更正当成本方退款。
- 预留、execution claim、终态修改必须支持重放和 crash 恢复；落库前不唤醒可执行工作。

## 7. 官方 WS 多连接的具体方式

各连接独立 reader、心跳、订阅状态、generation、last data / last pong 和重连退避。
错开建连与带抖动重连，不同时强制轮换全部连接。连接 ID 不能证明 NGINX Pod 身份。
某一路失效不得把其他健康连接的 gate 清零；传输健康与数据覆盖健康分别记录。
已有金融 fuse 绝不由任一路“连接成功”解除。

网络 reader 尽快记录原始收包的 wall/monotonic 时间，通过有界队列送解码/持久化。
落库仍是执行输入，不能为了快直接从内存下单。队列满、记录失败和采集丢弃必须显式
标记不完整区间；不能阻塞所有 reader 后把本地延迟归罪给上游，也不能静默丢消息。
只让首次有效观察走业务处理，其他观察保存独立 telemetry；并发落库的去重必须重验。
当前 `activity_ws` 每事件只留一条源观察，不能直接用它评价三连接各自的覆盖率。

## 8. 只读验证阶段与验收

### 已授权执行的阶段

1. 核对 ABI 和当前接入；用现有成功成交只读回放金额推导。这只能验证解析样本。
2. 短窗口同时采集多 RPC pending、三条 Activity WS、交易所日志，使用同进程 monotonic
   时钟比较相同交易的到达先后；保留 provider、模式和能力差异。
3. 具备完整候选解码和目标钱包归属后，再开展覆盖目标领单者的较长窗口比较。
   观察进程应放在与未来引擎相同的网络环境，但不启动引擎、不加载交易凭证。
   该阶段采集时长与免费额度预算先确定，不能自动无限运行。

### 正式比较的分母与时钟

- 以两个独立节点核对的 canonical、达到既有最终性边界的完整目标成交区间为基准，
  结合交易所事件/必要资产流识别目标钱包。包含未被 WS/REST 捕获的事件。
- 分开报告：hash 捕获率、完整交易率、语义解码率、唯一跨源映射率、时效内可用率、
  pending false-positive、重复执行候选数、未知/右删失比例。未支持路径不能从分母删掉。
- 完整度 98% 若要成立，必须给出分子/分母、区间、账户范围、两交易所覆盖和置信区间。
  不能把“两个 RPC 并集里看到了 98%”当真实成交覆盖率。
- 到达时刻至少记录 `hash_seen/full_tx_received/decoded/identity_resolved/persisted`，
  Activity 各连接收包、receipt/log 到达和本地排队分别记录。
- 采集提前量是 `WS_received - pending_full_received`；只有哈希的差值另列。
  可执行候选提前量是 `WS_ready - pending_ready`，两侧必须到达相同的准入里程碑：
  各自所需的解码/证据校验、身份归并和持久化完成。仅解出 ABI 不等于 ready。
  本轮不启用执行权，后续观察器只能在隔离数据集中模拟这一状态，不能写生产 claim。
  没有撮合方广播时刻，就不能宣称“广播后 40ms”；链上整秒时间不能替代该时刻。
- 按 maker/taker、BUY/SELL、部分成交、多 maker、mint/merge、普通/负风险、重连/
  替换/失败分组；报告 p50/p95/p99 和慢/漏样本，而不是只看平均值。

### 实现前必须补的回归集合

ABI 越界/未知版本、maker 数组错配、整数舍入、taker 上限、两交易所、退款、同钱包
多角色、重复订单多次部分成交；跨源一对多/多对一、相同价格数量不同腿、不同 hash
同经济重试、不同 nonce 同 order、新增部分成交、重连重播、重启丢缓存；pending
消失但后续成功、receipt revert 后重试成功、replacement 改批次、reorg、全源失联、
队列满、claim 后崩溃、取消与成交竞争、异常后资金不释放和只读隔离。
这些是未来测试计划，不是本轮已完成的实现或测试。

## 本轮验证

本节仅记录已完成证据，后续补入只读采集结果。短窗口不支持启用交易的结论。

### 三连接 Activity，13:26:05–13:29:05（北京时间）

本地工作站，非生产服务器；180 秒，全局 Activity，非特定领单者。
三连接约收到 7129 / 7060 / 6885 条 Activity 消息，无重连；剔除起止边界后并集
4350 个 canonical-tuple 观察组，各连接各覆盖 4349 个。
该匹配键沿用现有字段组合的观察口径，可能合并无法区分的相同腿，非真实成交总数。
连接 0/1 配对 4348 组，连接 0 先到 2561 组、连接 1 先到 1787 组；
连接 1−0 的有符号差 p50 65.73ms、p95 190.98ms。
没有连接始终最快；样本支持多连接可能互补，不证明落到不同 Pod 或长期可用性。
协议库自动处理 control Pong；原始 text PONG 计数为零不等于没有心跳响应。

### 历史交易 calldata → 回执字段比较

生产数据库以只读 URI 选最近 24 个不同领单事件交易，公开 HTTP RPC 只读获取
calldata/receipt。未写服务器文件、未开写事务、未用交易凭证。
按固定官方 ABI 推导 maker/ taker 的 side、token、maker address、making、taking、fee：
24/24 交易的事件字段 multiset 与回执一致，共 169 maker legs + 24 taker = 193
OrderFilled；20 笔有多个 maker。路径：22 mint/mixed BUY、1 complementary、
1 merge/mixed SELL；仅覆盖配置中的第一个交易所。
仅是成功历史样本的金额/归属字段核对，未验证 EIP-712 order hash、签名、部署字节码
等价性或净钱包退款，不证明 pending 成功率、延迟或完整覆盖。

### 待补证据

第二交易所、目标账户多源长窗口、完整在线解码提前量、失败/替换/reorg样本、
订单哈希精确归并、免费额度的持续运行预算仍待验证。

### 两 RPC + 三 Activity WS，13:28:36–13:31:38（北京时间）

本地工作站同进程 monotonic 计时，观察约 180 秒；与上一轮 Activity 测试部分重叠，
因此有约半分钟同时存在六条本地 Activity 观察连接。不能把此轮当生产单连接基线。
每个 RPC 各订阅 pending 和两个配置交易所的 OrderFilled logs。没有向任何端点发送交易。

| 项目 | 结果 |
|---|---|
| PublicNode pending | 7673 个完整对象，1794 个直接发往已配置交易所的不同交易；这些直接交易 selector 一致 |
| dRPC pending | 2316 个哈希；返回 full 参数不等于完整对象 |
| dRPC 稳定性 | 约 56.6 秒收到 `Subscription limit exceeded` 并断开；后续区间无此路覆盖 |
| 观察到的日志交易 | 并集 1812 个；剔除起止边界后 1658 个作为本次观察分母 |
| PublicNode 在该分母中的完整 pending | 1641/1658（约 98.97%）；仅对象捕获，未在线完整语义验证 |
| 两路 pending 并集 | 1646/1658；第二路多提供 5 个哈希，没有补成完整候选 |
| 完整 pending 与任一 WS 配对 | 929 笔，PublicNode 都先到；WS−完整 pending：p50 1558.2ms、p95 2360.3ms，范围 425.7–2879.2ms |
| 任一路 hash/full pending 与 WS 配对 | 934 笔，pending 都先到；p50 1567.2ms、p95 2367.4ms；不能将 hash 与 full 的指标混用 |
| 两 RPC 同见 pending 的日志交易 | 474 笔，dRPC−PublicNode：p50 30.6ms，p95 67.5ms；其中 dRPC 先到 67 笔 |
| 网络观察字节量 | PublicNode pending+logs 26,396,604 字节；dRPC 至断开 pending+logs 2,267,780 字节 |

这支持“pending 比 Activity 更早”的短窗口可行性，不证明从广播开始 40ms，也不能
认定 98.97% 为目标领单完整率：分母来自 live log 观察，并无最终性/历史补洞证明；
未包含两路都漏掉的真实成交，计数单位是交易而非成交腿；未覆盖全天/故障/目标账户。
hash-only 的 dRPC 在多数窗口已断开，不应据此把其全年覆盖率评为 479/1658。
当前脚本未做自动重连，这是用于显露错误的短探测，不是生产容错实现。
公共节点实际转发的订阅流量已很大；该字节数还同时包含 logs，不能直接套作
Alchemy 筛选后的计费。注册套餐前须按实际过滤/响应/计量口径另测。

研究脚本/聚合输出保存在本机私有临时目录 `/tmp/polycopy-pending-study/`，不提交真实
订单、交易哈希、钱包或 token 标识。本次脚本是观察实验，不是生产采集器交付。

文档复查纠正了“收包”和“可执行候选 ready”混用的计时口径；本地链接、标识扫描及
`git diff --check` 通过。按仓库要求实际重跑现有 Rust gate：
`cargo test --all-features --locked` 780 passed / 0 failed，
`cargo clippy --all-targets --all-features --locked -- -D warnings` 通过。
没有修改 Rust 实现；现有测试通过不等于 pending 观察脚本或未来执行路径已通过回归验证。
