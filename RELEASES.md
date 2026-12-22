# Production releases

Newest first. Times are Asia/Shanghai (CST).

项目支持多服务器独立部署，版本、服务、配置、账本和备份按服务器分别记录。
生产程序默认在本地构建，服务器只接收及校验产物、切换版本并运行服务。
发布流程及显式目标选择见 `@docs/OPERATIONS.md` — “Deploy a release”和
“Local Linux artifact upload (FUND-10)”。每次发布先保存目标服务器的数据库和配置备份，
完成后核验实际版本、配置指纹、资金缓存及运行状态。

涉及迁移时，引擎在启动时应用；`copy_config_apply` 在配置写入前也会迁移。
展示面板与通知程序只读，不执行迁移。

Each release commit is tagged locally as `prod-YYYYMMDD-<short-hash>`.

Older months are archived unchanged under `docs/releases/`:
[`@docs/releases/2026-11.md` · Production releases — 2026-11](docs/releases/2026-11.md#production-releases--2026-11),
[`@docs/releases/2026-10.md` · Production releases — 2026-10](docs/releases/2026-10.md#production-releases--2026-10),
[`@docs/releases/2026-09.md` · Production releases — 2026-09](docs/releases/2026-09.md#production-releases--2026-09).
When a new month's first entry is added, move the previous month's entries to
`docs/releases/<YYYY-MM>.md` and update incoming references (`python3 tools/check_docs.py`).

## 8.220.180.39 部署 `820713c`（不交易）：EXEC-38 同市场平衡定量修复与 ARCH-02 架构整理 — 2026-12-23 02:54–03:00 CST

- 版本：main `820713c`（PR #129 合并提交），相对 `9de7c16` 增加 EXEC-38（PR #129，`balance_within_market` 买入按意图 id 查对侧持仓）、ARCH-02（PR #128，架构整理）及文档；用户授权“部署 820713c 到 8.220.180.39，不交易”。本地构建 Linux 产物（glibc 下限 2.35），`--check-only` 通过；无迁移、无配置变更，`deploy/` 与依赖未变。该提交在 main 上的 CI 4 项通过；合并前本地 1128 个测试、clippy、fmt 与文档检查通过。
- 部署前状态：引擎 failed（2026-12-11 熔断退出后未启动），无引擎进程、无活动账本，因此没有数据库可备份；没有暂停或排空步骤。配置复制到 `/etc/polycopy-engine/archive/20261222T185421Z-pre-820713c`，`persistent-public.env` 指纹 `f4ae4a02…`，部署后不变。
- 02:54 开始上传（约 6 分钟），在服务器核验 10 个程序的 SHA256、`lock_probe` 空参探针与动态库。03:00:37 确认无引擎进程后原子切换 `current=820713c`、`previous=9de7c16`，`copy_persistent` 内嵌提交号一致。
- 现状：保持不交易，引擎未启动，没有活动账本，服务器上没有 `trading-config.json`。新版本未在服务器上启动过，实盘行为未验证。恢复交易需新配置、空账本并启用 `venue_cash_cache`，且需用户单独授权。

## 8.220.180.39 部署 `9de7c16`（不交易）：PERF-13 冷市场一次读取与未准入重试节流 — 2026-12-23 01:48–01:49 CST

- 版本：main `9de7c16`（PR #127 合并提交），相对 `4decaa0` 增加 PERF-13（PR #126，`d16a35c`）及文档；用户授权“部署到生产服务器，先不恢复交易”。本地构建 Linux 产物（glibc 下限 2.35），`--check-only` 通过；无迁移、无配置变更，`deploy/` 与依赖未变。该提交在 main 上的 CI 通过；PR #126 合并前本地 1123 个测试、clippy、fmt、功能组合、release 构建与文档检查通过。
- 部署前状态：引擎 failed（2026-12-11 熔断退出后未启动），Web 面板、通知、盘口采样均未运行，无活动账本，因此没有数据库可备份；没有暂停或排空步骤。配置复制到 `/etc/polycopy-engine/archive/20261222T174812Z-pre-9de7c16`，`persistent-public.env` 指纹 `f4ae4a02…`，部署后不变。
- 01:48 上传并在服务器核验 10 个程序的 SHA256 与 `lock_probe` 空参探针。01:49:27 确认无引擎进程后原子切换 `current=9de7c16`、`previous=4decaa0`，`copy_persistent` 内嵌提交号一致，动态库齐全。首次切换脚本因校验目录写错，在切换前中止，未改变任何文件；修正后重跑成功。
- 现状：保持不交易，引擎未启动，没有活动账本，服务器上没有 `trading-config.json`。实盘延迟未验证。恢复交易需新配置、空账本并启用 `venue_cash_cache`，且需用户单独授权。

## 8.220.180.39 部署 `4decaa0`（不交易）：PERF-11 并行执行与 PERF-12 市场预取 — 2026-12-22 01:33–01:36 CST

- 版本：main `4decaa0`（PR #124 合并提交），包含 PERF-11（PR #121，默认增强调度、热容量 8）与 PERF-12（PR #123，GTD 市场信息预取）；用户授权“部署但不交易”。本地构建 Linux 产物（glibc 下限 2.35），`--check-only` 通过；无迁移、无配置变更。CI 4 项通过；本地 1119 个测试、clippy、fmt、功能组合、release 构建与文档检查通过。
- 部署前状态：引擎 failed（2026-12-11 熔断退出后未启动），Web 面板、通知、盘口采样均未运行，无活动账本，因此没有数据库可备份；没有暂停或排空步骤。配置复制到 `/etc/polycopy-engine/archive/20261221T173339Z-pre-4decaa0`，`persistent-public.env` 指纹 `f4ae4a02…`，部署后不变。
- 01:34 上传并在服务器核验 10 个程序的 SHA256 与 `lock_probe` 空参探针，`current` 未变、未启动服务。01:35 确认无引擎进程后原子切换 `current=4decaa0`、`previous=caaa11e`，`copy_persistent` 内嵌提交号与 `4decaa0` 一致。
- 核验时曾在 SSH 会话（未加载 `EnvironmentFile`）里误执行一次 `copy_persistent --version`，与 `@docs/OPERATIONS.md` — “Local Linux artifact upload (FUND-10)” 不对交易程序做通用参数探测的要求不符。该命令无输出，没有残留进程；数据目录没有新文件，也没有生成锁文件。
- 现状：按部署前状态保持不交易，引擎未启动；服务器上没有 `trading-config.json`，引擎目前也无法启动。恢复交易需新配置、空账本并启用 `venue_cash_cache`（否则退回串行调度），且需用户单独授权。

## 8.220.180.39 停用全部跟单对象并归档账本 — 2026-12-16 01:01–01:02 CST

- 背景：引擎自 2026-12-11 01:20 CST 起按用户要求暂停（`user requested stop: ongoing losses 2026-12-10`，熔断退出 21），`current=caaa11e`、`previous=81797be`、schema 50。按用户要求不再跟随 leader 1–4，旧账本整体归档，下次部署从全新空账本开始。
- 归档前账本：意图 518 条，未完成意图 0，对账事项 6 条均已关闭，在途尝试 0。4 名 leader 名下仍记有 84 个代币的虚拟持仓批次；这些代币留在钱包，链上不受影响，引擎不再跟踪，由用户自行处理。
- 01:01:30 最终备份 `polycopy-33d0-fresh-20261215T170130Z-final-retire-leaders.sqlite`（schema 50，0600）。
- 停止 Web 面板和通知服务。持引擎锁把账本及 `-wal`、`-shm`、`.lock` 移到 `/var/lib/polycopy-engine/retired-20261215-leaders/`；只读打开 `quick_check` 为 ok，schema 50，leader 4 名、意图 518 条。`trading-config.json` 移到 `/etc/polycopy-engine/archive/retired-20261215-leaders/`，同目录另存一份 `persistent-public.env`；通知游标 `cursor.json` 移到 `/var/lib/polycopy-engine-notify/retired-20261215-leaders/`。没有删除任何文件。
- 现状：引擎为 failed（熔断退出），Web 面板和通知已停止，只有 ops-apply 套接字仍在监听；数据目录里已没有活动账本，服务器上也没有 `trading-config.json`，引擎无法启动。`persistent-public.env` 仍指向旧账本路径并保留 `ALLOWED_LEADER_IDS=1,2,3,4`，下次部署时随新配置重新生成。

## 8.220.180.39 暂停交易；Polymarket 切换到 NEX — 2026-12-11 01:20 CST／2026-12-14

- 2026-12-11 01:20:18 CST（12-10 17:20 UTC）通过 `persistent_control pause` 暂停，原因 `user requested stop: ongoing losses 2026-12-10`（用户因持续亏损要求停止，在另一会话中执行）。引擎排空后以退出码 21 停止，版本仍为 `caaa11e`，无配置或数据库变更。部署后至暂停共生成 118 条交易意图，14 条完成。
- 2026-12-14 Polymarket 停盘迁移到 NEX，08:13 UTC（16:13 CST）结束，较计划晚 13 分钟，随后约 5 分钟只允许平仓。切换期间引擎一直暂停，未提交订单。
- 2026-12-15 只读核验：仍为暂停，未结对账事项 0，在途尝试 0；CLOB `/time` 正常响应。`@docs/NEX_MIGRATION.md` — “NEX 撮合引擎切换准备（EXEC-37）” 中待核实各项需恢复交易、出现新成交后才能核对。恢复交易需用户单独授权。

## 8.220.180.39 部署 `caaa11e`：按 NEX 成交规则结算（EXEC-37） — 2026-12-10 03:26–03:27 CST

- 版本：PR #35 合并提交 `caaa11e`，本地构建 Linux 产物并上传核验；无迁移、无配置变更。为 2026-12-14 NEX 撮合引擎切换准备：GTD 与延迟 FAK 结算不再依赖 `associate_trades`，`FAILED` 改为未定，`TRADE_STATUS_` 前缀状态映射；说明见 `@docs/NEX_MIGRATION.md` — “NEX 撮合引擎切换准备（EXEC-37）”。GitHub Actions 仍因账单无法运行；本地 1252 个测试、clippy、fmt、功能组合与文档检查通过。
- 03:26 `persistent_control pause`，排空退出（退出码 21）；未结对账事项、非终态意图、在途尝试和执行队列均为 0。数据库备份 `polycopy-33d0-fresh-20261209T192649Z-pre-caaa11e.sqlite`（schema 50），配置归档 `/etc/polycopy-engine/archive/20261209T192743Z-pre-caaa11e`（指纹 `trading-config.json` `514bbc41…`、`persistent-public.env` `f4ae4a02…`，部署后不变）。持引擎锁切换 `current=caaa11e`、`previous=81797be`。
- 以暂停状态启动 PID 471952（`caaa11e`），schema 50，未结案例 0；03:27 恢复为 `running-allowed`，WS 已连接，Web 面板重启到新版本，通知服务 active，失败单元 0。

## 8.220.180.39 部署 `81797be`：按金额下单的 FAK 买入不再被份数小数位检查误拒（EXEC-36） — 2026-12-09 23:21–23:23 CST

- 版本：PR #34 合并提交 `81797be`，本地构建 Linux 产物并上传核验；无迁移、无配置变更。修复前 leader 3、4 的固定金额分档 BUY（intent 335、336、338、340、342、357、358）在准备阶段被拒，均未提交。GitHub Actions 仍因账单无法运行；本地 1249 个测试、clippy、fmt、文档检查通过。
- 23:21 `persistent_control pause`，排空退出（退出码 21）；未结对账事项、非终态意图、在途尝试和执行队列均为 0。数据库备份 `polycopy-33d0-fresh-20261209T152207Z-pre-81797be.sqlite`（schema 50），配置归档 `/etc/polycopy-engine/archive/20261209T152300Z-pre-81797be`（指纹 `trading-config.json` `514bbc41…`、`persistent-public.env` `f4ae4a02…`，部署后不变）。持引擎锁切换 `current=81797be`、`previous=0bd9b12`。
- 以暂停状态启动 PID 467859（`81797be`），schema 50，未结案例 0；23:23 恢复为 `running-allowed`，WS 已连接，Web 面板重启到新版本，通知服务 active，失败单元 0。

## 8.220.180.39 部署 `0bd9b12`：只用 FAK（`fak_only_v1`）与按金额分档（EXEC-35） — 2026-12-09 03:41–03:44 CST

- 版本：PR #33 合并提交 `0bd9b12`，本地构建 Linux 产物并上传核验。新增迁移 0050（重建 `leader_policy` 放宽 `execution_strategy` CHECK），部署前在备份副本上试运行：4 行逐字一致，外键与完整性检查通过。GitHub Actions 仍因账单无法运行；本地 1248 个测试、clippy、fmt、功能组合与文档检查通过。
- 03:41 `persistent_control pause`，排空退出（退出码 21）；未结对账事项、非终态意图、在途尝试和执行队列均为 0。数据库备份 `polycopy-33d0-fresh-20261208T194148Z-pre-0bd9b12.sqlite`（schema 49），配置归档 `/etc/polycopy-engine/archive/20261208T194148Z-pre-0bd9b12`（指纹 `trading-config.json` `8dac694a…`、`persistent-public.env` `f4ae4a02…`）。持引擎锁切换 `current=0bd9b12`、`previous=134a146`。
- 按用户要求用 `ops_apply apply-staged` 改配置（工具再次备份到 `/etc/polycopy-engine/archive/20261209-034347` 与 `polycopy-20261209-034347.sqlite`）：leader 1 `authentic-ski-33d0`、3 `address-0cb10c`、4 `address-dba10a` 的 `execution_strategy` 由 `fak_first_v1` 改为 `fak_only_v1`（BUY 无成交即放弃，不挂 GTD；SELL 不变）；leader 3、4 去掉固定 100 份，改为按跟随对象成交金额分档：<5 USDC 不跟，5–<50 跟 5 USDC，50–<200 跟 15 USDC，≥200 跟 30 USDC。leader 1 仍按 50% 比例，leader 2 不变；预算与其他字段不变。复查三处一致，部署后 `trading-config.json` 指纹 `514bbc41…`，`persistent-public.env` 不变。
- 以暂停状态启动 PID 442840（`0bd9b12`），schema 50，策略与分档按上入库，未结案例 0；03:44 恢复为 `running-allowed`，WS 已连接，Web 面板重启到新版本，失败单元 0。

## 8.220.180.39 部署 `134a146`：外部卖出恢复接受不可卖零头（EXEC-34）；清理 Satoshi June 2027 并恢复交易 — 2026-12-07 04:17–04:18 CST

- PR #32 因 GitHub Actions 账单问题未能运行 CI。本地已运行 fmt、Clippy、全功能测试（1246 通过）、7 个独立功能组合、模块依赖环和文档检查，均通过。经用户确认后合并，部署 main `134a146d2f6e3fa8cd005369c31b2243f28bc387`。本地构建，上传后服务器逐项核验 SHA256 和启动探针。
- 切换前引擎仍为熔断暂停：未结对账事项 0，未终结意图 0，在途尝试 0。数据库备份 `polycopy-33d0-fresh-20261206T201734Z-pre-134a146.sqlite`（schema 49，0600）；配置归档于 `/etc/polycopy-engine/archive/20261206T201738Z-pre-134a146/`。配置指纹 `persistent-public.env` `f4ae4a02…`、`trading-config.json` `8dac694a…`，部署后不变。停止服务后持引擎锁切换为 `current=134a146`、`previous=585dc6e`。
- `clear-external-exit-lot`（Satoshi June 2027 Yes）：预演读到严格持仓 0.001852；`--apply` 后 leader 3 持仓 101.851852→0.001852（零头，后续卖出按尘埃持仓拒绝，不开案例）。
- 以暂停状态启动 PID 397654（`134a146`），核验无未决事项后，04:18 按用户授权 `resume`，状态为 `running-allowed`，三条 WS 有数据。Web 面板已切到新版本；通知和 ops-apply 套接字为 active，失败单元 0。本地标签 `prod-20261207-134a146`。

## 8.220.180.39 部署 `585dc6e`：引擎外卖出的持仓恢复命令（EXEC-34）；清理三笔已在引擎外卖出的持仓 — 2026-12-07 03:44–03:50 CST

- 起因：12-07 03:09:46 intent 283（leader 4 SELL，Austin 72–73°F Yes）按虚拟持仓 11.36 份定量，严格持仓读到 0，开 `balance_drift` / `computed sell quantity is not positive`，熔断退出（退出码 21）。用户确认该 11.36 份（12-07 01:55 @0.195）及两笔 Satoshi（12-06 16:05–16:06，101.85 @0.21、100 @0.25）均为本人在网页卖出。
- PR #29 因 GitHub Actions 账单问题未能运行 CI（任务未启动）。本地已完整运行 CI 对应检查，均通过：fmt、7 个独立功能组合、全功能构建和测试（1244 通过）、Clippy、模块依赖环、Python 离线测试和文档检查。gitleaks 本机未安装，未运行；改动中按密钥模式检索无命中。经用户确认后合并，部署 main `585dc6e48678453fe1a7f46f6fb0f4a268aaa812`。11 个 Linux 程序在本地构建，上传后服务器逐项核验 SHA256 和启动探针。
- 切换前引擎已因熔断停止。数据库备份 `polycopy-33d0-fresh-20261206T194514Z-pre-585dc6e.sqlite`（schema 49，0600）；配置归档于 `/etc/polycopy-engine/archive/20261206T194517Z-pre-585dc6e/`。配置指纹 `persistent-public.env` `f4ae4a02…`、`trading-config.json` `8dac694a…`，部署后不变。持引擎锁切换为 `current=585dc6e`、`previous=6b38167`。
- 引擎停止时运行恢复命令，带引擎的 `LoadCredential` 做严格 V2 持仓读取，先预演后 `--apply`：
  - `resolve-external-exit-sell 283`：严格持仓 0，leader 4 持仓 11.36→0，intent 283 置为 rejected，case 6 关闭；
  - `clear-external-exit-lot`（Satoshi Dec 2027 Yes）：严格持仓 0，leader 3 持仓 100→0；
  - Satoshi June 2027 Yes 严格持仓为 0.001852（卖出 101.85，剩余零头），命令按设计拒绝，leader 3 持仓仍为 101.851852。#16 若卖出该代币，会再次触发同类熔断，待后续处理。
- 03:49:11 以暂停状态启动 PID 396618（`585dc6e`），资金缓存预热中，等待明确恢复。未结对账事项 0，未终结意图 0，在途尝试 0。Web 面板重启到新版本（PID 396883），通知和 ops-apply 套接字为 active，失败单元 0。本次为熔断停机，**保持暂停**，恢复交易需用户另行授权。本地标签 `prod-20261207-585dc6e`。

## 8.220.180.39 新增跟单对象 Address-0cb10c、Address-dba10a，V2 单笔买入上限调至 100 — 2026-12-06 06:09–06:11 CST

- 按用户要求新增 leader 3 `address-0cb10c`（`0x0cb10c40…dda76c`）和 leader 4 `address-dba10a`（`0xdba10a9b…3d8239`）。两人参数相同：每笔买入固定 100 份（`max_order_shares` 100，不设 `size_ratio`），单笔名义上限 100 USDC，`fak_first_v1` GTD 140 秒，同市场同方向不重复，价格容差 0.02，信号最长等待 5 秒，滚动预算每人 200 USDC/24 小时。选择依据是引擎回测（`tools/audit_pnl_health.py leader-history`）中固定 100 份的收益率分别为 +25.7%（2821 个市场）和 +18.2%（808 个市场）。
- 同时把 `POLYCOPY_V2_MAX_ORDER_USDC` 从 10 调到 100。该变量在 `sign` 模式下必填；100 与账户级单笔上限 `max_order_notional_usdc` 相同，等同于取消 V2 专属上限，固定 100 份的 V2 买单在价格不高于 1 时不再被拒。
- 06:09:10 `persistent_control pause`，排空退出（退出码 21）；未结对账事项、在途尝试和执行队列均为 0。数据库备份 `polycopy-33d0-fresh-20261205T220917Z-pre-add-0cb10c-dba10a.sqlite`（schema 49）。
- 用 `ops_apply apply-staged` 应用配置草稿：工具再次备份配置（`/etc/polycopy-engine/archive/20261206-061008`）和数据库，写入 `trading-config.json`，用 `copy_config_apply` 新建 leader 3、4（leader 1、2 不变），同步 `ALLOWED_LEADER_IDS=1,2,3,4` 并 reconfigure，三处复查一致。随后单独修改公共配置中的 V2 上限。部署后指纹 `persistent-public.env` `f4ae4a02…`、`trading-config.json` `8dac694a…`。
- 以暂停状态启动 PID 372623（`6b38167`），进程环境已加载 V2 上限 100 和 leader 1–4，资金缓存已刷新（635.47 USDC）。06:10:57 恢复为 `running-allowed`；三条 WS 已连接，Web 面板重启后健康检查返回 200，失败单元 0。

## 8.220.180.39 部署 `6b38167`：V2 挂单按已持久化步长校验价格（EXEC-33） — 2026-12-06 06:01–06:02 CST

- PR #27 的四项 CI 通过，合并后部署 main `6b38167620574a5a5ec9beee69017286549aa0f9`。11 个 Linux 程序在本地构建，上传时校验提交在 main 上；服务器逐项核验 SHA256 和启动探针，动态库无缺失。
- 改动影响：无迁移，schema 保持 49，配置未改。签名前用 `copy_intents.tick_size` 覆盖 SDK 步长缓存，并去掉价格末尾的 0，关键路径不增加网络请求。
- 切换前为 `running-allowed`。06:01:08 执行 `persistent_control pause`，引擎排空后退出（退出码 21）。数据库备份 `polycopy-33d0-fresh-20261205T220119Z-pre-6b38167.sqlite`（schema 49，0600）；公共配置及策略归档于 `/etc/polycopy-engine/archive/20261205T220123Z-pre-6b38167/`。配置指纹 `persistent-public.env` `c8a4adcf…`、`trading-config.json` `f0b37f7f…`，部署后不变。
- 切换前账本：未结对账事项 0，在途尝试 0，执行队列 0。持引擎锁切换为 `current=6b38167`、`previous=1e512b8`。
- 以暂停状态启动 PID 371306，内嵌提交 `6b38167`，重启 0 次。资金缓存已刷新（635.47 USDC）。Web 面板（PID 371325）已切到新版本；通知和 ops-apply 套接字为 active。
- 06:02:41 按部署流程恢复为 `running-allowed`；三条 WS 连接已连上，失败单元 0。首笔步长为 0.001 的 V2 挂单待自然验证。本地标签 `prod-20261206-6b38167`。

## 8.220.180.39 调整 V2 单笔买入上限 — 2026-12-04 12:18 CST

按用户要求将 `POLYCOPY_V2_MAX_ORDER_USDC` 从 2 调至 10，版本为 `1e512b8`。变更前已备份 schema 49 账本（`20261204T041759Z-pre-v2-cap-10`）并归档公共配置（`20261204T041803Z-pre-v2-cap-10`）。暂停排空后重启，核验进程已加载上限 10 和签名模式，资金缓存已刷新，未结对账事项和在途尝试均为零。12:18:05 CST 恢复至 `running-allowed`。

## 8.220.180.39 部署 `1e512b8` — 2026-12-04 10:16 CST

- PR #23 的四项 CI 通过。合并提交与受测提交 `ea194b9` 的源码树一致。11 个 Linux 程序按合并提交构建，服务器逐项核验 SHA256、动态库和启动探针。
- 切换前为 `running-allowed`。数据库备份 `20261204T021212Z-pre-1e512b8` 完整性检查通过，公共配置及策略归档于 `20261204T021216Z-pre-1e512b8`。切换前后配置内容一致，无数据库迁移，schema 49。
- 暂停排空后持引擎锁切换。引擎和面板使用新版本，重启计数均为 0；通知与面板套接字 active。回滚版本为 `dba22c0`。
- 10:16 CST 核验：跟单暂停，资金缓存已刷新，未结对账事项、在途尝试、规划队列均为 0。
- 10:21:48 CST 经用户单独授权恢复原有跟单。恢复前未结对账事项、在途尝试及待处理意图均为 0，资金快照年龄 1928 ms。10:22 CST 复核为 `running-allowed`，引擎 PID 327946，重启计数 0，已记录 WS 和信号分组事件。

## 8.220.180.39 开启 V2 下单 — 2026-12-04 09:20 CST

生产版本 `dba22c0`。备份 schema 49 账本（`20261204T011959Z-pre-v2-sign`）并归档公共配置（`20261204T012015Z-pre-v2-sign`）。暂停排空后设置 `POLYCOPY_V2_MARKETS=sign` 和 `POLYCOPY_V2_MAX_ORDER_USDC=2`，重启并核验进程环境及持仓 RPC 已配置，恢复至 `running-allowed`。核对时未结对账事项和开启后新尝试均为 0，首笔自然 V2 买卖待验证。

## 8.220.180.39 部署 `dba22c0`：EXEC-31 第二期收尾与第三期开关（V2 下单保持关闭） — 2026-12-04 02:45–02:48 CST

- **合并与版本**：按用户要求合并 PR #19（`ded7e17` 发布记录）、#20（第二期其余项）和 #21（第三期开关），部署 main `dba22c0128b9cf14e3eb9c65304cfaecec08589d`。三个 PR 的 CI 四项都通过（#20 的 REST 回填测试一次超时，重跑通过）。
- **改动影响**：
  - 无迁移，schema 保持 49；配置未改动。
  - 链上证据模块加入 Exchange V3。这些模块在生产上都未启用，行为不变。
  - V2 手续费、用户频道和回执核对后无需改动。
  - 新增 `POLYCOPY_V2_MARKETS`（默认 `refuse`）和 V2 单笔买入上限 `POLYCOPY_V2_MAX_ORDER_USDC`；生产未设置，V2 市场仍在签名前拒绝。
- **构建与上传**：本地构建 Linux 程序，上传时校验提交在 main 上，服务器复核通过。
- **部署前**：
  - `running-allowed`，账本没有未关闭的 case、在途尝试和排队任务。
  - 从新版本目录运行 `venue-probe`：`v2_orders refuse`、`v2_position_source configured`；V2 持仓 `strict_position 0`；V1 对照 25，与账本一致。
- **暂停与备份**：
  - 02:45:56 `persistent_control pause`，引擎排空后退出（退出码 21），复核账本不变。
  - 数据库备份 `backups/polycopy-33d0-fresh-20261203T184603Z-pre-dba22c0.sqlite`（schema 49、0600）。
  - 配置归档 `/etc/polycopy-engine/archive/20261204-024613-pre-dba22c0/`；指纹 `persistent-public.env` `bb97362d…`、`trading-config.json` `f0b37f7f…`，部署后不变。
- **切换与启动**：
  - 持引擎锁切换 `current=dba22c0`、`previous=ded7e17`。
  - 以暂停状态启动 PID 317284，内嵌提交 `dba22c0`，重启 0 次。
  - 按部署流程恢复为 `running-allowed`。
- **部署后核对**：链上信号两个端点错误 0；WS 三条连接已连上；引擎、通知、面板均 active。本地标签 `prod-20261204-dba22c0`。
- **未做**：开启 V2 下单（`POLYCOPY_V2_MARKETS=sign`、上限 2 USDC）需用户另行授权。

## 8.220.180.39 部署 `ded7e17`：V2 市场严格持仓读 PositionManager 并启用（EXEC-31，ADR 0006） — 2026-12-04 01:34–01:37 CST

- **合并与版本**：按用户要求合并 PR #17（`b28d983` 发布记录）和 #18（ADR 0006），部署 main `ded7e17f92bed7cc270c3b11e971f1e3553d8c07`。
  - #18 与 #17 在 `PLAN.md` 的 EXEC-31 行冲突，手工合并后重跑 CI。
  - #17、#18 的 CI 四项都通过。
- **改动影响**：
  - 无迁移，schema 保持 49。
  - V2 市场代币（编号最高字节为模块 1/2，且市场版本为 `v2`）的严格持仓改读 PositionManager 链上 `balanceOf`；普通 V1 代币路径不变、不加请求。
  - V2 下单仍在签名前拒绝（`V2MarketPolicy::Refuse`）。
- **配置改动**（用户授权）：`persistent-public.env` 新增 `POLYCOPY_POSITION_RPCS`，值沿用 `POLYCOPY_CHAIN_SIGNAL_RPCS` 的两个节点；指纹 `09bcbb86…` → `bb97362d…`，`trading-config.json` `f0b37f7f…` 不变。
- **构建与上传**：本地构建 Linux 程序，上传时校验提交在 main 上，服务器复核通过。
- **部署前**：
  - `running-allowed`，账本没有未关闭的 case、在途尝试和排队任务。
  - 从新版本目录以临时环境文件运行 `venue-probe`：V2 持仓 ID 走链上，`strict_position 0`（我方无此持仓）；V1 对照 token CLOB 余额 25、`strict_position 25`，与账本一致；不存在的 token `12345` 仍走 CLOB 返回 0（V1 路径的既有问题，未改）。
- **暂停与备份**：
  - 01:34:55 `persistent_control pause`，引擎排空后退出（退出码 21），复核账本不变。
  - 数据库备份 `backups/polycopy-33d0-fresh-20261203T173513Z-pre-ded7e17.sqlite`（schema 49、0600）。
  - 配置归档 `/etc/polycopy-engine/archive/20261204-013518-pre-ded7e17/`。
- **切换与启动**：
  - 持引擎锁切换 `current=ded7e17`、`previous=b28d983`。
  - 以暂停状态启动 PID 311436，内嵌提交 `ded7e17`，重启 0 次；进程环境含 `POLYCOPY_POSITION_RPCS`。
  - 按部署流程恢复为 `running-allowed`。
- **部署后核对**：链上信号两个端点错误 0（端点 0 `range_retries` 9）；WS 三条连接已连上；引擎、通知、面板均 active。
- **未验证**：我方尚无 V2 持仓，链上读出非零持仓的情形待第三期小额买入后核对。本地标签 `prod-20261204-ded7e17`。

## 8.220.180.39 部署 `b28d983`：`venue-probe` 与链上信号区块范围重试（EXEC-31） — 2026-12-03 20:23–20:25 CST

- **合并与版本**：按用户要求合并 PR #15（`a07d0b8` 发布记录）和 #16（EXEC-31 第二期第一步），部署 main `b28d983272fc89eb99aa46c1af2c8f17d4af3323`。
  - #16 与 #15 在 `PLAN.md` 相邻两行冲突，手工合并后重跑 CI。
  - 两个 PR 和合并后 main 的 CI 四项都通过。
- **改动影响**：
  - 无迁移，schema 保持 49；配置未改动。
  - 新增只读命令 `persistent_control venue-probe`。
  - 链上信号：负载均衡端点返回 `invalid block range params` 时，不再计为错误、不退避，下一轮重试同一范围，计入 `range_retries`。
- **构建与上传**：本地构建 Linux 11 个程序（glibc 下限 2.35），上传时校验提交在 main 上，服务器复核通过，`lock_probe` 通过。
- **部署前**：
  - `running-allowed`，账本没有未关闭的 case、在途尝试和排队任务；`a07d0b8` 运行期间没有新 intent，也没有 leader 的 V2 成交经链上到达。
  - `a07d0b8` 端点 0 运行约 47 分钟，约 9,100 次轮询中 252 次区块范围错误。
- **暂停与备份**：
  - 20:23:23 `persistent_control pause`，引擎排空后退出（退出码 21），复核账本不变。
  - 数据库备份 `backups/polycopy-33d0-fresh-20261203T122340Z-pre-b28d983.sqlite`（schema 49、0600）。
  - 配置归档 `/etc/polycopy-engine/archive/20261203-202345-pre-b28d983/`；指纹 `persistent-public.env` `09bcbb86…`（含上次新增的 `POLYCOPY_CHAIN_SIGNAL_RPCS`），`trading-config.json` `f0b37f7f…`。
- **切换与启动**：
  - 持引擎锁切换 `current=b28d983`、`previous=a07d0b8`。
  - 以暂停状态启动 PID 304576，可执行文件和日志里的内嵌提交都是 `b28d983`，重启 0 次。
  - 按部署流程恢复为 `running-allowed`。
- **部署后核对**：
  - 链上信号两个端点都跟到最新区块；端点 0 首个 60 秒统计为错误 0、`range_retries` 5，没有 `poll_failure`。
  - WS 三条连接都已连上；告警检查无告警；引擎、通知、面板均 active；两个配置文件指纹与部署前一致。
  - 本地标签 `prod-20261203-b28d983`。
- **`venue-probe` 只读探测**（在部署前从版本目录运行，用生产凭证）：
  - V2 持仓 ID：市场元数据正常（`v2`、步长 0.001、negRisk、手续费 0.01），余额 0，我方本无此持仓。
  - V1 对照 token：余额 25 份，与账本持仓批次一致。
  - 不存在的 token `12345`：元数据接口全部 404，但余额接口返回 0、不报错。
  - 余额接口返回的授权列表只有 negRisk adapter 和两个 V2 交易所，没有 Exchange V3，说明它很可能只读 CTF 余额、看不到 PositionManager 里的 V2 持仓。V2 持仓查询方案待定，见 PLAN 的 EXEC-31。

## 8.220.180.39 部署 `a07d0b8`：启用 V2 市场链上信号（EXEC-32） — 2026-12-03 19:35–19:37 CST

- **背景**：公开 Activity WS 不推送 V2 市场成交，leader 2 的 V2 信号只能靠 REST，晚 2.9–4.9 秒，超过 3 秒信号时限。按用户要求合并 PR #14（ADR 0005），部署 main `a07d0b85e2b4b8edbf31f3acf76652bdfd090432` 并启用链上信号源。PR 和合并后 main 的 CI 四项都通过。
- **改动影响**：
  - 无迁移，schema 保持 49。
  - 新增可选信号来源：maker 为跟随地址的 Exchange V3 `OrderFilled` 日志，来源记为 `onchain_ws`，与 Activity 共用信号分组身份。
  - 成交确认、资金和恢复不变；下单关键路径没有新增网络调用。
  - V2 市场下单仍在签名前拒绝（`V2MarketPolicy::Refuse`）。
- **构建与上传**：
  - 本地构建 Linux 11 个程序（glibc 下限 2.35），核对 SHA256 和内嵌提交号。
  - 上传时校验提交在 main 上，服务器复核通过，`lock_probe` 通过。
- **部署前**：引擎 PID 281656 `running-allowed`。账本只读核对：
  - 未关闭的 case 0，没有在途尝试（尝试全部为 finalized 或 rejected），规划队列为空。
- **暂停与备份**：
  - 19:35:03 `persistent_control pause deploy a07d0b8 EXEC-32 chain signal`，引擎排空后按暂停退出（退出码 21），复核账本不变。
  - 数据库备份 `backups/polycopy-33d0-fresh-20261203T113523Z-pre-a07d0b8.sqlite`（schema 49、0600）。
  - 配置归档 `/etc/polycopy-engine/archive/20261203-193529-pre-a07d0b8/`。
  - 部署前指纹：`persistent-public.env` `646a541a…`，`trading-config.json` `f0b37f7f…`。
- **切换与配置**：
  - 持引擎锁（`flock` 账本 `.lock`）切换 `current=a07d0b8`、`previous=d1219f6`。
  - 在 `persistent-public.env` 末尾新增 `POLYCOPY_CHAIN_SIGNAL_RPCS`，在服务器上从现有 `POLYCOPY_GTD_CHAIN_RPCS` 复制两个 HTTPS 端点，URL 未输出。轮询间隔用默认 300 ms。
  - 该键不归面板管理，面板重新生成文件时原样保留。`trading-config.json` 未改动。
- **启动与恢复**：
  - 19:36 以暂停状态启动 PID 303025。可执行文件和日志里的内嵌提交都是 `a07d0b8`，现金缓存预热后等待恢复，重启 0 次。
  - 按部署流程恢复部署前的状态：`persistent_control resume`，状态为 `running-allowed`。
  - 日志出现 `CHAIN_SIGNAL_EVENT enabled`，WS 三条连接都已连上。
- **部署后核对**：
  - 两个端点的游标都跟到最新区块。
  - 端点 1 没有错误。端点 0（负载均衡）约 3% 的轮询返回 `invalid block range params`，原因是部分后端节点比报告的最新区块落后；失败的范围下一轮整段重试，游标照常前进。
  - 告警检查无告警。引擎、通知、面板均 active，重启 0 次；`trading-config.json` 指纹不变。
  - 本地标签 `prod-20261203-a07d0b8`。
- **后续**：
  - 端点 0 的区块范围错误改为不退避，留在下一个 PR 修正。
  - 等 leader 2 下一笔 V2 成交，核对 `CHAIN_SIGNAL` 的 `block_lag_ms` 和信号延迟。

## 8.220.180.39 恢复交易（现有配置） — 2026-12-03 11:26 CST

- **前提**：按用户要求，先确认“V2 跳过”的行为符合预期。
  - 代码路径：FAK 和 post-only GTD 都在签名前检查市场版本。非 `v1` 的市场返回准备阶段错误，由 `reject_pre_submit_intent` 处理：intent 改为 `rejected`，同一事务内释放共享资金预留和市场名额，不生成尝试记录，也不提交。
  - runner 遇到 `Rejected` 只记录事件，不触发熔断；熔断只来自需要对账的错误。
  - 实时只读核对：CLOB 对 intent 184 的市场返回 `"v":"v2"`，对最近成交的市场返回 `"v":"v1"`，与护栏的判断一致。
- **限额**：用户选择沿用现有配置，没有改动。
  - leader 2 的 BUY 是 Leader 单 ≥5 USDC 时固定 5 USDC，滚动额度 50 USDC/10 分钟。
  - leader 1 单笔上限 50 USDC，滚动额度 300 USDC/10 分钟。
  - 账户额度 3000 USDC/天。
- **恢复**：复查结果为 `paused`、未关闭的 case 0、未结 intent 0，引擎 PID 281656 正常运行。11:26 执行 `persistent_control resume`，reason 为 “EXEC-30 V2 guard deployed (d1219f6); case 5 closed after 400 signature rejections; user approved resume with current config 2026-12-03”，状态变为 `running-allowed`。
- **恢复后**：
  - WS 三个连接和 REST 轮询都正常。
  - 暂停期间的 19 条回填信号（intent 185–203，leader 2）全部按 `signal age exceeds policy` 拒绝，没有补跟。
  - intent 184 保持 `rejected`，没有新增尝试；未关闭的 case 为 0。

## 8.220.180.39 部署 `d1219f6`：V2 市场护栏、关闭 case 5 并上线 Web 面板 — 2026-12-03 04:17–04:21 CST

- **背景**：2026-12-02 11:52:48 引擎熔断停机（退出码 21）。
  - leader 2 跟到 Polymarket V2 市场（`"v":"v2"`），intent 184 的 5 次提交都被交易所以 400 `invalid POLY_PROXY signature` 拒绝。
  - 没有生成订单，也没有成交；5 笔预留在拒绝时已经释放。
  - 留下 case 5（`blocked_recovery`／retry budget exhausted），intent 184 停在 `needs_reconcile`。
- **合并与版本**：按用户要求依次合并 PR #6（面板设计）、#7（W1 只读看板）、#8（W2 配置编辑与 CONFIG-02）、#9（EXEC-30 护栏和 `resolve-exhausted-signature-rejection`），部署 main `d1219f62612e5506429dc112482cb9103dc654d5`。
  - 每个 PR 和合并后的 main，CI 四项都通过。
  - 期间 GitHub Actions 大面积故障，PR 事件丢失，恢复后通过 reopen 或推送合并提交重新触发。
- **改动影响**：
  - 迁移 49：`leader_config.archived_at`。
  - 修改了仓库内的 SDK：解析并缓存 `/clob-markets` 的 `v` 字段，见 `@docs/VENDORED_DEPENDENCIES.md` — “市场协议版本（EXEC-30）”。
  - 下单关键路径没有新增网络调用：版本和市场信息一起缓存。
  - 新增程序 `ops_apply`、`web_panel`；新增单元 `polycopy-engine-ops-apply.socket`、`polycopy-engine-ops-apply@.service`、`polycopy-engine-web-panel.service`；通知程序和原有单元不变。
- **构建与上传**：本地构建 Linux 11 个程序（glibc 下限 2.35），核对 SHA256 和内嵌提交号；上传时校验提交在 main 上，复核通过，`lock_probe` 通过。
- **备份**：
  - 04:17:20 备份数据库到 `backups/polycopy-33d0-fresh-20261202T201720Z-pre-d1219f6.sqlite`（schema 48）。
  - 配置备份到 `/etc/polycopy-engine/archive/20261203-041725-pre-d1219f6/`。
- **切换**：04:18 持引擎锁（`flock` 账本 `.lock`）切换 `current=d1219f6`，`previous=b8801bf`。切换前引擎已经停止（failed，退出码 21）。
- **关闭 case 5**：04:18:38 用新版 `persistent_control resolve-exhausted-signature-rejection 184`（以 `polycopy-engine` 用户运行）。
  - 迁移到 schema 49。
  - intent 184 改为 `rejected`、`reserved_qty=0`，case 5 关闭；没有提交或重放任何订单。
  - 核对：没有未关闭的 case、未结 intent，也没有 `submitting`、`uncertain` 或 `prepared` 的尝试。
- **启动**：04:19 以暂停状态启动 PID 281656。
  - 可执行文件核对为新版本，日志显示内嵌提交 `d1219f6`。
  - 现金缓存预热后等待恢复，不启动数据摄取和执行；重启 0 次，没有错误日志。
  - 熔断保持 `paused`，原因仍是 retry budget exhausted。按用户要求，**没有恢复交易**。
- **Web 面板**：
  - 从已发布提交复制三个单元，在服务器上生成登录令牌（0600 root，未输出）。
  - 面板单元原来的条件 `ConditionPathExists=/var/lib/polycopy-engine/polycopy.sqlite` 与本机账本名不一致，systemd 跳过了启动。
  - 加 drop-in `polycopy-engine-web-panel.service.d/20-ledger-condition.conf`，改为判断 `persistent-public.env` 是否存在后，于 04:20 启动 PID 281979。仓库单元的修正随本次记录提交。
  - 核验：
    - 面板只监听 `127.0.0.1:8787`，`/healthz` 和总览页返回 200；
    - 伪造 Host 返回 421，未登录访问 `/config` 重定向到登录页；
    - 套接字是 0600 `polycopy-engine`，`nobody` 连接被拒；
    - 以 `polycopy-engine` 身份经套接字执行只读的 `show-config` 成功，返回 `exit 0`。
- **最终状态（04:20:56）**：
  - 引擎、通知、面板和套接字都是 active，重启 0 次。
  - `persistent-public.env` 和 `trading-config.json` 的 SHA256 与部署前一致。
  - 本地标签 `prod-20261203-d1219f6`。
- **后续**：
  - 恢复交易需用户确认（`persistent_control resume <reason>`）。恢复后 V2 市场的信号会在签名前直接拒绝为“不跟”，不再触发熔断。
  - V2 市场的完整支持见 PLAN 的 EXEC-31。
