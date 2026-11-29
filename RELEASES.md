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
[`@docs/releases/2026-10.md` · Production releases — 2026-10](docs/releases/2026-10.md#production-releases--2026-10),
[`@docs/releases/2026-09.md` · Production releases — 2026-09](docs/releases/2026-09.md#production-releases--2026-09).
When a new month's first entry is added, move the previous month's entries to
`docs/releases/<YYYY-MM>.md` and update incoming references (`python3 tools/check_docs.py`).

## 8.220.180.39 Address-01ced8 改为按金额分档固定 5 USDC、每个格子只建一次仓 — 2026-11-30 02:41 CST

- 按用户要求，只改 leader 2 `address-01ced8` 的策略三项：
  - `buy_notional_tiers`：未启用 → Leader 单笔金额不到 5 USDC 不跟，≥5 USDC 时固定 5 USDC。
  - `size_ratio`：0.1 → 0.5。启用分档后，这一项只决定跟卖份数。
  - `allow_repeated_market_direction`：true → false，同一市场同一方向只建一次仓。
- 其余参数不变：`post_only_gtd_v1`、只挂 maker 单、单笔 10 USDC、GTD 900 秒、容差 0.005、Leader 滚动预算 50 USDC/10 分钟。leader 1 未改动。
- 依据：
  - 原来按 0.1 比例算出的挂单多数不到市场最小 5 份，被拒或发不出去。固定 5 USDC 在任何价格下都至少 5 份。
  - Leader 公开历史 2026-03-23 至 11-29：只跟首笔、Leader 单 ≥5 USDC、固定 5 USDC 的回测 ROI +20.8%（1016 笔），跟全部加仓为 +15.5%。
  - 实测天气盘口价差中位数 0.03，按 5 USDC 吃单比中间价贵约 2.5 美分，所以继续只挂 maker 单，不改 FAK。
  - 回测假设全部成交、持有到结算，属于上限；10–11 月去掉盈利最大的 5 笔后为负。
- 预演：先通过运维面板在数据库副本上试运行，结果为“试运行通过”，改动正好是上述三项，然后放弃。
- 应用：随后通过面板按 y 应用。
  - 配置备份到 `/etc/polycopy-engine/archive/20261130-024120/`，数据库备份到 `backups/polycopy-20261130-024120.sqlite`。
  - 02:41:20 停止服务：SIGTERM 优雅排空，没有在途工作。`copy_config_apply` 只更新 leader 2（`policy_changed=true`），三处复查一致。
  - 02:41:21 启动 PID 198006，交易中断约 1 秒。
- 核对：
  - 数据库 `leader_policy` 中 leader 2 为 `size_ratio=0.5`、`allow_repeated_market_direction=0`、分档如上；leader 1 不变。
  - `trading-config.json` SHA256 `afa7fc4e…` → `f0b37f7f…`，`persistent-public.env` 不变（`646a541a…`）。
  - `running-allowed`，三条 WS 连接正常，重启 0，未结事项 0，通知 active。
- 建议两周后用 `tools/audit_pnl_health.py ledger --leader address-01ced8` 复核实际成交率和盈亏。

## 8.220.180.39 结案 case 3、case 4：intent 87、88 的 FAK 吃单成交 — 2026-11-29 01:37 CST

- 背景：2026-11-28 02:12 UTC，leader 1 同一代币上的 intent 87（attempt 66）和 intent 88（attempt 67）各下了一笔 FAK 买单，均以吃单方成交，价格 0.38。几秒后引擎因 EXEC-29 熔断停机，两笔都没有收到交易所终态。
  - 14:54:29 CST 重启后，引擎给 attempt 66 开了 case 3（`unknown_submission`），并隔离了该代币。上一条记录写的“未结事项 0”核验时间早于这个事项，不准确。
  - attempt 67 的用户频道成员是 72.807693 份，状态未确认，此后一直没有被轮询，账本里是 0；intent 88 的 50.72 份预留也一直占着。
- 只读诊断：`persistent_control dump-trades 66`、`dump-trades 67` 显示，两个精确订单在认证成交历史中各有 1 笔 Confirmed 吃单。
  - 66：13.846154 份 @0.38，账本已按 5.25 USDC 入账。
  - 67：72.807693 份 @0.38。
  - 先在服务器临时目录的账本副本上预演 `resolve-isolated-fak`：66 通过；67 因为没有隔离事项被拒绝。预演结束后已删除副本。
- 按用户要求先处理 66：
  - 01:33:03 停止引擎，退出码 0，fuse 不变。
  - 备份 `deploy/backup-db.sh pre-resolve-fak66` → `backups/polycopy-33d0-fresh-20261128T173310Z-pre-resolve-fak66.sqlite`（schema 48、0600）。
  - `persistent_control resolve-isolated-fak 66` 预演通过后加 `--apply`：attempt 66 变为 `finalized`，intent 87 变为 `completed`，预留释放，case 3 关闭。持仓批次仍为 40.849094 份。
  - 01:34:06 启动。引擎轮询到 attempt 67 后，按设计开 case 4 并再次隔离该代币。
- 按用户要求再处理 67：
  - 01:36:40 停止引擎，退出码 0。
  - 备份 `deploy/backup-db.sh pre-resolve-fak67` → `backups/polycopy-33d0-fresh-20261128T173646Z-pre-resolve-fak67.sqlite`（schema 48、0600）。
  - `resolve-isolated-fak 67` 预演通过后加 `--apply`：认证历史 1 笔，与用户频道成员一致。attempt 67 变为 `finalized`，执行状态 `closed`/`confirmed` 72.807693 份；intent 88 变为 `completed`，预留清零；case 4 关闭。
  - 本金约 27.667 USDC，签名预算 27.38，差额在 EXEC-29 的按分舍入容差内。
- 核对：该代币 leader 1 持仓批次为 113.656787 份（27.00294 + 13.846154 + 72.807693）；未结事项 0，非终态意图 0。
- 01:37:26 启动 PID 168702：`running-allowed`，三条 WS 连接正常，现金缓存确认了 1 笔待定支出，引擎及通知 active，重启 0。两次停机合计约 2 分钟。
- 未改动版本、配置、迁移或 SDK。

## 阿里云菲律宾部署 `b8801bf`（新仓库快照，代码同旧 main `965b197`）— 2026-11-29 00:54 CST（补记）

- 本次部署在执行时没有写入仓库，以下内容按 2026-11-29 01:23 CST 在服务器上的只读核对补记。
- `current` 指向 `/opt/polycopy-engine/releases/b8801bf8c0ee68294c588ce4682aca481e77a110`，即新仓库 `endriskolas96/polycopy-engine` 的 Initial commit。它与旧仓库 main `965b197`（PR #116 architecture-governance）的差别只有一个 `.gitleaks.toml`。
  - 相对 `8c6d727` 主要是架构治理重构，以及 rustfmt 和依赖环检查门禁；没有新增迁移。
  - 服务器上已没有 `previous` 链接；`8c6d727` 的发布目录仍保留。
- 备份：`backups/polycopy-33d0-fresh-20261128T165309Z-pre-b8801bf.sqlite`；配置归档在 `backups/deploy-b8801bf-config-20261128T165315Z/`。
- 00:54:25 旧进程收到 SIGTERM 后正常排空退出。新进程 PID 165679 以暂停状态启动，启动日志打印 `copy_persistent build commit b8801bf…`；随后恢复为 `running-allowed`，重启 0，部署后没有 warn/error 日志。

## 8.220.180.39 结案 case 1：补记 intent 86 后备 GTD 的已确认成交 — 2026-11-28 14:54 CST

- 按用户要求补记。attempt 65（intent 86 的后备 GTD，限价 0.32，27.01 份，2026-11-28 02:15:26 UTC 到期）在 02:12:12 UTC 以挂单方成交 3 笔（4.65 + 15 + 7.35294 份），成交后 3 秒引擎因 EXEC-29 熔断停机，用户频道只收到成员的 matched/mined 状态、没有 confirmed；到期后无交易所终态，部署 `8c6d727` 后引擎开 `unknown_submission`（case 1）并隔离该代币。认证成交历史中三笔均为 Confirmed。
- 备份：`deploy/backup-db.sh case1-attempt65` → `backups/polycopy-33d0-fresh-20261128T065344Z-case1-attempt65.sqlite`（完整性 ok、schema 48）。
- 14:53:49 停止引擎（OPS-05 优雅排空，退出码 0）。`persistent_control mark-attempt-gtd-uncertain 65`（尝试转 `uncertain`，同事务开 case 2 `strict_query_failure`），随后 `persistent_control reconcile-fill 65`：按精确订单哈希从认证成交历史恢复 27.00294 份、maker 本金 8.640941 USDC，原子入账并以操作员结论关闭 case 1、case 2。
- 核对：attempt 65 `finalized`，`filled_qty`／`accounted_filled_qty` 均为 27.00294；intent 86 `partially_filled`；该代币 leader 1 持仓批次 40.849094 份（27.00294 + intent 87 的 13.846154）；attempt 65 的滚动预算占用改为实际 8.640941。未结事项 0。
- 14:54 启动 PID 154410：`running-allowed`，三条 WS 连接正常，引擎及通知 active、重启 0。intent 87、88 仍为 `accepted`，等待 FAK 终态。

## 阿里云菲律宾部署 `8c6d727`（EXEC-29 吃单价按分舍入不再误熔断；EXEC-02 删除 canary）— 2026-11-28 14:27 CST

- 熔断：2026-11-28 10:12:15 CST 引擎按熔断退出（21），`paused` 原因 `confirmed principal exceeds signed budget`。intent 87（leader 1，FAK BUY，预算 5.25 USDC，限价 0.56）确认成交 13.846154 份，用户频道与 `/data/trades` 上报价 0.38，逐成员还原 5.261538 超出 EXEC-19 容差；公开成交记录有效价 0.3791666625，实付正好 5.25。交易中断约 4 小时 15 分。
- 按用户要求合并 PR #112（记录）、#113（EXEC-02 删除 canary，产物 9 个程序，发布构建改为核对 `copy_persistent` 内嵌提交号）与 #114（EXEC-29），部署 main `8c6d727e7c7f311259f24dad8c4a7654f8061cba`。无迁移、依赖或 SDK 改动，下单关键路径无新增网络调用。本地全功能测试 1143 项通过；CI 三项均通过；本地构建 9 个程序，SHA256、提交号、上传复核与 `lock_probe` 通过。
- 备份：`deploy/backup-db.sh pre-8c6d727` → `backups/polycopy-33d0-fresh-20261128T062613Z-pre-8c6d727.sqlite`（完整性 ok、schema 48、0600）；配置归档 `backups/deploy-8c6d727-config-20261128T062618Z/`（含 `SHA256SUMS`）。`persistent-public.env`、`trading-config.json` 的 SHA256 与上次一致（`646a541a…`、`afa7fc4e…`）。
- 引擎已停止且熔断，持引擎锁切换 `current=8c6d727`、`previous=04eeb7a`。14:26:18 以暂停状态启动 PID 153471，启动日志打印 `copy_persistent build commit 8c6d727…`，现金缓存预热等待恢复。14:26:58 前后显式恢复：`running-allowed`，重启 0。
- 核对：intent 87 由用户频道成员入账 13.846154 份、本金 5.25（手续费 0.0326），未再熔断；其尝试保持 `accepted` 等待 FAK 终态。intent 88（尝试 67）已提交、无成交，等待终态。
- 遗留（已于 14:54 结案，见上条）：intent 86 的后备 GTD（尝试 65）过期后无交易所终态，引擎按设计开 `unknown_submission` 事项（case 1）并只隔离该代币。只读 `dump-trades 65` 显示 02:12:12 UTC 有 3 笔已确认挂单成交（4.65 + 15 + 7.35294 = 27.00294 份，价 0.32，约 8.64 USDC），账本尚未入账；结案需按恢复流程另行授权。
- 本地标签 `prod-20261128-8c6d727`。

## 8.220.180.39 Address-01ced8 取消首单过滤与单市场一次入场限制 — 2026-11-27 21:15 CST

- 按用户要求修改 leader 2 `address-01ced8` 的策略两项：`min_first_buy_notional_usdc` `1000` → 未设置（不再只跟该 Leader 在代币上的首笔 ≥1000 USDC 买入），`allow_repeated_market_direction` `false` → `true`（同一市场同一方向可连续跟单，不再受一次入场名额限制）。其余限额不变：单笔 10 USDC、20 份、比例 0.1、Leader 滚动预算 50 USDC / 10 分钟、只挂 maker 单（`post_only_gtd_v1`）。leader 1 未改动。
- 经运维面板配置页修改（面板按数据库当前配置生成待编辑文件，在数据库副本上试运行，改动列表仅上述两项）。面板提示服务器上的旧 `trading-config.json` 不能按统一格式解析，因此以数据库实际配置为起点并重新写入该文件。
- 备份：配置 `/etc/polycopy-engine/archive/20261127-211508/`（`trading-config.before.json`、旧文件、`persistent-public.env`、`CHANGES.txt`）；数据库 `backups/polycopy-20261127-211508.sqlite`。
- 21:15:08 面板停止交易服务：OPS-05 首次在生产生效，SIGTERM 后关闭准入、无在途工作，退出码 0。`copy_config_apply` 仅更新 leader 2（`policy_changed=true`），复查数据库、公开配置文件、运行参数三处一致。21:15:30 启动 PID 133683，`running-allowed`，三条 WS 连接正常、重启 0；交易中断约 22 秒。
- 核对：数据库 `leader_policy` 中 leader 2 `allow_repeated_market_direction=1`、`min_first_buy_notional_usdc` 为空。`persistent-public.env` SHA256 不变（`646a541a…`）；`trading-config.json` 新 SHA256 `afa7fc4e…`。

## 阿里云菲律宾部署 `04eeb7a`（OPS-05 SIGTERM 优雅排空、EXEC-27、EXEC-28；OPS-08 needrestart 不重启引擎）— 2026-11-27 21:08 CST

- 按用户要求部署 main `04eeb7a2ae955f01a1ee6ebb0edba40295429767`。相对 `5771fe4` 的行为变更：PR #89（OPS-05，`systemctl stop` 先关闭准入、在途工作 30 秒期限内完成后退出 0）、PR #92（EXEC-27，后备 GTD 写入前复核过期时原子取消并释放预留）、PR #90（EXEC-28，终态复查不跨网络持有意图锁）、PR #91（OPS-06，运维面板退出码 25 说明、上传脚本校验 `origin/main`）、PR #105（OPS-07，退役 4 个程序，产物由 13 个减为 10 个）、PR #99（TEST-03，运维面板每次试运行使用独立的数据库副本路径）。其余为拆分大文件与长函数的纯结构重构（PR #101–#104、#107–#111）。
- 无迁移、依赖或 SDK 改动（相对 `5771fe4`：`migrations/`、`Cargo.lock`、`vendor/` 无差异），下单关键路径无新增网络调用。服务器上已安装的 `polycopy-engine-persistent.service` 与 main 逐字节一致（已含 `TimeoutStopSec=60s`，systemd 已加载为 1min），未重装单元；通知程序未变更，未重启通知服务。
- 验证：合并后 main 本地全功能测试 1170 项通过、严格 Clippy 通过；各 PR 的 CI 三项均通过。本地构建 Linux 10 个程序，SHA256、上传复核与 `lock_probe` 通过。
- 部署前核对：`current=5771fe4`，PID 89760 `running-allowed`。21:04:57 行政暂停（`deploy 04eeb7a`），引擎按熔断退出（21）；账本只读核对：无非终态意图、无在途尝试、未结事项 0，schema 48。
- 备份：`deploy/backup-db.sh pre-04eeb7a` → `backups/polycopy-33d0-fresh-20261127T130520Z-pre-04eeb7a.sqlite`（完整性 ok、schema 48、0600）；配置及单元归档 `backups/deploy-04eeb7a-config-20261127T130539Z/`（`etc-polycopy-engine.tar` 与 `polycopy-engine-persistent.service`，含 `SHA256SUMS`，校验通过）。
- 复核产物校验和后持引擎锁（`flock` 账本 `.lock`）切换 `current=04eeb7a`、`previous=5771fe4`。21:07:00 以暂停状态启动 PID 132524，可执行文件路径核对为新版本；现金缓存由新进程会话刷新、无失败记录，schema 48，未结事项 0，`persistent-public.env` 与 `trading-config.json` 的 SHA256 与部署前一致。21:07:44 显式恢复：`running-allowed`，WS 连接正常，引擎及通知 active、重启 0。交易中断约 2 分 47 秒。
- OPS-08：按用户要求安装 `/etc/needrestart/conf.d/50-polycopy-engine.conf`（仓库 `deploy/needrestart/50-polycopy-engine.conf`），`polycopy-engine-persistent*` 不再被 needrestart 自动重启；`perl -c` 通过，解析后 `override_rc` 对引擎单元为 0。通知服务仍可自动重启。
- 本地标签 `prod-20261127-04eeb7a`。

## 8.220.180.39 清理退役 systemd 单元；自动安全更新重启引擎 — 2026-11-27 12:52 CST

- 按用户要求清理 OPS-07 退役程序在服务器上残留的单元：`polycopy-engine-copy.service`、`polycopy-engine-ghost.service`（均 static、inactive）与 `polycopy-engine-ghost.timer`（disabled、inactive），均不在任何 `.wants` 目录。先备份到 `/etc/polycopy-engine/archive/20261127T045205Z-ops07-retired-units/`（含 `SHA256SUMS`，校验通过），逐个确认 inactive 后删除并 `daemon-reload`；三者现为 `not-found`。引擎 PID 89760、重启计数 1 在清理前后不变，引擎及通知 active，`persistent_control status`：`running-allowed`。未改动配置、凭证、账本或发布版本（仍为 `5771fe4`）。
- 核对时发现部署后引擎重启过一次（只读诊断）：06:18 unattended-upgrades 升级 openssh、bind9、python3 等安全包，needrestart 于 06:19:28 以 `systemctl` 正常停止并重启引擎（`Deactivated successfully`，非崩溃）；同时 systemd-networkd/resolved 也在重启，新进程启动时连不上交易所，按 OPS-04 以退出码 25 退出，30 秒后 06:19:59 自动重启为 PID 89760 并恢复运行。当前版本尚未包含 OPS-05（SIGTERM 优雅排空），此类自动重启会直接终止进程、在途提交靠启动恢复处理。是否将引擎排除出 needrestart 自动重启另待决定。

## 阿里云菲律宾部署 `5771fe4`（PERF-09 调度扫描不随历史增长；PERF-10 冷代币元数据一次预热）— 2026-11-27 02:11 CST

- 按用户要求部署 main `5771fe4f039b0038b4bb51dae9cc3cef171573f4`，包含 PR #96（PERF-09，提交与 PR 标题误标 PERF-04）与 PR #97（PERF-10）：
  - PERF-09：调度候选分批读取；可执行意图与依赖探测从未完成意图和在途尝试出发，不再扫描账户历史。合成 20 万历史意图时两条查询由约 0.12 s / 1.6 s 降至约 1 ms / 2 ms。
  - PERF-10：执行路径的元数据预热带上 Leader 事件的 `condition_id`，冷代币用一次 `/clob-markets` 代替原先含两次串行往返的逐项查询。
- 无迁移、依赖或 SDK 改动（相对 `1ad8f4c`：`migrations/`、`Cargo.lock`、`vendor/` 无差异），下单关键路径无新增网络调用。
- 验证：两个 PR 的 CI 三项均通过；`5771fe4` 与 PR #97 头 `1d4a313` 代码树相同。本地全功能测试 1195 项通过、严格 Clippy 通过。从干净 worktree 本地构建 Linux 13 个程序（glibc 下限 2.35），SHA256、上传复核与 `lock_probe` 通过。
- 部署前核对：`current=1ad8f4c`，账本 `polycopy-33d0-fresh.sqlite`、schema 48；无未完成意图、无在途尝试、未结事项 0。2026-11-26 18:09:58 UTC 行政暂停，引擎按熔断退出（21）。
- 备份：`deploy/backup-db.sh pre-5771fe4` → `backups/polycopy-33d0-fresh-20261126T181010Z-pre-5771fe4.sqlite`（完整性 ok、schema 48、0600）；配置归档 `backups/perf10-config-20261126T181010Z/`（含 SHA256）。
- 核对产物校验和后持引擎锁切换 `current=5771fe4`、`previous=1ad8f4c`。02:10:46 以暂停状态启动 PID 30231，可执行文件路径核对为新版本；现金缓存由新进程刷新（约 1.6 秒内，无失败记录），schema 48，未结事项 0，`persistent-public.env` 与 `trading-config.json` 的 SHA256 与部署前一致。02:11:17 显式恢复：`running-allowed`，三条 WS 连接正常，引擎及通知 active、重启 0。通知程序未变更，未重启通知服务。
- 本地标签 `prod-20261127-5771fe4`。冷代币首单的 `metadata_market_info` 耗时与 `sizing` p95（部署前 435 ms）待自然样本验证。
- 另记：生产账本已在 2026-11-26 02:14 CST 左右切换为 `polycopy-33d0-fresh.sqlite`（按文件时间），此前未记录在本仓库；`1ad8f4c` 记录中的 `exec26-20261125T132000Z/` 备份目录在服务器上已不存在。

## 阿里云菲律宾部署 `1ad8f4c`（EXEC-26 撤单后 5 秒判零、后备 GTD 按新鲜卖一价；NOTIFY-01 通知修正）— 2026-11-25 21:21 CST

- 按用户要求合并 PR #94（main `1ad8f4c`，已包含 PR #93 的全部提交）：
  - EXEC-26：DELAYED FAK 收到不带累计量的认证撤单、且没有任何成交迹象时，撤单入库 5 秒后即按完整认证历史判零，不再等提交满 30 分钟。
  - 后备 BUY GTD 改为按 2 秒内的卖一价减一个 tick 定价，不高于原 FAK 限价；读不到盘口或卖方一侧为空时不挂单。
  - NOTIFY-01：提交即成交的 FAK 不再发“等待确认”卡；卖出成交卡显示实际收入；FAK 转 GTD 的卡片单独标明。
- 无迁移、依赖或 SDK 改动，下单关键路径无新增网络调用。
- 验证：PR #94 头 `e355a1b`（与 `1ad8f4c` 代码树相同）CI 三项通过。PR #93 头 `f154269` 的 CI 首次运行中，`rest_ws_execution` 的一项定时测试在 15 秒上限内超时；该测试与本次改动无关，本地 3 次分别 4–6 秒通过，已重新运行。本地 Linux 构建 13 个程序、SHA256 校验、上传复核与 `lock_probe` 通过。
- 部署前核对：`current=d2c0718`；无未完成意图、无在途尝试、未结事项 0。21:19:53 行政暂停，引擎按熔断退出（21）。
- 备份 `/var/lib/polycopy-engine/exec26-20261125T132000Z/`：`before-switch.sqlite` 完整性 ok、schema 48、409 个尝试；另有配置、旧通知脚本及通知游标，均附 SHA256。
- 持引擎锁切换 `current=1ad8f4c`、`previous=d2c0718`。21:20:25 以暂停状态启动 PID 3519286，可执行文件路径核对为新版本，schema 48；现金缓存 `$868.73` 由新进程刷新且时效 2 秒内（最近一次失败记录为部署前约 6 小时）。配置指纹与部署前一致。21:21 显式恢复：`running-allowed`，重启 0，各 WS 连接正常；暂停前提交的 leader-new GTD（intent 1080）由新进程正常结算。
- 21:22 通知服务改用 main 的 `tools/notify/notify.py`（SHA256 `af51ab891c6a6f49bb564a4f0d51d19053ba1d8e4d9c44e6110ec54909748929`，0644），只重启通知服务：active、重启 0，游标 1081。
- 9807 仍停用，33d0 尚无 DELAYED 样本；撤单后 5 秒判零与新鲜卖一价后备 GTD 的实盘表现待自然样本验证。

## 阿里云菲律宾新增 FAK 跟随对象 `authentic-ski-33d0`（50% 比例 / `fak_first_v1`）— 2026-11-24 11:54 CST

- 按用户明确授权，在 8.220.180.39 现役账本新增跟随对象 `authentic-ski-33d0`（显示名 `Authentic-Ski-FAK`，`leader_id=4`，公开地址 `0x9cbb…33d0`，5 分钟 BTC/ETH 短周期为主；90 天公开历史 1,551 场已结算首笔 ROI `+8.76%`、单笔中位数 `$20.68`）。二进制版本仍为 `d2c0718`、schema 48，无代码/迁移/SDK 改动。
- 策略配置：`execution_strategy=fak_first_v1`、`size_ratio=0.5`（按 50% 比例跟买与跟卖）、`maker_only=false`（启用真实市场 tick）、`gtd_duration_seconds=140`（零成交后备挂单）、`max_order_notional=50`、`price_tolerance_abs=0.02`、`allow_repeated_market_direction=true`、`max_signal_age_seconds=5`、`decision_window_seconds=5`、单 Leader 滚动预算 `300 USDC / 600 秒`。原有 `leader-new`（`id=1`）、停用的 `lonnie-hawkinss-9807`（`id=2`）、`kch-temp`（`id=3`）与账户限额均不变；`POLYCOPY_PERSISTENT_ALLOWED_LEADER_IDS` 由 `1,3` 同步为 `1,3,4`。
- 预演与备份：在隔离临时库副本上完成 `copy_config_apply` 与 `reconfigure` 预演通过；变更前核验在途意图 0、未终结尝试 0、未结事项 0、熔断 0。归档原配置至 `/etc/polycopy-engine/archive/20261124-115411-add-authentic-ski-33d0/`，暂停引擎自然退出后备份 `/var/lib/polycopy-engine/backups/polycopy-leader-new-20261112T180504Z-20261124T035411Z-pre-add-authentic-ski-33d0.sqlite`（`integrity_check=ok`）。
- 应用与核验：持引擎锁执行 `copy_config_apply`（`account 1` 与 `leader 1/2/3 Unchanged`，`leader 4 Created`）及 `persistent_control reconfigure`（`allowed_leaders=1,3,4`）；指纹 `trading-config.json` `a842e65e…` → `7fc249fc…`，`persistent-public.env` `2c92811e…` → `ef3e8783…`。暂停态启动 PID 3274544，确认现金缓存新鲜刷新（`$889.42`）后显式 `resume`：`running-allowed`，引擎与通知服务均 active、重启 0，未结事项 0，熔断 0。新自然 FAK / DELAYED / GTD 续接样本待观察；服务器当前状态见 `@docs/OPERATIONS.md` — “服务器与命令目标”。


## 阿里云菲律宾 `leader-new` 首笔阈值调整为 1000 USDC — 2026-11-24 02:19 CST

- 按用户明确授权，仅将 8.220.180.39 现役账本中 `leader-new`（`leader_id=1`）的 `min_first_buy_notional_usdc` 由 `2000` 调整为 `1000`；其余策略字段、`lonnie-hawkinss-9807`（`id=2` 停用）、`kch-temp`（`id=3` 启用）、账户/运行参数、`persistent-public.env`、二进制版本（`d2c0718`）与 schema 48 均保持不变。
- 预演与备份：在隔离临时库副本上完成 `copy_config_apply` 试运行通过；变更前核验在途意图 0、未终结尝试 0、未结事项 0、熔断 0。归档原配置至 `/etc/polycopy-engine/archive/20261124-021847-leader-new-first-buy-1000/`，暂停引擎自然退出后备份 `/var/lib/polycopy-engine/backups/polycopy-leader-new-20261112T180504Z-20261123T181847Z-pre-first-buy-1000.sqlite`（`integrity_check=ok`）。
- 应用与核验：持引擎锁执行 `copy_config_apply`（`account 1 Unchanged`、`leader 1 Updated policy_changed=true`、`leader 2/3 Unchanged`）；指纹 `trading-config.json` `5f738006…` → `a842e65e…`，`persistent-public.env` 不变（`2c92811e…`）。暂停态启动 PID 3204896，核验现金缓存新鲜刷新（`$936.42`）后显式 `resume`：`running-allowed`，引擎与通知服务均 active、重启 0，未结事项 0，熔断 0。服务器当前状态见 `@docs/OPERATIONS.md` — “服务器与命令目标”。


## 阿里云菲律宾新增跟随 Leader `kch-temp`（固定 $50 / 首笔 ≥$5000）— 2026-11-24 02:01 CST

- 按用户明确授权，在 8.220.180.39 现役账本 `polycopy-leader-new-20261112T180504Z.sqlite`（版本仍为 `d2c0718`、schema 48，无二进制/迁移/SDK 改动）新增跟随对象 `kch-temp`（显示名 `Kch-Temp`，`leader_id=3`，公开地址 `0x9243…658e`）。
- 策略配置：继承账户 `post_only_gtd_v1`、`min_first_buy_notional_usdc=5000`、`buy_notional_tiers` 单档固定 `50` USDC、`max_order_notional=50`、`price_tolerance_abs=0.01`、`gtd_duration_seconds=1800`、`max_signal_age_seconds=5`、`decision_window_seconds=5`、单 Leader 滚动预算 `500 USDC / 600 秒`。原有 `leader-new`（`id=1`）、已停用的 `lonnie-hawkinss-9807`（`id=2`）及账户/运行限额保持不变；`POLYCOPY_PERSISTENT_ALLOWED_LEADER_IDS` 由 `1` 同步为 `1,3`。
- 预演与备份：变更前在隔离临时库副本上完成 `copy_config_apply` 与 `persistent_control reconfigure` 试运行通过；变更前核验在途意图 0、未终结尝试 0、未结事项 0、熔断 0。归档原配置至 `/etc/polycopy-engine/archive/20261124-020102-add-kch-temp/`，暂停引擎自然退出后备份 `/var/lib/polycopy-engine/backups/polycopy-leader-new-20261112T180504Z-20261123T180102Z-pre-add-kch-temp.sqlite`（`integrity_check=ok`）。
- 应用与核验：持引擎锁执行 `copy_config_apply`（`account 1 Unchanged`，`leader 1/2 Unchanged`，`leader 3 Created`）与 `persistent_control reconfigure`（`allowed_leaders=1,3`）；配置指纹更新为 `trading-config.json` `5f738006…`（原 `7be121b5…`）、`persistent-public.env` `2c92811e…`（原 `bee141f2…`），文件属主与权限不变。暂停状态启动 PID 3202565，确认现金缓存刷新至最新（`$936.42`）后于 02:01 CST 显式 `resume`：`running-allowed`，引擎与通知服务均 active、重启 0，Activity WS 三路已连接收包，未结事项 0，熔断 0。新 Leader 实盘自然信号待观察；服务器当前状态见 `@docs/OPERATIONS.md` — “服务器与命令目标”。

## 8.220.180.39 停用 9807 — 2026-11-21 03:24 CST

- 用户看过收益分析后要求停用：11-12 以来 9807 跟单 49 个市场、买入 486 USDC、亏 34.9（−7.2%），成交价与 Leader 几乎一致（中位差 0），只成交 97/348 条 BUY 和 49/337 条 SELL 信号。
- 跟单前无在途意图、未结事项 0。经 `ops_panel` 编辑流程只改 `lonnie-hawkinss-9807.enabled=false`，预演通过；面板备份 `/etc/polycopy-engine/archive/20261121-032422/` 与 `backups/polycopy-20261121-032422.sqlite`，`copy_config_apply`、env 重新生成（`ALLOWED_LEADER_IDS=1`）、`reconfigure` 后三处复查一致。
- 03:24:42 重启 PID 2694928（`d2c0718`）：`running-allowed`，重启 0，未结事项 0，无告警。9807 的策略字段与 53 个虚拟持仓批次保留（均在已结算市场，钱包无对应持仓），停用后不再跟其买卖。


## 阿里云菲律宾部署 `d2c0718`（EXEC-25 DELAYED FAK 按认证历史判零）— 2026-11-21 01:35 CST

- 按用户要求合并 PR #87（main `78aa705`）：精确查单不可用且提交满 30 分钟时，完整、不过滤的认证成交历史中没有任何一笔以该订单哈希为吃单或挂单方，即为零成交；复制层仍在用户通道已有成交成员时拒绝。历史中有确认成交而查不到精确订单的仍隔离，走人工路径。不读链上，无迁移、依赖或 SDK 改动，下单关键路径无新增网络调用。PR #87 CI 三项通过。
- 生产已有 PR #85 的迁移 48，故部署 `d2c0718` = `78aa705` 合并 PR #85 分支 `409eb31`（相对 `1438d4c` 只多文档，迁移 48 不变）。该合并提交完整串行测试 1191 通过、严格 Clippy 通过；未经远端 CI，未进入 main。本地 Linux 构建、上传复核与 `lock_probe` 通过。
- 部署前无在途意图、未结事项 0。01:35 行政暂停，引擎按熔断退出（21）；备份 `/var/lib/polycopy-engine/exec25-20261120T173529Z/before-switch.sqlite`（完整性 ok）。核对 `current=6456148` 后持引擎锁切换 `current=d2c0718`、`previous=6456148`。
- 01:35:41 暂停状态启动 PID 2679498，schema 48，现金缓存新鲜后显式恢复：`running-allowed`，重启 0，通知 active，未结事项 0，无告警日志。新自然 DELAYED FAK 样本待观察。

## 阿里云菲律宾部署 `6456148`（EXEC-24 迟到零成交不续接；隔离 FAK 批量结案）— 2026-11-21 00:24 CST

- 背景：`3d181e4` 部署后 9807 每笔 DELAYED FAK 都收到缺少累计成交量的 CANCELLATION，45 分钟后逐个隔离代币。2026-11-19 10:10 CST 暂停预演 36 笔 `resolve-isolated-fak`，全部为零成交（认证成交历史无该订单哈希），未写入即恢复；备份 `/var/lib/polycopy-engine/isolated-fak-20261119T021026Z/`。
- 2026-11-20 18:40 CST 另一会话已部署 `1438d4c`（`3d181e4` + PR #85 未合并分支，迁移 48 `user order cancellations`），本记录此前未包含该次部署。
- 2026-11-20 23:36 CST 按用户批准暂停并备份（`/var/lib/polycopy-engine/isolated-fak-apply-20261120T153633Z/before-apply.sqlite`，完整性 ok），预演 53 个未结隔离事项全部零成交，随后 `--apply` 全部结案（未结事项 0）。发现每笔都记录了尚无 `gtd_expires_at` 的续接，`deadline_open` 视为永不过期，恢复会补下 140 秒 GTD，故保持暂停。
- 修复 PR #86（main `88123d1`）：续接只能在最近 FAK 提交后的 Leader GTD 时长内开始（快照 `gtd_duration_seconds`，缺省 200 秒）。两项回归测试先红后绿，完整串行测试 1188 通过，CI 通过。
- 部署失误：未先核对 `current`，把 `current` 切到不含迁移 48 的 `88123d1`；00:05:50 启动在迁移校验处拒绝（退出 22），未写库。随后构建 `6456148`（`88123d1` 合并 PR #85 分支，迁移 48 文件与生产一致），完整串行测试 1189 通过、严格 Clippy 通过；该合并提交未经远端 CI，也未进入 main。本地 Linux 构建、上传复核与 `lock_probe` 通过。
- 持引擎锁切换 `current=6456148`、`previous=1438d4c`；00:24:08 暂停状态启动 PID 2670376，schema 48，现金缓存新鲜后显式恢复。53 笔意图均以 `decision deadline expired` 取消并释放预留，未产生任何 GTD 尝试；未结事项 0，引擎与通知 active、重启 0。缺少累计量的取消回报仍会导致隔离，根因待修。

## 阿里云菲律宾部署 1438d4c（撤单原文）— 2026-11-20 18:43 CST

从实际运行版本 `3d181e4` 切换至 `1438d4c`，迁移 0048 仅新增撤单诊断表。1187 项 Rust 测试通过、1 项忽略，严格 Clippy、文档检查和发布提交的 CI 三项通过。13 个 Linux 程序已逐一校验。

18:43:38 已恢复跟单，引擎 PID 2627478，认证用户通道已重新连接，两个 Leader 补查已推进，现金缓存已预热，全局熔断 0。两个 Leader 和地址、策略、调度与账户配置指纹一致。53 个既有隔离事项保留，核验时新表 0 条。在线备份位于服务器 backups 目录，配置、停机备份和切换核验见 `/var/lib/polycopy-engine/raw-cancel-20261120T104324Z/`。服务停止后 systemd 的 reset-failed 未找到已卸载单元，随后直接启动成功。

## 阿里云菲律宾部署 `3d181e4`（CONFIG-08 leader-new 只跟大额首笔、每单 100 份）— 2026-11-19 02:22 CST

- 按用户要求合并 PR #82 并部署 main `3d181e4c04b66030b841c3230f36fbc2cb1ca604`；相对生产 `6d3d767` 只多 CONFIG-08：迁移 0047 为 `leader_policy` 增加可空 `min_first_buy_notional_usdc` 及 `leader_events(leader_id, token_id, side)` 索引，规划时只让该 Leader 在代币上的首笔 BUY 且金额达标的信号进入定量；SELL 不变，被过滤的 BUY 不占入场名额。无依赖/SDK 改动；规划阶段新增一次本地 SQLite 查询，无新增网络调用。
- 验证：合并 main 后本地完整串行 Rust 测试 1186 通过、0 失败，严格 Clippy 与文档检查通过；PR #82 CI 三项通过。本地 Linux 构建、13 个程序 SHA256、上传复核与 `lock_probe` 通过。
- 暂停前复查发现 9807 有 4 笔 18:15 UTC 提交的 DELAYED FAK BUY（intent 654–657，attempt 199–202）及 1 条待定 SELL；暂停已发出，未改动这些行，由新进程按原恢复路径继续。02:17:41 行政暂停，引擎按熔断退出（21）；备份 `/var/lib/polycopy-engine/config08-20261118T181828Z/`（`before-switch.sqlite` 完整性 ok、配置归档与 SHA256）后持引擎锁切换 `current=3d181e4`、`previous=6d3d767`。
- 用未改动的配置运行 `copy_config_apply` 应用迁移 0047（schema 47，结果 unchanged）；随后经 `ops_panel` 编辑流程（预演通过，面板另行备份 `/etc/polycopy-engine/archive/20261119-022014/` 与 `backups/polycopy-20261119-022014.sqlite`）只改：leader-new 首笔阈值 2000、每单 100 份、单笔 100 USDC、滚动 1000 USDC/600 秒；账户单笔 100 USDC、24 小时预算 3000 USDC。面板重新生成 env、`reconfigure` 并三处复查一致；9807 与账户其他配置未变。
- 02:20:52 以暂停状态启动 PID 2332023（`3d181e4` 产物），现金缓存刷新正常后 02:22 显式恢复：`running-allowed`，重启 0，通知 active，未结事项 0。9807 SELL 658/659 在暂停前已因同代币前序 DELAYED BUY 排队超时取消，660/661 为停机期间的信号、按时效拒绝；4 笔 DELAYED BUY 仍待交易所终态。leader-new 首笔过滤的实盘样本待观察；服务器当前状态见 `@docs/OPERATIONS.md` — “服务器与命令目标”。

## 阿里云菲律宾部署 6d3d767（FAK 续接与重复 SELL 恢复）— 2026-11-18 17:00 CST

- 恢复 SSH：本机 Clash Verge TUN 将 SSH 经美国代理转发，连接在服务端版本交换前关闭；对照添加目标 `8.220.180.39/32` 的 DIRECT 规则后成功认证。规则保存在当前订阅的独立 prepend 文件，重新激活后在运行规则中核验；未修改服务器 sshd、认证或其他目的地址的路由。原代理配置本地备份保留。
- 实际生产基线为 `42add416dfbe1749a4c3a5d2556010656315c61d`，保留其本金精度、逐意图错误隔离、代币隔离、开赛期限截断和递减复查；在 `codex/deploy-fak-deadline` 整合 `353c115` 的修复后发布 `6d3d767df87f15250702c9bfbd297754f8ace70c`。未合并 main，未声称远端 CI 通过。
- 有效 FAK 认证终态在本地直接复用原回执/续接事务，不占 HTTP 查询许可；取消回报缺少累计量时不视为零。3 秒只约束首次提交，明确零成交后按 Leader 原期限续接 GTD；9807 为 140 秒，BUY/SELL 都保持原限价和数量/本金约束。首次下单不新增网络调用，SELL 后备单前重新严格查询可卖量。移除 `dump-trades` 隐式链上扫描，FAK 自动恢复继续仅使用交易所证据。
- 停机实际原因是 2026-11-18 05:42 CST 的重复 SELL：intent 559／attempt 184 预留 10.20 份，intent 560 的无可卖余量被误判为 `balance_drift`（case 11）。增加正常拒绝与事务化 `resolve-reserved-sell`，仅在同 Leader/token 的前一已提交订单足额预留时关闭未下单的重复信号；不重放该信号，不改前单或持仓。
- 认证 REST 历史证实旧 SELL 184 在 2026-11-18 05:42:13 CST 已以 0.972 卖出 10.20 份，停机时 WS 只留下 MATCHED。现有 `resolve-isolated-fak` 允许完整认证 CONFIRMED 历史与持久化 WS 成员逐笔一致后补足确认；已失败、冲突、身份/数量不一致仍拒绝。先预演再应用：184 结算入账 10.20 份，余量 0.004041，恰好一条 settlement 事件，无重下单；case 11 和相应隔离事项均关闭。
- 验证：完整 `cargo test --all-features --locked -- --test-threads=1`，1183 项通过、0 失败、1 项原有性能测试忽略；全目标严格 Clippy、文档检查及 11 项文档工具测试通过。并行运行中未改动的规划积压测试超出 4 秒，完整串行重跑通过；未放宽该测试。全仓格式检查仍存在差异。Linux x86-64/glibc 2.35 本地构建 13 个程序并逐个 SHA256 核验，上传后校验及 `lock_probe` 加载检查通过。无迁移、依赖或 SDK 改动，schema 46 保持。
- 备份及核验：`/var/lib/polycopy-engine/fak-terminal-20261118T082703Z/` 保存原始备份、切换前/恢复前/旧单结算前备份、配置备份及操作证据；SQLite integrity/quick_check 均通过。配置文件与 public env SHA256、两个 Leader 的完整策略与地址、账户/调度、既有意图快照及签名信封前缀核对一致；未修改凭证或恢复旧数据库。
- 17:00:55 CST 最终恢复；17:01:37 CST 引擎 PID 2259882 和飞书服务 active、重启 0，用户回报通道重新连接，现金快照持续刷新，熔断/未关闭事项均为 0。部署后暂无新订单，新自然 FAK→GTD 样本尚未验证；服务器当前状态只维护于 `@docs/OPERATIONS.md` — “服务器与命令目标”。

## 阿里云菲律宾部署 `42add41`（EXEC-21 已结案尝试递减复查）— 2026-11-17 18:20 CST

- 按用户要求合并 PR #80 并部署 main `42add416dfbe1749a4c3a5d2556010656315c61d`；相对 `2c5ae22` 只改 `user_feedback.rs` 的补查排队：每 60 秒的周期扫描对已结案尝试按结案时长递减复查（5 分钟内每次、1 小时内每 5 分钟、6 小时内每 15 分钟、之后每小时），未决尝试、启动/重连/解析错误补查及新回报不变。无迁移、无依赖/SDK 改动、无新增网络调用；schema 46。
- 验证：本地完整 Rust 测试 1174 通过、0 失败，严格 Clippy 与文档检查通过；PR #80 CI 三项通过。本地 Linux 构建、产物 SHA256、上传与 `lock_probe` 通过。
- 部署前无在途意图、非终态尝试或未结事项。18:19 行政暂停，引擎按熔断退出（21）；备份 `…-20261117T102000Z-pre-deploy-42add41.sqlite`（完整性 ok）后持引擎锁切换 `current=42add41`、`previous=2c5ae22`，启动后 18:20 显式恢复。
- 核验：PID 2094248 运行 `42add41` 产物、重启 0；`running-allowed`，未结事项 0，错误日志 0；活动 WS 有数据，REST 游标追到当前，通知服务 active。补查 REST 查询：部署前 10 分钟 288 次；启动缺口补查 18:20 一次 34 次，此后 18:22–18:27 共 3 次。

## 阿里云菲律宾部署 `2c5ae22`（EXEC-20 FAK 终态本金舍入）— 2026-11-17 17:17 CST

- 按用户要求合并 PR #78 并部署 main `2c5ae229aea7466033274f31108ec2b6dff1fc1c`；相对 `3f117e6` 只改 `user_feedback/confirmed.rs`：抽出 `bounded_buy_principal`，直接入账与 WS 撤单终态、`resolve-isolated-fak` 历史结案共用 EXEC-19 本金舍入规则，FAK 终态超出签名预算更多时报错。无迁移、无依赖/SDK 改动、无新增关键路径网络调用；schema 46。
- 验证：本地完整 Rust 测试 1172 通过、0 失败，严格 Clippy 与文档检查通过；回归测试修复前失败、修复后通过；PR #78 CI 三项通过。本地 Linux 构建、产物 SHA256、上传与 `lock_probe` 通过。
- 部署前无在途意图、非终态尝试或未结事项。17:16 行政暂停，引擎按熔断退出（21）；备份 `…-20261117T091637Z-pre-deploy-2c5ae22.sqlite`（完整性 ok）后持引擎锁切换 `current=2c5ae22`、`previous=3f117e6`，启动后显式恢复。
- 核验：PID 2085290 运行 `2c5ae22` 产物、重启 0；`running-allowed`，未结事项 0，错误日志 0；活动 WS 有数据，通知服务 active。attempt 79 现金水位多记的 1 微单位保持不变（方向保守，未手改账本）。

## 阿里云菲律宾部署 `3f117e6`（EXEC-19 熔断修复与改价准入原因）— 2026-11-17 10:41 CST

- 03:15:56 引擎熔断停机（退出码 21）：intent 255（attempt 79，预算 5 USDC 的 FAK BUY）确认成交 0.73 × 6.849316，逐成员还原本金 5.000001 超出签名预算 1 微单位，报 `confirmed principal exceeds signed budget`。只读 `dump-trades 79` 确认精确订单 1 笔吃单 0.73 × 6.849316，与用户通道一致。
- 按用户要求合并 PR #75（EXEC-18 改价准入原因细分）与 PR #76（EXEC-19：超出不超过“确认成员数 × 0.000001 USDC”按签名预算入账，更大超出仍熔断），部署 main `3f117e6d42a5daf73dc10128fb79c0578f9617f2`。无迁移、无依赖/SDK 改动、无新增关键路径网络调用；schema 46。
- 验证：本地完整 Rust 测试通过、严格 Clippy 与文档检查通过；回归测试修复前失败、修复后通过；PR #75（`rest_ws_execution` 一项 15 秒超时，重跑通过）与 #76 CI 通过。本地 Linux 构建、产物 SHA256、上传与 `lock_probe` 通过。
- 引擎已停止；备份 `…-20261117T023956Z-pre-deploy-3f117e6.sqlite`（完整性 ok）后持引擎锁切换 `current=3f117e6`、`previous=696f884`，10:40 启动（暂停预热），经用户批准 10:41 清除熔断并恢复。
- 核验：PID 2036083 运行 `3f117e6` 产物、重启 0；`running-allowed`；attempt 79 入账 6.849316 份，现金水位与待覆盖支出本金均为 5；持仓批次 6.849316。错误日志 0，活动 WS 有数据，通知服务 active。恢复后 intent 255 按 EVIDENCE-02 开出隔离事项 case 10（精确订单查询 404，仅隔离该 token），待 `resolve-isolated-fak` 处理。
- 10:46 按用户要求处理 case 10：行政暂停、引擎退出后备份 `…-20261117T024604Z-pre-resolve-case10-stopped.sqlite`（完整性 ok）；`resolve-isolated-fak 79` 试运行显示认证成交历史 1 笔、6.849316 份，与确认成员一致，`--apply` 终结 attempt 79，intent 255 `completed`、预留归零，case 10 以运维结论关闭。该路径按成交历史还原本金为 5.000001（未套用 EXEC-19 规则），现金水位与待覆盖支出因此多记 1 微单位，方向保守，未手改账本。10:47 启动并撤销本次行政暂停：PID 2037938，`running-allowed`，未结事项 0，错误日志 0。

## 阿里云菲律宾部署 `696f884`（post-only 改价评估日志）— 2026-11-17 02:38 CST

- 按用户要求合并 PR #73 并部署 main `696f884d48270b0746f6f3bb329c0393cd45ce46`；相对原生产 `416ac64` 只新增 EXEC-18 `reprice_eval` 诊断日志：仅在决策截止前，每次评估已挂 post-only 订单记录旧价、盘口、候选价及 `cancel_requested`/`skip:<reason>`。改价判定顺序与结果不变；无迁移、无依赖/SDK 改动、无新增关键路径网络调用；schema 46。
- 验证：本地完整 Rust 测试 1167 通过、0 失败，严格 Clippy 通过，文档检查通过；PR #73 CI 三项通过。本地 Linux 构建、产物 SHA256、上传与 `lock_probe` 通过。
- 部署前无在途意图、非终态尝试或未结事项。02:37 行政暂停，引擎按熔断退出（21）；备份 `…-20261116T183741Z-pre-deploy-696f884.sqlite`（完整性 ok）后持引擎锁切换 `current=696f884`、`previous=416ac64`，启动预热后 02:38 显式恢复。
- 核验：PID 1977140 运行 `696f884` 产物、重启 0；状态 `running-allowed`，熔断 0、未结事项 0；活动 WS 有数据，用户通道已重连；通知服务 active。新日志的实盘样本待下一笔 post-only 订单出现。

## 阿里云菲律宾部署 `416ac64`（main，含 `resolve-isolated-fak`）— 2026-11-16 13:46 CST

- 部署 main `416ac641751862be9204d369579959587cb761a7`（PR #71 合并提交）。原生产为 `d997231`。与 `d997231` 相比只多 PR #71：新增运维命令 `persistent_control resolve-isolated-fak`，并把 WS 终态收集拆出历史核对模式；引擎自身的终态规则不变。无迁移、无依赖/SDK 改动；schema 46。
- 合并时 PR #71 三项 CI 通过；本地完整 Rust 测试 1165 通过、0 失败；Clippy（-D warnings）与文档检查通过。本地 Linux 构建、产物 SHA256、上传与 `lock_probe` 通过。
- 备份目录 `/var/lib/polycopy-engine/deploy-416ac64-20261116T054420Z/`：`before-pause`、`before-switch`、`before-resume`（完整性均 ok）与公共配置归档（不含凭证）。13:44 暂停，引擎自然退出后切换 `current=416ac64`、`previous=d997231`，以暂停状态预热后 13:46 `resume`。
- 核验：PID 1881764 运行 `416ac64` 产物、重启 0；`running-allowed`，熔断 0，未结事项 0；通知服务 active；恢复后 90 秒内无熔断、启动阻断或身份拒收日志，用户通道查询正常。

## 阿里云菲律宾：人工结案隔离 FAK case 7/8/9 — 2026-11-16 12:35 CST

- PR #70 已于本日合入 main（`f9f1462`，合并提交，线上 `d997231` 在 main 上）。
- 引擎二进制不变，仍为 `d997231`。仅上传 PR #71 的 `a887843cd136f35a801d1ec7cf692896d60cafe6`（Linux 构建、产物 SHA256、`lock_probe` 通过），并只用其中的 `persistent_control resolve-isolated-fak`，`current` 未切换。
- 备份目录 `/var/lib/polycopy-engine/resolve-isolated-fak-20261116T043303Z/`：`before-pause`、`before-close`、`before-resume`（完整性均 ok）。12:33 暂停，等引擎自然退出后先逐条预演，再 `--apply`：
  - attempt 49 / intent 160（case 7）、attempt 48 / intent 159（case 8）：认证账户提交至今的完整不过滤成交历史中没有引用该订单哈希的成交，本地也没有已确认成员，判为零成交。尝试 `finalized`，意图按过期取消，持仓预留归零。
  - attempt 52 / intent 165（case 9）：历史 1 笔 5.434775 份，与已确认 WS 成员逐笔一致，按原路径结单（意图 `completed`，持仓 5.434775）。
- 核验：12:35 `resume`。PID 1872562 运行 `d997231`、重启 0；`running-allowed`，熔断 0，未结事项 0；通知服务 active；恢复后 90 秒内无熔断或启动阻断日志。

## 阿里云菲律宾部署 `d997231`（GTD 查单 404 认交易所终态 / 只隔离代币）— 2026-11-16 11:06 CST

- 按用户授权，把 `codex/fak-delayed-terminal` 的 `9a0583a`（EVIDENCE-02 GTD）合入 PR #70 分支 `codex/delayed-plus-kickoff`，得到 `d997231161983d754bc42624ae2098667379ccdb`，PR #70 三项 CI 通过；未合并 main。原生产为 `790fdb8`。
- 行为：GTD 查单失败时先读认证用户通道的精确订单 CANCELLATION（`size_matched` 等于已确认成员合计），按原 GTD 终态事务结单或零成交释放；到期加 5 分钟仍无终态只隔离该 token，缺少/无法解析到期时间仍升级对账。同 token 其他只读 GTD 轮询遇隔离只等待。EXEC-17 的启动/`resume` 豁免扩展为精确的（FAK 说明 + 已受理 FAK）或（GTD 说明 + 已受理 GTD），其他事项照旧阻断。新增 `persistent_control requeue-gtd-ws-terminal <attempt-id>`。起因：05:33 CST intent 158 在已收到 `matched=0` 取消回报后仍因查单 404 熔断（另一会话已于 05:42 以链上工具结案）。
- 验证：合并后完整 Rust 测试 1163 通过、0 失败、1 项原有性能测试忽略；Clippy（-D warnings）与文档检查通过。PR #70 上一次 CI 失败的 `funding_evidence::historical_zero_covers_a_long_order_lifetime_with_complete_controls` 依赖当前时间，本次 CI 与本地均通过，非本次改动。
- 本地 Linux 构建、13 个产物 SHA256、上传与 `lock_probe` 通过。无迁移、无依赖/SDK 改动、无新增关键路径网络调用；schema 46。
- 备份目录 `/var/lib/polycopy-engine/deploy-d997231-20261116T030500Z/`：`before-pause`、`before-switch`、`before-resume` 三份（完整性 ok）与公共配置归档（不含凭证）。11:05 暂停、引擎自然退出后切换 `current=d997231`、`previous=790fdb8`，以暂停状态预热现金缓存后 11:06 `resume`。
- 核验：PID 1860801 运行 `d997231` 产物、重启 0；`running-allowed`，熔断 0；通知服务 active；恢复后 90 秒内无熔断、无用户通道身份拒收。case 7/8/9（intent 159/160/165 的 FAK 隔离）仍开放且按 EXEC-17 豁免，只隔离各自 token。GTD 新路径尚无生产自然样本验证。服务器上另有未启用的 `releases/2d95ea0…`（已运行过）与 `releases/9a0583a…`（仅上传，未运行）目录。

## 阿里云菲律宾部署 `790fdb8`（隔离事项不阻断启动）及 intent 158 恢复 — 2026-11-16 10:33 CST

- 05:32 前另一会话已在本机部署用户分支 `codex/fak-delayed-terminal` 的 `2d95ea03579546eb8ac2e3d2765b23aea5c48ed5`（延迟 FAK 终态仅隔离 token、移除链上恢复）；本条补记其运行事实，未合并 main。
- intent 158（attempt 47）为开赛撤单 GTD 熔断，与 02:21 条目同因（`2d95ea0` 未含 EXEC-14）。备份 `…-20261115T213819Z-pre-reconcile-gtd-158.sqlite` 后，`reconcile-uncertain 47` 开 case 6，副本演练差异核对无误，生产 `reconcile-gtd-chain-no-fill 47` 原子关闭 case 5/6 并释放预留；05:38 恢复交易。
- 06:01 按用户授权部署 `codex/delayed-plus-kickoff` 的 `d0f6654`（合并 main 的 EXEC-14 + EXEC-16 审查修复；PR #70，CI 通过）。备份 `…-20261115T220117Z-pre-deploy-d0f6654.sqlite`，暂停退出后持引擎锁切换。启动以退出码 23 失败：`2d95ea0` 在 05:42 为延迟 FAK attempt 48/49/52（intent 159/160/165）开立的隔离事项 case 7/8/9 被启动检查视为未结恢复状态，`resume` 同样拒绝。回滚 `2d95ea0` 同样受阻，引擎 06:01–10:32 停止且暂停。
- 修复 EXEC-17（`790fdb8`）：`assert_startup_clear` 与 `resume` 精确豁免仍为已受理 FAK、意图 `in_progress`、为该意图最新尝试的隔离事项（类型与说明完全一致）；其他事项、`submitting`/`uncertain` 尝试仍阻断。回归测试覆盖各变体，并捕获到 NULL 说明经三值逻辑漏过的问题（改用 `IS` 比较）。完整 Rust 测试 1161 通过、0 失败，严格 Clippy 通过，PR #70 CI 三项通过。上线前以只读 SQL 在生产账本核对：新规则下阻断事项为空，仅豁免 case 7/8/9。
- 本地 Linux 构建、13 个产物 SHA256、上传与 `lock_probe` 通过。无迁移、无依赖/SDK 改动、无新增关键路径网络调用；schema 46。备份 `…-20261116T023156Z-pre-deploy-790fdb8.sqlite`（完整性 ok），持引擎锁切换 `current=790fdb8`，保留 `previous=2d95ea0`（最后一个实际运行的版本）。
- 核验：PID 1856012 运行 `790fdb8` 产物、重启 0；10:33 显式 `resume`，状态 `running-allowed`；活动 WS 有数据、通知服务 active。case 7/8/9 仍开放，仅隔离各自 token，三个意图继续本地轮询（交易所查询按 60 秒节流）；attempt 52 已确认 5.434775 份已入账，48/49 无用户通道回报，待交易所终态证据自动结案。

## 阿里云菲律宾部署 `a1963d2`（CONFIRMED 回报直接入账）— 2026-11-16 04:39 CST

- 按用户授权部署 `codex/fix-fak-confirmed-settlement` 的 `a1963d2aaa7f8879699dbbdd9bc3885f3be2da5c`（实现提交 `97f0b80`，FAK 本金单位校验补充 `a1963d2`）；未合并 main。原生产为 `c638296`。
- 有效认证 CONFIRMED 成员直接复用回执事务，原子更新持仓、累计入账和现金支出，不等待订单查询、成交历史或链上。分笔/重复回报与后续 REST 回执只追加新确认数量和金额。FAK 本金单位沿用原回执构造器；SELL 扣除实际确认份数；GTD 已确认部分入账而余单继续挂单。
- 整单结束与成员入账分离：保留未知余量、原预算和资金义务，原有终态补查继续运行。只读轮询可因新回报被打断以释放所有权；真实提交和撤单不会被打断。未实现 EVIDENCE-01 其余规划（包括自动链上恢复退出、3 秒续接语义和通知改版），没有把这些规划宣称上线。
- 验证：回归先失败后通过；最终完整 Rust 测试 1146 通过、0 失败、1 项原有性能测试忽略。覆盖重复/分笔、SELL/GTD、冲突、事务故障回滚、查询额度耗尽和慢 REST 中断；全目标全功能 Clippy 通过。文档检查及 11 项文档测试通过。全仓 `cargo fmt --check` 仍有既存格式差异（从 `src/bin/book_sampler.rs` 开始），未扩大为全仓重排。
- 本地 Linux 构建、13 个产物 SHA256、上传及 `lock_probe` 通过。无迁移、无 SDK/依赖改动、无新增下单关键路径网络调用；schema 46，账户现金缓存和调度模式不变。
- 备份与核验目录：`/var/lib/polycopy-engine/confirmed-stream-20261115T203404Z/`，含变更前、暂停前、切换前和恢复前数据库备份、原配置压缩包及操作元数据。暂停排空后持引擎锁切换版本，保留 `previous=c638296`；预热现金缓存后仅解除本次部署暂停。
- 核验：PID 1809785 运行指定产物、重启 0；通知服务 active、重启 0；认证通道已于 04:39:52 重新连接；熔断 0、未关闭对账事项 0、数据库完整性正常。配置 JSON、公共环境、全部 leader_policy/accounts/execution_schedule/leader_config、既有意图快照与签名信封均与切换前一致。生产新 CONFIRMED 自然样本的入账延迟尚未验证，不以离线结果代替实盘结果。

## 阿里云菲律宾部署 `c638296`（9807 确认 FAK 成交结算修复）— 2026-11-16 03:49 CST

- 用户要求排查并修复 attempt 31/32 已 Confirmed、尚未入账的问题。部署 `codex/fix-fak-confirmed-settlement` 的 `c638296faa6f097ca7fac20f99c1decfb6e44ad6`，基于当前生产 `0d75884` 与其部署记录提交，未合并 main。
- 实际复现：第一笔查询 `original_size=6.9444`、成交 `6.944442`，第二笔为 `10.204`／`10.204082`；严格回执均拒绝为 `invalid delayed FAK order quantities`。取消 FAK BUY 的错误份数上限，沿用原 BUY 回执契约与精确成交总量校验，SELL 请求份数上限保留。两笔交易所 Confirmed，两个独立链上节点分别核实本金 `4.999998` 与 `5` USDC、份数 `6.944442` 与 `10.204082`。
- 一并修复逐笔成交本金精度：按 6 位 USDC 还原价格×份数，避免不足一个原子单位的展示尾数使已确认成交与链上转账不相等；终态订单查询和原链上恢复使用同一规则。未增加迁移、依赖、SDK 修改或交易关键路径网络调用；只读 `dump-trades` 额外报告严格 FAK 回执结果。
- 测试：两项实际故障均先红后绿，FAK 相关 16 项通过；完整 Rust 命令中 1118 通过、1 个原有暂停预热测试出现 SQLite PoolTimedOut，重跑其整个 40 项套件通过，继续运行被中止的两个套件 21 项通过（唯一测试合计 1140 项通过，1 个原有性能测试保持忽略）。严格 Clippy、文档检查与文档测试 11 项通过；全仓 fmt 检查仍有原有格式差异，未批量修改无关文件。
- 本地 Linux 构建、glibc 兼容检查及 13 个程序 SHA256 通过；服务器复核及 `lock_probe` 通过。03:48 行政暂停并自然退出，在账本引擎锁内切换版本，03:49 核验新进程资金缓存后显式恢复。配置、调度、Leader 策略及既有签名订单保留；没有重下这两笔订单。
- 备份与核验材料：`/var/lib/polycopy-engine/fak-settlement-20261115T194330Z/`，含 `before-fix.sqlite`、`before-pause.sqlite`、`before-switch.sqlite`、`before-resume.sqlite`、配置归档和部署状态；数据库完整性检查通过。
- 部署后两笔原订单的精确查询已返回 404，仍走旧“完整成交历史 + 成熟链上窗口”恢复：attempt 32 于 03:53:22、31 于 03:53:47 结算。累计入账及对应仓位分别为 `10.204082`、`6.944442`，每笔恰好一份原签名订单、一条 settlement 事件；意图 completed，结算状态 confirmed，未重下单、未生成后备 GTD。配置、账户、调度、旧策略快照与签名信封指纹均保留，完整性检查通过；引擎与通知 active，重启 0、无熔断/待对账事项。
- 用户随后明确要求“任何情况下不优先走链上核对”，已补入 ADR 0003，并要求先做全链路审计与重规划。上述已发生的旧恢复是本次整改动因；`c638296` 尚未移除自动链上依赖。待实施方案见 [交易证据与执行链路重规划](docs/TRADE_EVIDENCE_PLAN.md)，不把文档决定误报为已部署行为。运行状态见 `@docs/OPERATIONS.md` — “服务器与命令目标”。

## 阿里云菲律宾部署 `0d75884`（按 Leader 设置执行方式，9807 改 FAK 优先）— 2026-11-16 03:18 CST

- 按用户要求部署分支 `codex/leader-execution-strategy` 的提交 `0d75884cf6659b3799a18474b2b31c3777923b23`，以当时生产 `158912f` 为基线；未合并 main，未引入后续其他执行方式变更。旧本地工作区及未提交内容保留。
- 迁移 0046 为 `leader_policy` 增加可空 `execution_strategy`。只为 9807 设置 `fak_first_v1`，保留原始其他字段（含旧 `maker_only=true`；明确策略优先）；账户仍为 `post_only_gtd_v1`，leader-new 无覆盖并沿用原配置。新信号冻结有效策略，既有策略快照和签名订单不改。BUY 明确无成交后使用原 GTD 后备流程，有效挂单 140 秒；SELL 使用原 FAK 全可用跟单仓位退出流程。
- 9807：原代理地址、5 USDC 固定本金档位、绝对容差 0.005、信号与决策窗口 3 秒、重复入场开启、同市场配平关闭全部保留；服务环境、运行时限额、调度、凭证与通知程序未变。没有依赖、SDK 或关键路径网络调用变更；沿用原资金预留和回执结算路径。
- 验证：配置回归先红后绿；完整 Rust 门禁 1138 项通过（测试本机回环网络需设置 `NO_PROXY`/`no_proxy`）；Clippy 严格检查、默认/ingest 功能编译、文档检查通过。全仓 `cargo fmt --check` 仍报告基线已有格式差异（从 `src/bin/book_sampler.rs` 开始），未批量重排。
- Linux 本地构建、glibc 2.35 兼容性与 13 个程序 SHA256 校验通过；服务器上传复核与无参数 `lock_probe` 通过。先在账本副本迁移及配置预演，确认只有 leader2 策略变化。
- 原有两笔 9807 GTD 订单按旧策略正常结束后，于 03:18 执行行政暂停并自然退出；`copy_config_apply` 持引擎锁迁移、应用配置。逐表指纹证明历史交易、持仓、冻结快照、账户及运行时配置原样保留；逐字段核验 leader-new 和 9807 其余策略字段。
- 操作及配置备份：`/var/lib/polycopy-engine/leader-strategy-20261115T191200Z/`，含 `before-config-units.tar.gz`、`before-pause.sqlite`、`before-apply.sqlite`、`before-resume.sqlite` 和预演/部署核验记录；SQLite 完整性检查通过。未覆盖旧账本或备份。
- 以暂停状态启动新版本，验证新进程资金缓存新鲜后显式恢复跟单。运行状态核验见 `@docs/OPERATIONS.md` — “服务器与命令目标”。没有发送人为实盘测试单；03:19 收到两条 9807 自然 BUY 信号（intent 118/119），冻结策略均为 `fak_first_v1`、固定本金均为 5 USDC，FAK attempt 31/32 已获交易所受理；最终成交与后备挂单仍待回执验证。

## 8.220.180.39 开赛撤单 GTD 熔断恢复 — 2026-11-16 02:21 CST

- 停机：intent 101（leader-new 买入）01:10:40 CST 挂 50 份 0.34 的 post-only GTD（签名到期 01:41:40），市场为 Dota 2 Aurora vs DO KONCA 第一局，`game_start_time` 为 01:15:00。开赛时交易所撤单，用户通道 01:15:00 收到撤单回报（成交 0）。01:30 起按订单 ID 查询持续 404；到期加 5 分钟后（01:46:41）开 case 2（`strict_query_failure`）熔断，引擎以退出码 21 退出。持仓不变，17 USDC 预留冻结。
- 备份：`polycopy-leader-new-20261112T180504Z-20261115T180410Z-pre-reconcile-gtd-101.sqlite`（完整性检查通过，schema 45）。
- 核对：`reconcile-uncertain 23` 在完整的已认证交易历史中未找到该订单，开 case 3（`unknown_submission`）。在备份副本上试运行 `reconcile-gtd-chain-no-fill 23`（需到期加 30 分钟及 128 个区块确认，首次 02:12 因区块未最终确认被拒），只改 intent 101、attempt 23、case 2/3、预留 23 及该市场方向锁；副本已删除。
- 恢复：生产执行 `reconcile-gtd-chain-no-fill 23`，两个节点确认链上无该订单成交，原子关闭 case 2/3 并释放预留，intent 101 为 `rejected`；`resume` 后 02:21:58 启动。版本仍为 `158912f`，配置不变。
- 核验：running-allowed；PID 1787944，自动重启 0；未关闭对账事项 0；用户通道 connected=1，rejected_events=0；通知服务发出恢复通知。代码修复见 EXEC-14（`codex/gtd-game-start`，未部署）。

## 8.220.180.39 零头仓位熔断恢复并部署 `158912f` — 2026-11-15 06:24 CST

- 停机：2026-11-14 21:36:48 CST intent 44（leader-new 卖出 578.21 份）时，账本该代币持仓为 intent 42 卖出 50 份只成交 49.995295 后剩下的 0.004705 份；卖出数量按两位小数取整为 0，被当成余额对不上（`balance_drift` / `computed sell quantity is not positive`），开 case 1 并熔断，引擎以退出码 21 退出，约 8 小时未跟单。通知服务 21:36:55 发出停机告警，之后每小时提醒（共 8 次）。intent 44 未下单，资金未受影响。
- 版本：main `158912fa2089ce8942fae6b004d7eed587f8f2dd`，即 [PR #67](https://github.com/karabobo/polycopy-engine/pull/67) 的合并提交，3 项 PR CI 通过（EXEC-13）。持仓小于 0.01 份时卖出信号只拒绝、不开对账事项；新增 `persistent_control resolve-dust-lot-sell`。无迁移、SDK、依赖变更；零头卖出少一次余额查询，无新增关键路径网络调用。配置不变。
- 本地构建 Linux 产物，13 个程序校验通过；上传后服务器 SHA256 与 `lock_probe` 检查通过。
- 备份：`polycopy-leader-new-20261112T180504Z-20261114T221948Z-pre-resolve-dust-44.sqlite`（完整性检查通过，schema 45）。
- 试运行：在该备份副本上用新程序执行 `resolve-dust-lot-sell 44`，只有 intent 44 变为 `rejected`、case 1 关闭；持仓（12 行，合计 550.004016 份）、订单（13 笔）及其他意图不变。副本已删除。
- 恢复：持账本锁切换 `current` 到 `158912f`、`previous` 到 `f16f5f7`；在生产上执行 `resolve-dust-lot-sell 44`，结果与试运行一致，未关闭对账事项 0，0.004705 份持仓保持不变；以暂停状态启动预热后执行 `resume`。
- 核验：running-allowed；引擎 PID 1638672 运行 `158912f`，自动重启 0；通知服务 active 并发出恢复通知；Activity WS 已连接；用户通道 connected=1，rejected_events=0。

## 8.220.180.39 部署 `f16f5f7`（启动时临时网络错误自动重试）— 2026-11-14 19:47 CST

- 版本：main `f16f5f745a47636e86f808c9974130828ca2d55e`，即 [PR #64](https://github.com/karabobo/polycopy-engine/pull/64) 的合并提交（含 [PR #63](https://github.com/karabobo/polycopy-engine/pull/63) 文档），3 项 PR CI 通过。启动时初始化客户端、派生凭证或认证遇到网络错误、5xx 或 429，改为退出码 25，由 systemd 每 30 秒重试（OPS-04）。无迁移、SDK、依赖或关键路径网络调用变更；配置与 systemd 单元不变。
- 本地构建 Linux 产物，13 个程序校验通过；上传后服务器 SHA256 与 `lock_probe` 检查通过。
- 备份：`polycopy-leader-new-20261112T180504Z-20261114T114725Z-pre-deploy-f16f5f7.sqlite`（完整性检查通过，schema 45）。
- 19:47 CST 执行 `pause`，引擎以退出码 21 退出，确认 11 笔订单均已结束、未关闭对账事项 0；持账本锁切换 `current` 到 `f16f5f7`、`previous` 到 `9755e05`，以暂停状态启动预热后执行 `resume`。
- 核验：running-allowed；引擎 PID 1560822 运行 `f16f5f7`，自动重启 0；通知服务 active，停止与恢复两张卡片均已发出；Activity WS 已连接；用户通道 connected=1，rejected_events=0。
- 通知服务（20:03 CST 单独更新）：服务器上原 `notify.py` 是仓库 `6571a61` 版本加 11-13 在服务器上直接做的修改（不在 Git 中）。按所有者决定，先把其中“systemctl 检查失败视为状态未知”的部分移入仓库（[PR #66](https://github.com/karabobo/polycopy-engine/pull/66)），再安装 main `9e1812c` 的 `tools/notify/notify.py`（SHA256 `433b8183…`），只重启 `polycopy-engine-notify`。本次同时上线 `0f9320a` 起未部署的通知卡片（FAK 已受理、等待前单结果、FAK 未成交、成交数量待核对）和每小时停机提醒。原脚本与状态文件备份在 `/opt/polycopy-engine/notify/archive-20261114T*-pre-9e1812c/`；状态目录沿用 drop-in `20-new-ledger.conf` 指定的 `/var/lib/polycopy-engine-notify-leader-new-20261112T180504Z`，游标未改。核验：服务 active、自动重启 0、无报错；在服务器上用假发送器调用已安装脚本，停机、每小时提醒、状态未知不发、恢复四种情况结果正确，未写状态、未发消息。

## 8.220.180.39 部署 `9755e05`（小额 maker 成交价尾数修复）— 2026-11-14 18:47 CST

- 版本：main `9755e052630a2ab386e68ba990868ed2d59a939f`，即 [PR #62](https://github.com/karabobo/polycopy-engine/pull/62) 的合并提交，3 项 PR CI 通过。用户通道的成交价尾数容差由固定价格差 0.000001 改为价格差×成交量不足 0.000001 USDC，`enqueue` 拒收原因写入日志（EXEC-12）。无迁移、SDK、依赖或关键路径网络调用变更；配置不变。
- 本地构建 Linux 产物，13 个程序校验通过；上传后服务器 SHA256 与 `lock_probe` 检查通过。
- 备份：`polycopy-leader-new-20261112T180504Z-20261114T104649Z-pre-deploy-9755e05.sqlite`（完整性检查通过，schema 45）。
- 部署前发现停机：06:22 CST 系统自动升级（unattended-upgrades 安装 `libc6` 等）重启了引擎和通知服务，引擎启动时派生 API 凭证遇到网络错误，以退出码 22 退出；22 在 `RestartPreventExitStatus` 中，systemd 未重试，引擎停到 18:46 CST，约 12 小时未跟单。通知服务在 06:22:07 发出过一次停机告警（`active=False`），之后不再重复提醒，18:47:30 发出恢复通知。停机前最后一笔订单为 03:26 CST，所有订单均已结束，未关闭对账事项 0。见 PLAN OPS-04。
- 18:46 CST 执行 `pause`，确认无未终结订单或对账事项；持账本锁切换 `current` 到 `9755e05`、`previous` 到 `f6bc3bf`，以暂停状态启动预热后执行 `resume`。
- 核验：running-allowed；引擎 PID 1552862 运行 `9755e05`，自动重启 0；通知服务 active；Activity WS 已连接；用户通道 connected=1，rejected_events=0。
- 待观察：下一次被拆成小额 maker 成员的成交不再触发 `event persistence failed`。

## 8.220.180.39 停止 Leader 4 并切换到 leader-new 专用新账本 — 2026-11-13 02:06 CST

- 本条为事后补记：操作不在本仓库提交中，以下由 2026-11-14 03:50 CST 对服务器状态的只读核对得出。
- 停机：01:22 CST 所有者停机前备份 `polycopy-20261112T172216Z-pre-owner-stop.sqlite`。旧账本 `polycopy-20261103.sqlite` 最后写入于 01:19 CST，原样保留，不再使用。
- 新账本：`polycopy-leader-new-20261112T180504Z.sqlite`（schema 45），只登记 leader-new（新账本编号 1，即旧账本的 Leader 5）。Leader 4 不再跟随。新账本前后备份：`polycopy-20261112T180420Z-pre-reset-leader-new.sqlite`、`polycopy-20261112T180714Z-pre-resume-leader-new.sqlite`。
- 配置：`POLYCOPY_PERSISTENT_ALLOWED_LEADER_IDS=1`；leader-new 每单 50 份、单笔 50 USDC、滚动 250 USDC／600 秒、GTD 1800 秒；运行时单笔 50 USDC、24 小时熔断 2000 USDC。配置指纹：`trading-config.json` `4a51426e…`，`persistent-public.env` `574ef2d1…`。版本仍为 `f6bc3bf`。
- 核验（11-14 03:50 CST）：running-allowed；引擎 PID 1256626（11-13 02:06:45 CST 启动），自动重启 0；通知服务 active；无熔断；新账本 10 笔订单全部 finalized，成交约 500 份，未关闭对账事项 0。

## 8.220.180.39 账户 24 小时熔断提高到 2000 USDC — 2026-11-09 21:22 CST

- 配置（按用户要求）：运行时账户 24 小时成交额熔断 `rolling_budget_usdc` 由 1000 改为 2000 USDC，Leader 4 和 Leader 5 共用。修改前 24 小时内已用约 979 USDC（主要是 Leader 5），20:27 CST 起约 40 USDC 的 Leader 5 订单因额度不足被拒。其余字段不变，版本仍为 `f6bc3bf`。
- 备份：`polycopy-20261103-20261109T132132Z-pre-budget-2000.sqlite`（schema 45）；原配置与 env 存于 `/etc/polycopy-engine/archive/20261109-212127-budget-2000/`。
- 操作：21:21 CST 执行 `pause`，引擎退出；`trading-config.json` 与 `persistent-public.env` 各只改这一项，`persistent_control reconfigure` 同步数据库运行参数（回读 `rolling_budget_usdc=2000`，`budget_window_seconds=86400`），随后启动并 `resume`。配置指纹：`trading-config.json` `1d87111c…`，`persistent-public.env` `2ff6f15f…`。
- 核验：running-allowed；引擎 PID 703112，自动重启 0；Activity WS 已连接。

## 8.220.180.39 账户 24 小时熔断提高到 1000 USDC — 2026-11-09 01:29 CST

- 配置（按用户要求）：运行时账户 24 小时成交额熔断 `rolling_budget_usdc` 由 500 改为 1000 USDC，Leader 4 和 Leader 5 共用。Leader 5 本身没有 24 小时上限，它自己的限额是 250 USDC／10 分钟，此前触顶的是账户这一层的 500。其余字段不变，版本仍为 `f6bc3bf`。
- 备份：`polycopy-20261103-20261108T172729Z-pre-budget-1000.sqlite`（schema 45）；原配置与 env 存于 `/etc/polycopy-engine/archive/20261109-012724-budget-1000/`。
- 操作：01:27 CST 执行 `pause`，引擎退出；`trading-config.json` 与 `persistent-public.env` 各只改这一项，`persistent_control reconfigure` 同步数据库运行参数（回读 `rolling_budget_usdc=1000`，`budget_window_seconds=86400`），随后启动并 `resume`。配置指纹：`trading-config.json` `75627478…`，`persistent-public.env` `96027a89…`。未涉及 Leader 策略，所以没有运行 `copy_config_apply`。
- 核验：running-allowed；引擎 PID 558292，自动重启 0；Activity WS 3 路已连接。

## 8.220.180.39 部署 `f6bc3bf`（GTD 成交历史窗口修复）— 2026-11-07 17:52 CST

- 版本：main `f6bc3bf9519cedc46cb0b3f83fcc74a81b52888d`，即 [PR #56](https://github.com/karabobo/polycopy-engine/pull/56) 的合并提交，3 项 PR CI 通过。GTD 轮询与延迟 FAK 结算读取的成交历史起点由订单 `created_at - 1s` 改为 `created_at - 60s`（SETTLE-01）；`dump-trades` 对 GTD 增加精确订单与结算分类输出。无迁移、SDK、依赖或关键路径网络调用变更；配置不变。
- 根因证据：生产只读探针显示成交历史 `after` 为严格整秒过滤，attempt 53 的成交在 `after=首笔成交-1s` 时返回 3 笔、`after=首笔成交` 时返回 0 笔。该订单查单接口已 404，无法事后取回其 `created_at`。
- 本地构建 Linux 产物，13 个程序校验通过；上传后服务器 SHA256 与 `lock_probe` 检查通过。
- 备份：`polycopy-20261103-20261107T095155Z-pre-deploy-f6bc3bf.sqlite`（完整性检查通过，schema 45）。配置指纹：`trading-config.json` `1e30c216…`，`persistent-public.env` `ba432ace…`，部署前后不变。
- 17:52 CST 执行 `pause`，确认无未终结意图、订单尝试或对账事项，引擎以退出码 21 退出；持账本锁切换 `current` 到 `f6bc3bf`、`previous` 到 `173f90d`，以暂停状态启动预热后执行 `resume`。
- 核验：running-allowed；引擎 PID 329986 运行 `f6bc3bf`，自动重启 0；通知服务 active；Activity WS 3 路已连接；用户通道 connected=1，rejected_events=2（未增加）。
- 待观察：下一次下单即成交的 GTD 不再触发 `GTD settlement unresolved`。

## 8.220.180.39 GTD 结算熔断对账与恢复 — 2026-11-07 16:54 CST

- 停机原因：intent 300 / attempt 53（Leader 4，post-only GTD BUY 15.15 份 @ 0.33）于 08:57:27 CST 提交，1 秒内分 3 笔 Maker 成交（9 + 3.56 + 2.59），用户通道 8 秒内收到 3 笔 Confirmed。但引擎的 REST 结算核验在签名到期 09:01:27 加 5 分钟内始终未判为完整确认，09:06:27 CST 打开 `strict_query_failure` 事项 #5 并熔断，退出码 21。根因未定（SETTLE-01）。
- 用户通道 rejected_events 仍为 2，本次分笔 maker 成交未再拒收，EXEC-11 修复生效。
- 只读 `dump-trades 53`：未过滤的认证历史返回 3 笔精确订单成交，均为 Maker／Confirmed，合计 15.15 份；按代币过滤返回 0 条。
- 按用户授权，先备份 `polycopy-20261103-20261107T085159Z-pre-reconcile-fill-53.sqlite`（完整性检查通过，schema 45），在副本 `/var/lib/polycopy-engine/dryrun-reconcile-53/` 试跑 `reconcile-fill 53` 并核对，再在正式库执行。结果：attempt finalized、已记账 15.15 份，intent completed，事项 #5 关闭，预留按实际本金 4.9995 USDC 保留，该代币 Leader 4 持仓批次 13.15 → 28.30。未手改数据库，未重提订单。
- 16:54 CST 以暂停状态启动、资金缓存预热后执行 `resume`。核验：running-allowed；引擎 PID 320837，自动重启 0；通知服务 active；Activity WS 3 路已连接；用户通道 connected=1；未关闭事项 0、未终结订单尝试 0。版本仍为 `173f90d`，配置未变。

## 8.220.180.39 部署 `173f90d`（maker 成交价尾数修复）— 2026-11-07 03:29 CST

- 版本：main `173f90d89deb673d46b9371061d5c1eb992bf1da`，即 [PR #53](https://github.com/karabobo/polycopy-engine/pull/53) 的合并提交，3 项 PR CI 通过。用户通道入库时，成交价与签名限价相差不足 0.000001 的按限价入库，差额更大时仍拒收（EXEC-11）。无迁移、SDK、依赖或网络调用变更；配置不变。
- 本地构建 Linux 产物，13 个程序校验通过；上传后服务器 SHA256 与 `lock_probe` 检查通过。
- 备份：`polycopy-20261103-20261106T192917Z-pre-deploy-173f90d.sqlite`（完整性检查通过，schema 45）。配置指纹：`trading-config.json` `1e30c216…`，`persistent-public.env` `ba432ace…`，部署前后不变。
- 03:29 CST 执行 `pause`，确认无未终结意图、状态未定订单或挂单，引擎以退出码 21 退出；持账本锁切换 `current` 到 `173f90d`、`previous` 到 `14e4a96`，以暂停状态启动预热后执行 `resume`。
- 核验：running-allowed；引擎 PID 216763 运行 `173f90d`，自动重启 0；通知服务 active；Activity WS 3 路已连接；用户通道 connected=1，累计 received_events=28、rejected_events=2（均为修复前 attempt 34 那次）。
- 待观察：下一次分笔 maker 成交时 `rejected_events` 不再增加，且没有 `event persistence failed` 重连。

## 8.220.180.39 Leader 5 改为每单 50 份 — 2026-11-07 02:56 CST

- 配置（按用户要求）：Leader 5 去掉固定 5 USDC 档位，改为 `max_order_shares=50`（固定份数，不按上限缩量）；单笔上限 `max_order_notional` 由 5 改为 50，滚动预算由 25 改为 250 USDC／600 秒。运行时单笔上限由 5 改为 50 USDC，账户 24 小时成交额熔断由 100 改为 500 USDC。Leader 4 及其他字段不变；版本仍为 `14e4a96`。
- 备份：`polycopy-20261103-20261106T185601Z-pre-leader5-50-shares.sqlite`（完整性检查通过，schema 45）；原配置与 env 存于 `/etc/polycopy-engine/archive/20261106T185606Z-pre-leader5-50-shares/`。
- 先在账本副本上试运行 `copy_config_apply`（上限 50）与 `persistent_control reconfigure`：只有 Leader 5 和运行时上限变化。02:56 CST 执行 `pause`，确认无未终结意图和状态未定订单，引擎以退出码 21 退出；写入配置、`reconfigure` 同步，替换 `trading-config.json` 和 `persistent-public.env` 中两项上限后启动，随即 `resume`。
- 核验：running-allowed；引擎 PID 212012，自动重启 0；Activity WS 与用户通道已连接；账户可用余额约 893 USDC。
- 发现：post-only 后首批 maker 成交中，intent 255（attempt 34）分两笔成交，交易所给第二笔报的 maker 价格为 `0.6400000496551656`，略高于限价 0.64。用户通道入库校验 `price <= limit` 因此拒绝整批，`rejected_events` 记为 2，通道重连两次。该成交已由 REST 轮询正常结算，资金未受影响，详见 PLAN EXEC-11。

## 8.220.180.39 部署 `14e4a96` 并切换为 post-only GTD — 2026-11-06 10:11 CST

- 版本：main `14e4a96473b6ccdcd42ceb2253e891dfe3330698`，即 [PR #50](https://github.com/karabobo/polycopy-engine/pull/50) 的合并提交，3 项 PR CI 通过。用户通道回报中，空数量按缺失处理，接受科学计数法，非 order/trade 条目只跳过不重连，拒绝日志带值的形态（不含值本身）。无迁移、SDK 或依赖变更。
- 配置（按用户要求）：账户 `execution_strategy` 由 `fak_first_v1` 改为 `post_only_gtd_v1`，BUY/SELL 都直接挂 post-only GTD，BUY 价格为 `floor_tick(min(原限价, best_ask - tick))`，不再先发 FAK，因此不进入体育盘的 taker delay。`gtd_duration_seconds`：Leader 4 由 3600 改为 180，Leader 5 由 3600 改为 1800。其余字段及 Leader 1–3 不变；只作用于新意图。
- 本地构建 Linux 产物，13 个程序校验通过；上传后服务器 SHA256 与 `lock_probe` 检查通过。
- 备份：`polycopy-20261103-20261106T020840Z-pre-deploy-14e4a96-strategy.sqlite`（完整性检查通过，schema 45）；原 `trading-config.json` 与 `persistent-public.env` 存于 `/etc/polycopy-engine/archive/20261106T020849Z-pre-strategy/`。
- 先在账本副本上试运行 `copy_config_apply`：只有账户与 Leader 4、5 的策略字段变化。10:09 CST 执行 `pause`，确认没有未终结的交易意图和状态未定的订单，引擎以退出码 21 退出；持账本锁切换 `current` 到 `14e4a96`、`previous` 到 `1088ea3`，随后用新版本 `copy_config_apply` 写入配置，`persistent-public.env` 不变。启动后暂停预热，10:11 CST 执行 `resume`。
- 核验：running-allowed；引擎 PID 91819 运行 `14e4a96`，自动重启 0；Activity WS 已连接；用户通道 connected=1，rejected_events=0，无 `rejected user message` 日志。未操作 47.238.228.42。
- 影响与待观察：挂单只在对手方主动成交时才成交，成交率可能低于 FAK，尤其是 Leader 4 的 BTC 5 分钟盘；Leader 4 按 10% 定量时常低于 GTD 最小 5 份，会被拒绝。

## 8.220.180.39 部署 `1088ea3`（用户通道按字段解码）— 2026-11-06 02:04 CST

- 版本：main `1088ea38cd8011169476a6bd48c62f71b2e9ab0f`，即 [PR #48](https://github.com/karabobo/polycopy-engine/pull/48) 的合并提交，3 项 PR CI 通过。用户通道回报改为按字段解码：引擎不用的字段格式异常时，不再整批丢弃回报；拒绝日志只写字段名。无迁移、SDK 或依赖变更，下单路径没有新增网络调用。
- 本地构建 Linux 产物，13 个程序校验通过；上传后服务器 SHA256 与 `lock_probe` 检查通过，服务器上没有编译。
- 切换前：Leader 5 那张落入 taker delay 的 FAK（attempt 26，intent 228）在提交后 35 分钟（17:59:06 UTC）按现有延迟 FAK 证据流程结案：成交 0，交易意图取消，预留归零，市场名额释放，没有对账事项。这是 EXEC-07 的首个自然样本。
- 切换前备份：`polycopy-20261103-20261105T180246Z-pre-deploy-1088ea3.sqlite`，完整性检查通过，schema 45。
- 02:03 CST 执行 `pause`，确认没有未终结的交易意图和状态未定的订单；引擎按原有逻辑以退出码 21 退出。随后持账本锁切换：`current` 指向 `1088ea3`，`previous` 指向 `eea1579`。重启后完成暂停状态预热，02:04 CST 执行 `resume`。
- 核验：状态为 running-allowed；引擎（PID 29805）和通知服务 active，自动重启 0；Activity WS 已连接，回填游标已追到当前时间；余额缓存正常；用户通道 connected=1，received_events=0（引擎尚未下单，暂无回报）。未修改配置，未操作 47.238.228.42。
- 待观察（EXEC-10）：下一张订单后 `received_events` 是否增长，回报多久到达，日志是否出现 `user_feedback: rejected user message`，以及 DELAYED FAK 的结案时间。

## 8.220.180.39 启动 `eea1579` 并恢复交易 — 2026-11-06 01:10 CST

- 用户授权恢复交易。前置检查：`current` 指向 `eea1579`；没有未关闭的对账事项、未终结的交易意图或状态未定的订单；启用 Leader 4、5；环境文件 SHA256 不变。
- 迁移前备份：`polycopy-20261103-20261105T170823Z-pre-resume-eea1579.sqlite`，完整性检查通过，schema 41，SHA256 `a55c78a7…2a97`，与部署前备份相同（账本在此期间无变化）。
- 01:08:42 CST 在暂停状态下启动引擎，PID 21712：迁移 0042–0045 已应用（schema 45）；余额缓存每 2 秒刷新，没有错误；attempt 20、24 的待确认支出已由交易所余额确认。信号接入和执行等待显式恢复。
- 交易所余额从 11-03 熔断时的 1160.81 USDC 变为 638.17 USDC。用公开 Data API v2 只读核对该账户 11-03 21:00 至 11-05 08:11 UTC 的活动：买入 145 笔（2367.79 USDC），卖出 10 笔（1272.03 USDC），赎回 26 笔（611.15 USDC），挂单返佣 2 笔（14.63 USDC）。这些都不是本引擎下的，经用户确认是其本人手动交易。本引擎只按自己的持仓批次跟随卖出，资金准入使用交易所实时余额。
- 01:10 CST 启动通知服务，并执行 `persistent_control resume`，状态变为 running-allowed。熔断记录的恢复原因只保存到分号前，即 “user-approved resume after attempt 20/24 reconciliation and eea1579 deploy”。
- 恢复后核验：Activity WS 三条连接已建立。REST 回填拉取 Leader 4 的 56 条、Leader 5 的 66 条停机期间信号，生成的 122 个交易意图都按信号时效拒绝，没有产生订单。两名 Leader 的回填游标已追到当前时间，规划队列为 0。attempt 20、24 的反馈补查在恢复后的 01:10–01:11 运行后追平，没有反复触发。自动重启 0，未关闭对账事项 0，熔断未暂停，余额缓存数据年龄约 1.7 秒。
- 新版本的自然下单样本、延迟 FAK 自动对账和无成交名额释放尚待实际信号验证（PLAN EXEC-07）。未修改配置，未操作 47.238.228.42。

## 8.220.180.39 部署 `eea1579`（EXEC-09 及漏记成交修复，保持停机）— 2026-11-05 23:50 CST

- 版本：`eea1579cc95c17f56a2a69a4e58a9274749f275a`，即 [PR #44](https://github.com/karabobo/polycopy-engine/pull/44) 分支 `fix/review-reconcile-timeout-gtd` 的 CI 通过提交（未合并 main）。内容为 main `0f9320a`（[PR #43](https://github.com/karabobo/polycopy-engine/pull/43)，EXEC-09 执行回报与结算拆分）加 `856cb59`（迟到 FAK 后 GTD 搁置、余额超时及 GTD 成员/价格/数量校验修复）和 `eea1579`（`restore-stranded-gtd` 运维命令）。包含迁移 0042–0045，均为新增表、索引或列，迁移不改资金或持仓批次；迁移在引擎下次启动时应用，当前账本仍为 schema 41。
- 本地验证：在 PR 分支 `4850f7b`（运行代码同 `eea1579`）上跑了严格 Clippy 和完整 Rust 测试，1114 项全部通过；Python 离线测试（通知、执行通道数量、链上成交工具、上传脚本、备份程序）全部通过。全仓 `cargo fmt --check` 有既有差异，已部署的 `19d5b83` 同样存在，本次未处理。
- 按要求只在本地构建：macOS 上用 cargo-zigbuild 交叉编译 Linux x86-64 产物，glibc 版本下限 2.35；13 个程序的提交标记及 SHA256 本地校验通过。上传后服务器校验 SHA256、执行无参数 `lock_probe` 通过，服务器上没有编译。本地产物位于 `../polycopy-linux-build/eea1579cc95c17f56a2a69a4e58a9274749f275a/`。
- 切换前备份：`polycopy-20261103-20261105T154828Z-pre-deploy-eea1579.sqlite`，完整性检查通过，schema 41，SHA256 `a55c78a7257a687ee3b2deaeb7f782724d2a080e62f97975613895f3b8242a97`。备份用的是修复后的 `deploy/backup-db.sh` 主机端程序，从引擎环境读取 `POLYCOPY_DB_PATH`；环境文件另存为 `backups/persistent-public.env.pre-deploy-eea1579`，SHA256 `7ced0d1e…8901`，切换后不变。
- 持当前账本锁原子切换：`current` 指向 `eea1579`，`previous` 指向 `19d5b83`。切换后 13 个程序校验通过；`persistent_control status` 显示仍为 paused（11-03 21:11:38Z 的熔断）。open_cases=0，引擎和通知服务均为 inactive。
- 未启动引擎，未恢复交易，未修改配置或 Leader 设置，未操作 47.238.228.42。新版本的启动、迁移、余额缓存预热以及漏记修复都还没有生产运行样本。

## 8.220.180.39 两笔漏记成交的人工对账 — 2026-11-05 23:32 CST

- 只读排查：引擎于 2026-11-03 23:00 CST 启动（`19d5b83`），11-04 05:11:38 CST 因事项 #3 “delayed FAK settlement unresolved” 熔断，退出码 21；此后一直停机、paused=1，通知服务同样 inactive。账本 `polycopy-20261103.sqlite`，schema 41。
- intent 104 / attempt 24（Leader 4，post-only GTD BUY 6.94 @ 0.57，3.9558 USDC）：引擎最后一次查单是 21:11:17 UTC，成交 0。`dump-trades 24` 的认证历史显示该单 21:11:29 UTC 以 Maker 身份全部成交，状态 Confirmed，距熔断退出仅 9 秒，因此本地未记账。按 token 过滤的历史返回 0 条，不过滤的历史才查到这笔精确成交。
- intent 97 / attempt 20（Leader 5，FAK BUY 预算 5 USDC，限价 0.43）：精确查单接口不可用，45 分钟后打开 unknown_submission 事项 #3 并熔断。`dump-trades 20` 的认证历史显示该单 20:25:52 UTC 以 Taker 身份成交 11.627907 @ 0.43，状态 Confirmed；不是无成交。
- 两笔均先在服务器 `/tmp` 下的账本副本上彩排，生产库文件校验和在彩排前后不变；彩排副本已删除。
- 23:27 CST 由用户执行 attempt 24：先 `mark-attempt-gtd-uncertain 24`（开 strict_query_failure 事项 #4），再 `reconcile-fill 24`。intent 104 completed，attempt 24 finalized，成交 6.94；Leader 4 持仓批次从 4.31579 增至 11.25579；事项 #4 结案；新增待确认支出 3.9558 USDC，手续费 0。**执行前未做备份**；之前最新的备份是 11-03 23:00 CST 的 `polycopy-20261103T150005Z-pre-leader2-repeat-apply.sqlite`。只读核验确认没有重复记账。
- 23:32 CST 执行 attempt 20：写入前在线备份 `polycopy-20261103-pre-reconcile-attempt20-20261105T153146Z.sqlite` 完整性检查通过，SHA256 `57c9780a7bc51df5ac8cd9d72333933cc2aa4bf7fd205db70458108bc95a0365`。`reconcile-fill 20` 退出码 0：intent 97 completed，attempt 20 finalized，成交 11.627907；Leader 5 新增持仓批次 11.627907；预留调整为 5.142500010285 USDC（本金 5.00000001 加吃单手续费 0.1425）；事项 #3 于 15:32:01 UTC 结案。
- 两条命令都是先向交易所做认证查询，查到精确成交后在同一个事务里记账；没有下单、重提或补发订单。完成后：未关闭对账事项 0，未终结交易意图 0，状态未定的订单 0；attempt 24 与 attempt 20 的两条待确认支出等引擎下次运行时用交易所余额确认。
- 熔断保留（paused=1），引擎和通知服务仍停机，未恢复交易；版本、配置和 Leader 设置不变。未操作 47.238.228.42。两笔漏记的根因修复在 `fix/review-reconcile-timeout-gtd` 分支，尚未部署。
- `deploy/backup-db.sh` 本次不能用：它写死旧账本 `polycopy.sqlite`，并依赖本机 SSH 别名 `aliyun-8-220-180-39`（本机未配置），所以改为手动 SQLite 在线备份。

## 8.220.180.39 延迟对账与市场名额修复部署 — 2026-11-03 22:33 CST

- 两轮修复提交 `3a59185` 经 [PR #42](https://github.com/karabobo/polycopy-engine/pull/42) 合并为 main `19d5b834b213405e81bc3ed32c16b756c824f5ae`。PR 与合并后的 main CI 均通过（运行 `41652632813`、`41653842574`）；本地完整 Rust 1036 项、严格 Clippy、默认/ingest 编译及链上工具 4 项离线测试通过。
- 延迟 FAK 查单失败后仍读取完整认证历史，使用成熟双 RPC 证据结案；确认无成交且无资金义务时释放 BUY 名额，SELL 与 BUY 入场去重分离，缓存预判 GTD 最小量且不放大跟单数量。无数据库迁移、SDK 或依赖变化；下单关键路径不新增网络调用，延迟恢复的后台取证新增 RPC 读取。
- 合并后的确切提交在本地构建 Linux x86-64/glibc 2.35 产物；13 个程序的 ELF、提交标记、SHA256、远端动态库及无参数 `lock_probe` 检查通过。包 SHA256 `bb9495f84cca64a18e4f7412d6939e8ec1a2695ef0a720b27c44e369c51d751d`，本地产物 `/Users/karabobo/.local/share/polycopy-artifacts/exec07-08/`。
- 切换前数据库备份 `polycopy-20261103T142842Z-exec07-08-19d5b83.sqlite` 完整性检查通过，SHA256 `7fbb17f12541eb722bb7e031056b919e522d77323f7ec944d4fda84e11808951`。数据库和配置归档均已复制本地并校验；服务器记录目录 `/var/lib/polycopy-engine/deployments/exec07-08-19d5b83/`，本地记录 `/Users/karabobo/.local/share/polycopy-observations/8.220.180.39/EXEC-07-08/`。持引擎锁切换 `current`，`previous` 保留 `010251e`。
- 两名 Leader、账户和运行策略的数据库指纹及交易配置文件指纹不变；当前账本和旧账本 SHA256 不变。引擎环境仅增加 `POLYCOPY_GTD_CHAIN_RPCS=https://polygon-bor-rpc.publicnode.com,https://polygon.drpc.org`；两家节点的 chain ID 和链高度读取一致。未操作 47.238.228.42。
- 新程序只读 `dump-trades` 检查通过：完整认证历史可读，原订单精确匹配为 0；独立 RPC 缺席扫描 `96669329..96670531` 通过。此检查没有执行对账结案或解除预留，自动恢复路径仍待自然样本。
- 原结算熔断保留：schema 41、paused=1、open_cases=1、54 个意图、7 个订单尝试（1 finalized、5 rejected、1 uncertain），引擎 PID 0；通知服务仍 active/running、PID 681271。未启动主引擎或恢复交易，未处理原未决事项。资金缓存序号仍为 16383，停机期间不刷新；新版本自动对账和名额释放尚无自然运行样本。

## 8.220.180.39 FAK 延迟受理修复与恢复 — 2026-11-03 18:55 CST

- 发布 `010251ef6853e48c4f5b01482e2957c29e7c899b`，已推送 main、本地构建并部署到 8.220.180.39。FAK 成功返回精确订单 ID 的 `DELAYED` 后转为 accepted 只读轮询，保留原签名身份及预留，不立即账户熔断、不重提或回退。终态与完整 CONFIRMED 成交证据一致后结算；原提交时间起 30 分钟仍无终态时转对账。见 `@docs/SHARED_FUNDING.md` — “FAK 延迟受理恢复（EXEC-05）”。
- 18:20 CST 旧版因 DELAYED 归为 transport uncertain 而退出。该笔订单在完整认证历史中无精确匹配，两个独立 Polygon RPC 的精确哈希缺席扫描通过，区间 `96663831..96665033` 覆盖提交后 30 分钟并满足 128 个确认。18:54 CST 使用现有 `reconcile-uncertain --confirm-no-fill` 事务化工具关闭事项；原尝试记为 rejected，预留为 released_operator_no_fill，没有补发原订单。
- 切换前备份 `polycopy-20261103T104237Z-pre-delayed-fak-010251e.sqlite` 完整性通过，SHA256 `af3129819d28564a146a960d2bf16bf52f8aa63088f8d477f1c937bbd6350231`；对账写入前和切换前另有备份，配置归档及证明保存在 `/var/lib/polycopy-engine/deployments/main-010251e/`。旧账本及旧版本保留。
- 13 个 Linux x86-64/glibc 2.35 程序的提交标记、SHA256、加载器/依赖检查通过，上传包 SHA256 `5e94d2981c83f0403ef01ecb63223f37da90ba3913604385e8a4ffa2cba51e15`。本地产物 `/Users/karabobo/.local/share/polycopy-artifacts/delayed-fak/`；匿名记录 `/Users/karabobo/.local/share/polycopy-observations/8.220.180.39/EXEC-05-010251e/`。
- 18:55:06 CST 缓存预热后恢复：引擎 PID 699083、通知 PID 681271，均 active/running、自动重启 0；schema 41、paused=0、open_cases=0。18:55:29 检查非零意图预留及未覆盖支出均为 0，缓存年龄 1695ms。两名 Leader 的 REST 游标推进到 18:55:14（检查时落后 2.47 秒），catchup_pending=false、规划队列 0、恢复后 REST 错误 0。
- 账户、两个 Leader 的策略和环境文件指纹均不变；无迁移、SDK 或依赖变化。资金结算继续使用原子回执流程，新增网络调用仅用于已受理 FAK 的后续轮询，不增加正常成功 FAK 的提交关键路径调用。未操作 47.238.228.42。
- 回归先失败后通过，完整 Rust 1005 项、严格 Clippy 和默认/ingest 功能组合编译通过；两份独立最终审查通过。沿用本地验证，本轮未运行 CI；全量 rustfmt 检查仍有既有格式差异，新增模块已格式化。没有发测试订单；恢复及缓存/回填已验证，新版本 DELAYED 的自然生产样本尚未出现。

## 8.220.180.39 REST v2 修复部署 — 2026-11-03 16:42 CST

- 修复 `6571a61bd602892a5f7654ab494728c8349302c1` 已推送 main 并本地构建部署，仅更新 8.220.180.39。REST 回填改用 Data API v2 的响应封装、snake_case 字段与 cursor 分页；保留窗口暂存、重复事件去重及原信号有效期。飞书通知新增回填落后超过 120 秒及当前无落后对象提示，发送失败重试。
- 完整 Rust 995 项、SDK data 65 项、通知 Python 30 项和严格 Clippy 通过；两轮独立双人审查通过。默认及 ingest 功能组合编译通过（既有 Side dead-code 警告）；本轮使用本地验证，提交跳过 CI。无迁移、依赖版本变更、资金流或跟单策略变更；SDK 补丁见 `@docs/VENDORED_DEPENDENCIES.md` — “Data API v2 activity pages（OPS-09）”。没有新增交易执行关键路径网络调用。
- 13 个 Linux x86-64/glibc 2.35 程序的格式、提交标记、SHA256 和远端依赖检查通过；发布包 SHA256 `a73076dca7b788624310a9db1024191b026baa545409f24ba7dcb4ae118d2ff0`。切换前在线备份 `polycopy-20261103T084210Z-pre-main-6571a61.sqlite`、停机备份 `polycopy-20261103T084223Z-main-6571a61-stopped.sqlite` 完整性通过，配置归档保留。旧版本 `8bee7c7` 保留为 previous。
- 16:42:47 CST 缓存预热后恢复原运行状态。两个 Leader 的完成游标从旧进度追到 16:42:55，并在 16:43:58 核验时持续推进至 16:43:55（落后 3.28 秒），恢复后 REST 错误 0。补回 11 条历史事件，均因原 5 秒时效规则拒绝；订单尝试仍为 3，没有补发过期订单。
- 引擎 PID 680921、通知 PID 681271，均 active/running、自动重启 0；schema 41、paused=0、未关闭对账事项/规划队列/非零意图预留/未覆盖支出均为 0，缓存年龄 776ms。两名 Leader 配置、环境文件、旧账本指纹不变。
- 通知脚本独立更新并保留原 cursor，旧脚本和游标备份于 `/var/lib/polycopy-engine/deployments/main-6571a61/`；新脚本 SHA256 `e1351ff84b6d4bf659fba164c9c1982c65406daf206239fd9d704404d5a98301`。本地产物 `/Users/karabobo/.local/share/polycopy-artifacts/6571a61-v2/`，匿名核验 `/Users/karabobo/.local/share/polycopy-observations/8.220.180.39/OPS-09-6571a61/`，本地标签 `prod-20261103-6571a61`。
- 本轮未发测试订单；恢复回填与持续推进已实测，新版本自然下单尚无样本。Gamma 只读复查 HTTP 200，WS 未改动。

## 8.220.180.39 开启飞书通知 — 2026-11-03 14:34 CST

- 按用户要求启动 `polycopy-engine-notify`，核验 active/running、PID 664207、自动重启 0；三项飞书凭证均已配置，启动日志无发送或轮询错误。
- 首次运行已初始化通知游标，从当前新账本位置开始监听，不补发历史记录。尚无新事件发送回执，本轮未发送测试消息。
- 跟单引擎保持 active/running、PID 653793；版本、策略、账本和交易开关未改动。

## 8.220.180.39 main 本地构建部署 — 2026-11-03 13:20 CST

- 按用户要求，将 main `8bee7c7c056f53c10913b82baae1867089ed4e74` 在本地构建并部署至 8.220.180.39；相对原 `f5c14f8`，加入 PR #41 的只读 FAK 诊断边界修正、测试及文档，执行策略不变。无新增迁移、依赖或 SDK 源码变更，无新增交易关键路径网络调用。47.238.228.42 未操作。
- Linux x86-64/glibc 2.35 发布构建完成，13 个程序的 ELF、提交标记、SHA256 及服务器动态依赖校验通过；包 SHA256 为 `2a884c2c7922e2b37241244ec9b3774ba6572159abf47fd37b8f4ae323242069`。源码与已通过 991 项本地测试、严格 Clippy 和 PR CI 的 `13c9258` 一致，之后仅整合文档。本轮未重复触发 CI。
- 暂停前保存在线备份 `polycopy-20261103T051942Z-pre-main-8bee7c7.sqlite`，停止服务后保存 `polycopy-20261103T051959Z-main-8bee7c7-stopped.sqlite`，两次完整性检查通过；配置归档及操作记录位于 `/var/lib/polycopy-engine/deployments/main-8bee7c7/`。两名 Leader 策略、运行配置、配置文件及旧账本指纹核验不变，已有订单及交易历史保留。`previous` 保留 `f5c14f8`。
- 暂停预热通过后，13:20:27 CST 恢复部署前的跟单状态。13:20:42 核验：实际进程为新版，PID 653793，active/running，自动重启 0，schema 41，paused=0，未关闭对账事项 0；资金缓存序号 4746、年龄 1141ms，非零意图预留和未覆盖支出均为 0。
- 本地产物：`/Users/karabobo/.local/share/polycopy-artifacts/8bee7c7-main/`；匿名核验：`/Users/karabobo/.local/share/polycopy-observations/8.220.180.39/MAIN-8bee7c7/`；本地发布标签 `prod-20261103-8bee7c7`。本轮未发测试订单；切换后尚无新自然提交，两个 Leader 的新订单与一小时 GTD 行为继续等待实际样本。

## 47.238.228.42 暂停运行待滑点修复部署 — 2026-11-03 13:10 CST

- 按用户要求暂停交易并停止 `polycopy-engine-persistent`；13:10:39 CST 核验 `inactive/dead`、PID 0、paused=1、未关闭对账事项 0、非终态订单尝试 0。版本保留 `014e62a`，未部署或恢复运行；通知服务未操作。
- 写入暂停前已保存并校验备份 `polycopy-20261103T051038Z-pre-pause-slippage.sqlite`；操作记录位于 `/var/lib/polycopy-engine/pause-strict-slippage-20261103T051038Z/`。leader1 仍为 2 美分绝对滑点、0 bps，leader2 和其他配置不变。
- 本会话取整修复提交 `1e5af3b`。整合时确认远端 `f5c14f8` 已包含相同修复及回归测试；合并保留远端后续代码和两台服务器的独立记录。本轮使用本地验证及 `[skip ci]` 提交，不请求 GitHub Actions。

## 8.220.180.39 FUND-12 故障修复与恢复 — 2026-11-03 12:35 CST

- 按用户“检查并修复”的要求部署 `f5c14f8b7a266410b6afb8df0ed5cb7183b51c50`（`codex/deploy-8-latest`，已推送，尚未合并 main）。仅操作 8.220.180.39，47.238.228.42 未改动。
- 修复三处预算读取对合法零支出的误判；FAK 延迟状态或空成交金额进入原有查单恢复，明确无匹配拒绝仍转 GTD；BUY tick 向下取整以遵守原价格容差。账户、两个 Leader、5 USDC／10% 定量、2 美分容差、一小时 GTD、去重、时效和滚动限额保持原配置。
- 回归先复现失败再通过，完整 989 项 Rust 测试、严格 Clippy、默认和独立 ingest 编译通过。全仓格式检查仍有既有差异，起点为 `src/bin/book_sampler.rs`；本次未运行远端 CI。无迁移、依赖或 SDK 源码改动，schema 41 保持。正常提交不新增网络调用，FAK 未确定响应使用已有认证成交查询。
- 首笔旧 FAK 的认证成交查询在提交后 30 分钟内无精确匹配，订单状态接口不可用；两个独立 Polygon RPC 完成区块 96630845–96632046 的精确哈希缺席、非空对照、区块一致性及终局性检查。没有补记或补发该笔，原零支出审计行保留。
- 写前备份 `polycopy-20261103T043137Z-pre-fund12-release.sqlite` 完整性检查通过，配置及 systemd 单元已归档。使用持锁的 `persistent_control cancel-overdue-pre-submit` 关闭唯一已过期、未跨过提交边界的意图；未手改数据库，原旧账本哈希保持。
- 13 个程序全部在本地构建，远端 SHA-256、动态库及无参数探针通过；包 SHA-256 `e652f577e013e2710db252ff90d18da068fb6efa366dcd009c943e85db036f53`。原发布目录保留，`current` 原子切换。暂停预热后确认缓存序号推进，再于 12:35:58 CST 恢复准入。
- 12:36:04 CST 核验 active/running、PID 647390、自动重启 0、paused=0、未关闭对账事项 0；缓存年龄 408ms，序号 3550。配置文件指纹及两名 Leader 数据库策略均保持不变。12:36:20 CST 再核对总预留份数为 0、未覆盖现金占用为 0，日志 ERROR／WARN 均为 0；核验时没有新版本自然提交，未发测试订单。
- 远端操作记录 `/var/lib/polycopy-engine/deployments/fund12-f5c14f8/`；本地匿名记录 `/Users/karabobo/.local/share/polycopy-observations/8.220.180.39/FUND-12-f5c14f8/`；本地产物 `/Users/karabobo/.local/share/polycopy-artifacts/fund12-release/`，本地发布标签 `prod-20261103-f5c14f8`。

## 8.220.180.39 添加 10% 跟随对象并开启跟单 — 2026-11-03 03:37 CST

- 按用户要求开启跟单，并重新启用用户指定的原跟随对象，按其成交份数的 10% 定量、单笔本金上限 5 USDC；原固定金额 Leader 仍使用 5 USDC 本金预算。仅这两个跟随对象启用，其他旧 Leader 保持禁用。
- 两者均 FAK 优先、无成交转一小时 post-only GTD、绝对价差 0.02 USDC、相对滑点 0；同一账户同市场同方向只跟一次；信号及决策窗口 5 秒。各 Leader 每 10 分钟累计上限 25 USDC，共用账户滚动 24 小时 100 USDC 上限，手续费沿用原预留规则。
- 新增比例 Leader 的 `size_ratio=0.1`，`buy_notional_tiers` 与固定份数留空，避免固定金额档位覆盖比例。配置文件、数据库及运行白名单已核验一致；版本仍为 `8e1543a`／schema 41，无重新部署或代码变更。
- 写前一致性备份 `polycopy-20261102T193604Z-pre-add-ratio10-start.sqlite` 完整性检查通过，配置及 systemd 单元已归档。先在数据库副本应用完整配置及运行参数，再使用 `copy_config_apply` 和 `persistent_control reconfigure` 正式应用；原 Leader 配置与账户限额保持原值。
- 暂停启动、认证及资金缓存就绪后，于 2026-11-03 03:37 CST 通过 `persistent_control resume` 开启准入。复核主服务 active/running、PID 581606、自动重启 0、paused=0、未关闭对账事项 0；现金缓存序号 52、年龄 1918ms。启动后已建立 WS 活动连接，9 条超龄回填信号按时效拒绝，核验时未产生订单尝试；未发送测试订单。
- 继续使用 `/var/lib/polycopy-engine/polycopy-20261103.sqlite`，原始旧账本保留。服务器操作记录及配置归档：`/var/lib/polycopy-engine/deployments/add-ratio10-start-20261103/`；本地匿名核验：`/Users/karabobo/.local/share/polycopy-observations/8.220.180.39/add-ratio10-start-20261103/`。

## 8.220.180.39 新 Leader 配置与一小时 GTD — 2026-11-03 03:29 CST

- [PR #40](https://github.com/karabobo/polycopy-engine/pull/40) 的 [CI](https://github.com/karabobo/polycopy-engine/actions/runs/41508841007) 全通过后合并 main，部署提交 `8e1543a93bafb2554f5de15d9f91f4b460450b03`，实现提交 `f73514b`。完整 981 项本地 Rust 测试、严格 Clippy、默认及独立 ingest 编译通过；全仓格式检查存在既有差异，新增代码已格式化。
- 新增可空迁移 0041 `leader_policy.gtd_duration_seconds`，贯通配置、规划快照、执行及面板。设为 3600 时，签名到期时间包含交易所提前过期的 60 秒偏移；已签名订单恢复沿用原到期时间。默认模式和市场结束模式保持，无依赖、SDK 或新增网络调用。
- 全部程序在本地构建，13 个 Linux x86_64／glibc 2.35 程序的校验和、远端动态库和安全探针通过。发布包 SHA-256：`6687a5c966d2e74be94fc63846a6ae863d1ef343c466e648b875fde361325492`；服务器未编译源码。
- 写前一致性备份 `polycopy-20261102T192832Z-pre-config05-8e1543a.sqlite`，完整性检查通过。先在独立副本应用配置并核对全部参数、账户身份及暂停状态，再使用 `copy_config_apply` 与 `persistent_control reconfigure` 应用正式配置，原子切换 `current`。
- 仅启用用户指定的新 Leader，旧 Leader 全部禁用；FAK 优先，未成交后转 post-only GTD，挂单期限一小时。固定本金预算 5 USDC（使用覆盖全部金额的 `fixed_usdc` 单档），绝对价差 0.02 USDC、相对滑点 0；同一市场同一方向只跟一次；信号和决策窗口均 5 秒。
- 账户 24 小时累计下单限额 100 USDC，Leader 每 10 分钟 25 USDC，手续费沿用既有预留规则。调度保持三通道，资金缓存设置保持原值；原账户与凭证未更换，原始旧账本全部表指纹未变。
- 新版暂停预热验证通过：PID 580262、自动重启 0，现金缓存序号 12、年龄 616ms。核验后停止主服务；最终 schema 41、paused=1，交易意图、订单、持仓批次及新事件均为 0，未关闭对账事项 0。没有恢复实盘或发送测试订单。
- 最终新账本完整性备份 `polycopy-20261102T192926Z-config05-verified-8e1543a.sqlite`；服务器记录及配置归档位于 `/var/lib/polycopy-engine/deployments/config05-8e1543a/`。本地匿名核验位于 `/Users/karabobo/.local/share/polycopy-observations/8.220.180.39/CONFIG-05-8e1543a/`；本地产物位于 `/Users/karabobo/.local/share/polycopy-artifacts/8e1543a-config05/`，发布标签 `prod-20261103-8e1543a`。

## 47.238.228.42 leader1 滑点调整为 2 美分 — 2026-11-03 03:35 CST

- 根据用户最新选择，将 leader1 的 `price_tolerance_abs` 从 `0.01` 改为 `0.02`，`price_tolerance_bps` 保持 `0`；leader2 和其余配置不变。数据库副本预演通过后，由 `copy_config_apply` 持锁事务应用并同步配置文件。
- 在线备份 `polycopy-20261102T193425Z-pre-l1-slippage-2c.sqlite`、停机备份 `polycopy-20261102T193441Z-l1-slippage-2c-stopped.sqlite` 均通过完整性检查；除 leader1 滑点及更新时间外，其他数据库字段保持。操作记录位于 `/var/lib/polycopy-engine/config-leader1-slippage-2c-20261103/`。
- 03:35:10 CST 资金缓存就绪后恢复原运行状态；paused=0、未关闭对账事项 0，随后缓存年龄 1438ms。运行版本仍为 `014e62a`，BUY 取整越界修复尚未部署，故本次配置修改不能单独保证严格的 2 美分上限。

## 47.238.228.42 leader1 滑点配置 — 2026-11-03 03:29 CST

- leader1 的 `price_tolerance_abs` 从 `0` 改为 `0.01`，`price_tolerance_bps` 从 `300` 改为 `0`；leader2 仍为 300 bps，leader1 挂至市场结束及其余配置不变。配置文件与数据库已核验一致。
- 修改前备份 `polycopy-20261102T192845Z-pre-l1-slippage.sqlite`；数据库副本预演通过后暂停准入、排空并停止服务，用现有持锁事务工具 `copy_config_apply` 应用。停机备份为 `polycopy-20261102T192902Z-l1-slippage-stopped.sqlite`，两份备份完整性检查通过。除 leader1 的两项滑点字段及策略更新时间外，停机前后数据库表指纹一致。
- 原版本 `014e62a` 重新启动，缓存就绪后于 03:29:20 CST 恢复原运行状态；paused=0、未关闭对账事项 0，随后缓存年龄 1431ms。操作记录保存在 `/var/lib/polycopy-engine/config-leader1-slippage-20261103/`。
- 排查发现现有 BUY 定价会向上取整，FAK 和后续 GTD 可因此超过配置滑点。上述操作只更新配置，严格买入上限的代码修复尚未部署。已有意图的策略快照和已有订单未改写。

## 47.238.228.42 TEST-02 并发资金拒绝修复 — 2026-11-03 03:08 CST

- [PR #39](https://github.com/karabobo/polycopy-engine/pull/39) 在 [PR CI](https://github.com/karabobo/polycopy-engine/actions/runs/41505391512) 全通过后快进合并 main，部署提交 `014e62a531ca16b8d1637d573a515ad66049b108`；[main CI](https://github.com/karabobo/polycopy-engine/actions/runs/41506426325) 也全部通过。
- BUY 因可用资金耗尽或预算取整而得到零数量时，仅拒绝该意图，不再误建对账事项、触发账户熔断并阻止已预留资金的并发订单。余额查询失败、真实持仓差异和不确定提交仍走原有对账规则。无迁移、依赖或 SDK 变更，不增加关键路径网络请求。
- 确定性交错在修复前 10/10 复现原失败；修复后原 A05 和新增回归组各重复 100 次，共 400 次测试执行通过。完整 975 项 Rust 测试、严格 Clippy 和新增测试格式检查通过；全仓格式检查仍存在既有差异。
- 在本地从 main 的确切提交构建 Linux x86_64／glibc 2.35 产物；13 个程序架构、校验和、远端动态库及无参数 `lock_probe` 探针全部通过。发布包 SHA-256：`f6bb1aca1a6d0451d6cd74968935a2f47d946e5c3429625abf4326055e39785a`；服务器未编译源码。
- 切换前保存在线备份 `polycopy-20261102T190718Z-pre-test02.sqlite`，暂停准入、排空并停止后保存 `polycopy-20261102T190719Z-test02-stopped.sqlite`，均在服务器备份目录且完整性检查通过。配置归档及各阶段记录位于 `/var/lib/polycopy-engine/deployments/test02-014e62a/`；上一版本 `0998c23` 保留。
- 暂停预热时验证新进程资金缓存会话已建立、序号推进，五张配置表和配置文件指纹不变，七张交易记账表指纹不变。03:08:11 CST 恢复部署前的跟单运行状态。
- 03:09:03 CST 复核：主服务 active/running、PID 2151336、自动重启 0；paused=0、未关闭对账事项 0、非终态订单尝试 0、schema 40；缓存序号 89398、年龄 2212ms；通知服务 active。账户、跟随对象、定量、策略及调度配置均未修改，未发测试订单。
- 本地产物位于 `/Users/karabobo/.local/share/polycopy-artifacts/014e62a-test02/`，本地发布标签为 `prod-20261103-014e62a`。测试复现与处理规则见 `@docs/CONCURRENT_EXECUTION.md` — “并发资金耗尽的局部拒绝（TEST-02）”。

## 8.220.180.39 最新版安装与新账本 — 2026-11-03 02:50 CST

- 按用户要求部署本轮核对的最新 main `62583fcea1111e6d3282fa65935caa5b25b79643`；[该提交 CI](https://github.com/karabobo/polycopy-engine/actions/runs/41501595850) 全通过。包含 FUND-11 资金确认修复、PERF-08 规划与派发改进及此前金额分档、市场结束期限支持。
- 全部构建在本地完成；13 个 Linux x86_64／glibc 2.35 程序的校验和、远端动态库和无参数 `lock_probe` 探针通过。发布包 SHA-256：`425a8d9bd7cf32d51d9ac9a4f45e8b176d2940221a506227991ffa126fdfbbd1`；`current` 已原子切换，旧 `9d39bc7` 发布目录保留。
- 沿用原账户及凭证，新建 `/var/lib/polycopy-engine/polycopy-20261103.sqlite`（schema 40）；原 `/var/lib/polycopy-engine/polycopy.sqlite` 继续保留，全部数据库表指纹未变。写前一致性备份 `polycopy-20261102T184551Z-pre-new-ledger-62583fc.sqlite` 完整性通过，配置与 systemd 单元同时归档。
- 最初以原配置完成新账本初始化，保留暂停进行加载及认证核验：PID 574078、自动重启 0，资金缓存序号 7、快照年龄 1949ms。其后按用户“不用老的leader”的补充要求，使用 `copy_config_apply` 将旧 Leader 全部禁用；未创建交易意图、订单、成交或持仓记录。
- 最终核验：启用 Leader 0、paused=1，全部六个项目服务／定时器停止。用户已指定新的跟随对象及 FAK 优先、GTD 一小时、固定 5 USDC、最高 2% 滑点要求；去重范围、信号时效与累计限额待确认。当前版本仅支持默认约 200 秒或市场结束期限，且价格步长取整须单独核验严格滑点上限，新策略尚未配置完成。
- 主服务、对账和通知读取新账本路径；通知使用新的 `polycopy-engine-notify-20261103` 状态目录，盘口采样使用 `samples-20261103.sqlite`，原通知游标和采样数据保留。新增 systemd drop-in 的语法校验通过；没有启动通知、采样或真实跟单。
- 服务器操作记录及配置归档：`/var/lib/polycopy-engine/deployments/main-62583fc-new-ledger/`；本地匿名核验：`/Users/karabobo/.local/share/polycopy-observations/8.220.180.39/main-62583fc-new-ledger/`；本地产物：`/Users/karabobo/.local/share/polycopy-artifacts/62583fc-8-latest/`。旧账本未迁移，既有本地原始备份保留。

## 47.238.228.42 FUND-11 资金确认修复 — 2026-11-03 02:20 CST

- [PR #38](https://github.com/karabobo/polycopy-engine/pull/38) 在 [PR CI](https://github.com/karabobo/polycopy-engine/actions/runs/41497873323) 全通过后快进合并 main，部署提交 `0998c23d8237becb8c2335845575d8b90b7218fc`。本地完整 972 项 Rust 测试、严格 Clippy 通过；全仓格式检查存在既有差异，新增测试已格式化。
- [main CI](https://github.com/karabobo/polycopy-engine/actions/runs/41498949186) 首次运行中，共享资金并发测试 `a05_shared_cash_cannot_be_spent_twice` 出现提交计数 0／预期 1；失败任务复跑后全通过。本地单项连续 30 次及整组 5 次（85 项）均通过；未更改测试断言，原因尚未复现，后续定位见 `@PLAN.md` — “Current work”的 TEST-02。
- GTD 后台资金确认改查无代币筛选的完整分页认证历史，核对本订单 maker 明细，修复互补代币成交漏查。FAK 查询、资金准入及策略不变；无迁移、依赖或 SDK 修改，不增加下单关键路径网络请求。
- 全部构建在本地完成，服务器只接收已校验产物。13 个 Linux x86_64／glibc 2.35 程序的校验和、动态库与无参数 `lock_probe` 探针通过；发布包 SHA-256：`dd52d18490710967bcb6454c21f79c5a7a0c2b6844fa1b49b4ddd980650fda68`。
- 暂停前在线备份 `polycopy-20261102T182005Z-pre-fund11.sqlite`，暂停、排空并停止后的备份 `polycopy-20261102T182006Z-fund11-stopped.sqlite`，均保存于服务器备份目录并通过完整性检查。配置归档、指纹及各阶段记录保存在 `/var/lib/polycopy-engine/deployments/fund11-0998c23/`；旧发布目录保留。
- 暂停预热时，正常后台流程确认三笔历史 GTD 支出 9.7971、2.0629、14.588 USDC，合计 **26.448 USDC**；后续快照序号 88084 高于确认门槛 88083，三笔资金均完全覆盖，重复扣留归零。七张交易记账表指纹未变，未手工释放资金或发送测试订单。
- 02:20:52 CST 恢复部署前的跟单状态。02:22:03 CST 核验：主服务 active/running、PID 2150349、自动重启 0；paused=0、未关闭对账事项 0、schema 40；余额及可用资金均为 **31.702674 USDC**，额外占用 0、快照年龄 1439ms；通知服务正常。
- 五张配置表和配置文件指纹前后一致：Leader1 新 GTD 至市场结束；Leader2 固定 10 份／200 秒；金额分档未启用。账户、跟随对象、调度与执行配置均未更改。
- 本地产物：`/Users/karabobo/.local/share/polycopy-artifacts/0998c23-fund11/`。发布规范已同步为本地构建、显式选择上传服务器。

## 47.238.228.42 PERF-08 启动并恢复跟单 — 2026-11-03 01:30 CST

- 按用户“开启运行”要求，在 `b33f988` 上启动引擎并恢复现有配置下的 Leader1、Leader2 跟单；无重新部署、迁移或策略变更。
- 启动前持引擎锁确认暂停来自 Leader2 调查、未关闭对账事项及非终态订单尝试均为 0。保存一致性备份 `polycopy-20261102T172948Z-pre-perf08-resume.sqlite`，完整性通过。
- 先保留暂停启动；新进程 PID 2148329、可执行文件对应 `b33f988`，资金缓存使用新会话，快照序号持续推进。缓存就绪后，于 01:30:09 CST 通过 `persistent_control resume` 解除暂停。
- 初次核验：服务 active/running、自动重启 0、paused=0、未关闭对账事项 0；缓存年龄 2496ms。五张配置表及配置文件指纹未变。Leader1 挂至市场结束；Leader2 固定10份／200秒、允许同方向重复、无最小量过滤；金额分档仍未启用。
- 操作记录保存在 `/var/lib/polycopy-engine/deployments/perf08-b33f988/` 的 `resume-before.json`、`warmup.json`、`resume.log`、`resumed.json`；仅恢复服务与准入，未发送测试订单。

## 47.238.228.42 PERF-08 部署（保留调查暂停） — 2026-11-03 01:20 CST

- 按用户“合并并部署”要求，PR #37 快进合并 main，部署提交 `b33f988c2412008ba80265107e1b34474ec9c2a7`；实现提交为 `fb17f5d`。[PR CI](https://github.com/karabobo/polycopy-engine/actions/runs/41483101710) 和 [main CI](https://github.com/karabobo/polycopy-engine/actions/runs/41487769168) 全部通过。
- 规划采用最多 16 个事件／10ms 软预算的短批次，先派发已就绪任务，并持续处理积压；新增匿名规划／派发计时。9 项新增回归、完整 968 项本地测试及严格 Clippy 通过。无资金策略、迁移、依赖、SDK 或关键路径网络请求变更。
- 按精确提交构建 Linux x86_64／glibc 2.35 产物，13 个程序架构、校验和、动态库及无参数 `lock_probe` 探针均通过；发布包 SHA-256：`8d0caa4b008d6e74b90da6765986d9ae23c247f30dff0bf4fe9eaccbd92494bd`。首次本地构建因 Documents 输出目录消失而失败，改用独立本地目录重建成功，未使用失败产物。
- 切换前持引擎锁保存一致性备份 `polycopy-20261102T170710Z-pre-perf08.sqlite`，完整性通过、schema 40、模式 0600；SHA-256：`4d7eb80374d50930c203a42627a86cfbfa4e6dd1b5a508717a24a563d7b1fd9e`。配置与 systemd 单元归档保存在本次部署目录。
- 01:20:51 CST 原子切换 `current`；旧 `be849ee` 发布目录保留。切换前后全部 45 张数据库表及配置文件指纹一致。Leader1 至市场结束、Leader2 固定10份／200秒、金额分档未启用，调度与执行配置均未改动。
- 部署后主服务保持调查暂停后的停止状态（MainPID 0、status 21、paused=1），未关闭对账事项及非终态订单尝试均为 0；通知服务运行，PID 2118501、自动重启 0。未启动或恢复交易，也未发送测试订单。程序安装与加载探针已验证，尚无新版本运行或延迟改善样本。
- 服务器记录：`/var/lib/polycopy-engine/deployments/perf08-b33f988/`。本地发布包：`/Users/karabobo/.local/share/polycopy-artifacts/b33f988-perf08/`。部署元数据、匿名计数和案例 SHA256 指纹：`/Users/karabobo/.local/share/polycopy-observations/47.238.228.42/PERF-07/`。原 Documents 目录部分状态文件缺失，基线由服务器只读聚合重建，旧资料保留。
- 原定时观测任务 `47-238-228-42` 在应用中不存在，更新返回失败，未重新创建。已保存的基线为 528 次首次执行、35 次提交均含计时、0 个 >800ms 首次调用、3 个双提交案例；后续恢复观测时需区分 PERF-08 前后样本。

## 47.238.228.42 leader2 信号密集与主动暂停 — 2026-11-02 23:40 CST

- 用户追问恢复后 leader2 跟单量。23:38:12–23:38:48 共 26 个新意图实际成交，对应 26 个不同 Leader 交易哈希；事件发生时间为 23:38:10–23:38:48。没有证据表明同一意图重复提交或停机历史任务集中执行。
- 每个 Leader 信号为 2.631579 份、约 1.631579 USDC，原策略固定跟 10 份，`allow_repeated_market_direction=true`、`min_leader_trade_size=0`，无单 Leader 滚动预算，金额分档未启用。故密集独立小额信号逐笔触发较大跟单；26 笔计划本金合计 166.40 USDC，现金流水记录本金 166.399974 USDC，实际确认份数合计 264.126954（FAK 的 USDC 定量与实际成交价格决定最终份数）。
- 当时信号共 918 个：399 个 REST 回填、519 个 WS 信号；拒绝原因统计为 399 个信号超龄、484 个可用资金不足，另 9 个超过决策截止时间，26 个完成。历史回填的超龄信号未下单。
- 先保存完整性通过的 `polycopy-20261102T154040Z-leader2-burst.sqlite`，再暂停新任务准入，保留所有成交和账本。暂停原因 `investigate leader2 signal burst after recovery; preserve all orders and ledger`。没有自动调整 Leader 配置或恢复执行。
- 本次恢复的是整个账户服务，leader2 同时恢复；用户尚未指定并启用金额档位。后续需按用户确定的过滤、分档或额度配置处理，不能把原配置未变解释为成交频率会保持不变。PERF-07 观测任务已更新主动暂停基线。

## 47.238.228.42 结算对账与恢复 — 2026-11-02 23:38 CST

- 按用户“检查并修复”要求，核对 11:59 CST 的 GTD 结算熔断。该订单部分成交 14.13 份、支出 0.86193 USDC；认证成交历史的按代币及无代币过滤查询均返回同一笔 Maker／Confirmed 记录。两家独立 Polygon RPC（PublicNode、dRPC）给出相同的订单哈希日志及成功回执，数量与支出一致。
- 对账前备份 `polycopy-20261102T153544Z-pre-settlement-55.sqlite`，完整性通过。先在数据库副本执行现有 `persistent_control reconcile-fill 55`，核对结果后在正式数据库执行；成交记账、预留和案件关闭由工具事务完成。未手改数据库，未重提订单。
- 核验：尝试 finalized、已记账 14.13 份，意图 partially_filled；资金预留实际本金 0.86193 USDC；未关闭对账事项 0、未完成订单尝试 0，配置哈希不变。先保留熔断启动并等待新进程的资金缓存就绪，再恢复执行。
- 23:38:14 CST 恢复运行，PID 2145513，单引擎 active/running、自动重启 0；随后复核缓存刷新正常，通知服务 active，无暂停和未关闭对账事项。
- 当前仍为 `be849ee`／schema 40，leader1 挂至市场结束、leader2 默认 200 秒、金额分档未启用。没有部署交易逻辑变更或放宽结算证据规则。
- 当前订单查询接口已返回 404，认证历史及链上证据仍可核实成交；无法据现在的返回重建停机时缺失的具体结算字段。发现的 LIVE 查询条件经核对不能直接解释终态结算熔断，未把该假设作为生产补丁。
- 证据与工具日志保留在服务器 `/var/lib/polycopy-engine/diagnostics/settlement-55/`、`/var/lib/polycopy-engine/settlement-repair-55/`；本地匿名核验结果在 `/Users/karabobo/Documents/server-observations/polycopy-engine/47.238.228.42/SETTLEMENT-55/`。PERF-07 已更新恢复基线，继续只读观察。

## 47.238.228.42 leader1 挂单至市场结束 — 2026-11-02 17:05 CST

- 程序 `be849ee9ab93c6c9ececa2954ac8864e9204549f` 已合并 main 并安装、选择为 current；schema 40。仅 leader1 的 `gtd_expiry_mode=market_close`，leader2 保持 NULL／200 秒；配置文件与数据库一致。
- 959 项完整 Rust 测试、严格 Clippy、默认及 ingest 编译通过；13 个 Linux 程序校验和、安全探针通过。此次未取得远端 CI 结果，未发送实盘测试单。
- 写前完整性备份 `polycopy-20261102T090320Z-pre-market-close.sqlite` 已校验；对照备份确认其余策略、账户、调度、资金配置、旧意图及订单、熔断和对账记录未变。
- 原计划先预演，但 systemd 环境变量优先级使首次成功调用指向正式数据库，该调用完成了授权的配置变更。改用进程级显式环境覆盖后，在独立副本补做验证并完成全部数据比对。保留操作日志与备份，不将其描述为先预演后应用。
- 服务保持停止，原结算熔断和 1 项未关闭对账事项保留。新模式仅作用于新意图，旧签名订单不变。资金记账、第三方源码及依赖未变。
- 记录目录：`/var/lib/polycopy-engine/config-preview-market-close-be849ee/`；本地核验：`/Users/karabobo/Documents/server-observations/polycopy-engine/47.238.228.42/CONFIG-04-be849ee/`。期限语义与新增 Gamma 查询见 `@docs/LEADER_ORDER_EXPIRY.md` — “市场时间”和“执行与恢复”。

## 47.238.228.42 金额分档功能部署（配置未启用） — 2026-11-02 06:24 CST

- `main` 已快进合并金额分档提交 `a4204eee29dcef27c97d60ab928e206e2bc2a155`，同时纳入已部署的分段计时及相关记录；PR #36 已被 GitHub 标记为合并。
- 验证：955 项完整 Rust 测试、严格 Clippy、默认及独立 ingest 编译通过；[main Linux CI](https://github.com/karabobo/polycopy-engine/actions/runs/41356475327) 全部门禁通过。13 个 Linux x86_64／glibc 2.35 程序的校验和、远端动态库和安全探针通过。发布包 SHA-256：`1eaa752c3507d9e64b72ee08a023f15ce704156bd46a451d3d4e288eb66c7873`。
- 在线备份：`polycopy-20261101T221906Z-pre-tier-a4204ee.sqlite`；配置归档：`polycopy-20261101T221906Z-pre-tier-a4204ee-config.tar.gz`；暂停并停止服务后的备份：`polycopy-20261101T222444Z-tier-stopped.sqlite`。数据库备份均通过完整性检查，保存于服务器 `/var/lib/polycopy-engine/backups/`。
- 06:24:44 暂停准入、确认无未完成订单尝试和待对账事项后停止服务；06:24:50 切换版本，启动时应用迁移 0039；新进程的资金缓存就绪后恢复原执行状态，06:24:56 完成。上一版本 `887b0b7` 保留。
- schema 38 → 39 仅新增可空的 `leader_policy.buy_notional_tiers_json`，全部为 `NULL`，金额分档未启用。配置文件和五张配置表的原有字段哈希前后相同，账户、跟随对象、定量、策略、调度和执行配置保持原值。
- 06:25 复核：单引擎 PID 2134153，`active/running`，自动重启 0；通知服务运行，缓存快照年龄 1520ms、无刷新失败，无暂停或未关闭对账事项。未发送测试订单，尚无自然成交验证分档行为。
- 资金记账和调度模式不变，未登记共享资金或启用现金切换；选档不新增网络调用。与服务器原版本相比，本次无第三方源码或依赖／锁文件变更。
- 延迟观测继续，当前版本已在观测任务中更新，期限仍为 2026-11-05 05:09 CST。服务器操作记录：`/var/lib/polycopy-engine/deployments/tier-a4204ee/`；本地校验记录：`/Users/karabobo/Documents/server-observations/polycopy-engine/47.238.228.42/CONFIG-03-a4204ee/`。

## 47.238.228.42 分段计时部署 — 2026-11-02 05:09 CST

按用户要求部署分段计时，并继续观察首次提交长尾及 FAK 转 GTD 的具体耗时来源。

- 部署提交：`887b0b7c7514ef81da7d325ed4a29272811ae705`，分支 `codex/latency-stage-observation`，[PR #36](https://github.com/karabobo/polycopy-engine/pull/36) 保持草稿，未合并 main。
- 验证：938 项引擎测试、167 项 SDK 测试、5 项 Python 观测测试通过；严格 Clippy、默认及独立 ingest 编译通过；[Linux CI](https://github.com/karabobo/polycopy-engine/actions/runs/41350044507) 全部门禁通过。全仓格式检查的既有差异记录于 `@docs/VENUE_CASH_CACHE_IMPLEMENTATION.md` — “分段计时与观测部署（PERF-07）”。
- 本地按精确提交构建 Linux x86_64／glibc 2.35 发布包；13 个程序校验和、架构、远端动态库及无参数 `lock_probe` 安全探针全部通过。发布包 SHA-256：`fa518a27e5ec0a32ed96383c251f5ff969fc88cbd6205a175cb2c49f38673adc`。
- 部署前一致性备份：`polycopy-20261101T210314Z-pre-perf07-instrumentation.sqlite`；暂停并确认无非终态尝试、无未关闭对账案件后，再保存 `polycopy-20261101T210909Z-perf07-stopped-before-switch.sqlite`；两份均为 schema 38、完整性检查通过。
- 05:08:53 CST 暂停准入并停止主服务；05:09:21 原子切换 `current` 至新版本；确认新进程会话的资金缓存快照就绪后恢复原执行状态，05:09:27 完成。前一版本 `f6079a6` 保留，无数据库迁移。
- 配置文件及 `accounts`、`leader_config`、`leader_policy`、`persistent_execution_config`、`execution_schedule` 的哈希部署前后相同。保持账户、策略、通道数、执行开关和服务配置；交易、资金及重试逻辑未改，热路径未新增网络调用。
- 05:13 CST 复核：单引擎 `active/running`，PID 2132576，自动重启 0；现金缓存序号从 77989 推进至 78078，快照年龄 492ms，无刷新失败记录；无暂停、无未关闭对账案件，订单尝试仍为已终结 36／拒绝 7。
- 此时尚无部署后的自然下单样本，因此尚未确认两类长尾的具体来源。已开启每 30 分钟的只读观测，取得新证据时汇报，最晚观察至 2026-11-05 05:09 CST；不发送测试订单，不自动部署性能修复。
- 服务器操作记录位于 `/var/lib/polycopy-engine/deployments/perf07-887b0b7/`；本地部署和匿名计时记录位于 `/Users/karabobo/Documents/server-observations/polycopy-engine/47.238.228.42/PERF-07/`。观测方法见 `@docs/VENUE_CASH_CACHE_IMPLEMENTATION.md` — “分段计时与观测部署（PERF-07）”。

## 47.238.228.42 部署状态核对 — 2026-11-02 04:27 CST

通过 SSH 别名 `ali-47` 在 04:25–04:27 CST 只读核对。各服务器的部署状态分别记录；`8.220.180.39` 当前已停机归档，本次未更改服务器服务、配置或数据库。

| 项目 | 核对结果 |
| --- | --- |
| 安装版本 | `f6079a6d7f454bb471a75c065f602bc1487ca541`；`current`、COMMIT 及主进程可执行文件指向一致；13 个程序的 SHA256SUMS 全部通过 |
| 与远端 main 的差异 | 远端为 `63dee8b`；从 `9d39bc7` 到部署版本，以及从部署版本到 main，差异均为 Markdown 文档，执行代码一致 |
| 主引擎 | 单一进程，`active/running`；自 2026-10-31 20:02:18 CST 启动，自动重启次数 0，运行用户 `polycopy-engine` |
| 交易配置 | 执行开关开启，无熔断暂停记录；`fak_first_v1`，启用的跟随对象 2 名 |
| 数据库及调度 | 独立账本 `/var/lib/polycopy-engine/polycopy.sqlite`，schema 38，`quick_check` 通过；调度为 `hash_mod_lane_count`、版本 1、通道数 1 |
| 资金缓存 | 已启用；刷新间隔 2 秒，最大有效期 10 秒；两个样本的序号从 77019 增至 77043，快照年龄为 1559／2744 毫秒，余额及授权额度快照、会话均存在，无失败时间记录 |
| 共享资金／增强调度 | 共享资金登记数 0；`max_inflight_orders = NULL`，FUND-06 现金切换与 PERF-03 增强调度均未启用 |
| 执行与对账 | 43 次订单尝试：`finalized` 36、`rejected` 7；89 个意图：完成 31、拒绝 53、取消 5；未关闭对账案件 0 |
| 缓存支出记录 | 保留 31 条，其中完全确认 29、未完全确认 2；对应订单尝试均为 `finalized`，不计作未完成订单 |
| 辅助服务 | 通知 `active/running`，自 2026-10-31 19:30:48 CST 启动，自动重启次数 0；独立的 `polycopy-pmwallets-shadow` 为 `inactive/dead` |
| 历史备份与磁盘 | 账本备份 3 份；磁盘占用 12%，可用约 33 GiB |

最近订单尝试创建于 2026-11-02 01:11:38 CST，最近更新时间为 01:13:59 CST。
现有 `deploy/` 远程发布、备份、工具链及安装脚本仍固定连接别名
`aliyun-8-220-180-39`；本次只更新部署状态及文档中的主机区分，未修改脚本目标。

## 8.220.180.39 停机与本地归档 — 2026-11-02 04:15 CST

服务器 `8.220.180.39`（`aliyun-8-220-180-39`）：按用户要求停止该服务器服务，将需要保留的数据和配置备份到本地并校验后，清理旧编译目录；暂不重新部署。

- 已停止全部 6 个项目服务／定时器，无残留项目进程；`current` 仍指向 `9d39bc759d9631cabc4accfcf7ab4b1cbef47f83`。
- 最终一致性账本备份为 `polycopy-20261101T200811Z-stopped-local-archive.sqlite`，schema 38，完整性检查通过。
- 本地归档目录：`/Users/karabobo/Documents/server-backups/polycopy-engine/20261102-040759-CST/`，仅当前用户可访问。归档包含原始账本、全部历史备份、配置与凭证、通知状态、盘口采样、诊断资料、各版本源码及可执行程序、systemd 配置和项目日志；排除可重建的编译缓存及服务器工具链缓存。
- 归档包 `polycopy-engine-offline.tar.gz` 为 843,144,927 字节；SHA-256 为 `8048ef91cbb81a60271af54db66e47b008d9eb3b927b4ab117832435ac4141d6`。本地逐文件校验通过：3,964 个条目、3,357 个文件；56 份 SQLite 数据库的完整性检查全部通过。
- 校验完成后删除 9 个旧版本及 1 个历史诊断目录中的 `target/`，共释放 10,968,948,736 字节（约 10.2 GiB）。保留当前 `9d39bc7` 和前一版本 `834ae93` 的程序目录，以及全部版本源码、原始账本、配置、备份、诊断证据和服务器工具链。
- 清理后再次校验保留的 3,229 个文件，内容未变；当前版本程序清单校验通过。磁盘占用由 81% 降至 56%，可用空间约 17 GiB；全部项目服务／定时器保持停止。
- 服务器归档和清理记录保留在 `/var/backups/polycopy-engine/offline-20261101T200759Z/`；本地同时保存文件清单、校验报告及清理结果。后续重新部署沿用原账户、另建新账本；本轮未创建新账本。

## 部署状态核对 — 2026-11-02 03:55 CST

服务器 `8.220.180.39`（`aliyun-8-220-180-39`）。核对窗口为北京时间 03:53–03:55；通过服务器进程、安装清单和只读数据库查询核实。

| 项目 | 当前状态 |
| --- | --- |
| 安装版本 | `9d39bc759d9631cabc4accfcf7ab4b1cbef47f83`；`current`、COMMIT 清单及主进程可执行文件指向一致，13 个程序的 SHA256SUMS 校验全部通过 |
| 主服务 | `active/running`，单一引擎进程；自 2026-10-31 03:52:04 CST 启动后自动重启次数为 0 |
| 交易状态 | 保持暂停；熔断暂停记录自 2026-10-30 02:29:49 CST 保留 |
| 资金缓存 | 已启用，刷新间隔 2 秒，快照最大有效期 10 秒；正在暂停预热 |
| 数据库 | schema 38；持久化执行通道数为 3 |
| 共享资金／FUND-06 | 代码已安装；已登记共享资金的账户数为 0，现金切换未启用 |
| PERF-03 | 代码已安装；`max_inflight_orders = NULL`，增强调度未启用 |
| 恢复与资金预留 | 未关闭对账案件 0，资金缓存待扣支出记录 0；全部订单尝试为 `finalized` 或 `rejected` |
| 辅助服务 | 通知与盘口采样均为 `inactive/dead` |

缓存采样：03:54:39 的已应用序号为 77570、快照年龄 248 毫秒；03:55:16 的序号为
77586、快照年龄 1032 毫秒。两次均有余额、授权额度和进程会话；序号持续推进。
最近失败记录时间为 2026-11-01 02:20:48 CST，后续已有成功快照；该记录仍保留在诊断字段中。
最近订单尝试创建于 2026-10-30 00:43:10 CST，早于暂停时间。保留的 1 条历史
`partially_filled` 意图没有非终态订单尝试或未关闭对账案件。

本次操作为只读核对及文档更新。
仓库 `main` 已包含 `63dee8b` 文档提交；从部署版本到该提交的差异均为 Markdown 文档，
服务器版本标识继续记录为 `9d39bc7`。
