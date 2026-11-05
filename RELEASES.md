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

## 9d39bc7 — 2026-10-31 03:53 CST (paused cache warmup verified; trading not resumed)

- Owner authorized PR/CI/merge and controlled deployment while retaining the
  paused fuse. PR #35 merged as `9d39bc759d9631cabc4accfcf7ab4b1cbef47f83`;
  all CI gates passed, including the real child-process startup test on Linux.
  Local validation: 935 tests, strict Clippy and release compilation passed.
- Built the exact merge commit locally for Linux x86_64/glibc 2.35. Uploaded
  13 binaries and retained COMMIT/SHA256SUMS; all remote checksums and safe
  lock_probe execution passed. Release copy_persistent contains no debug-host
  override string. No server compilation or new migration.
- Pre-deploy backup: `polycopy-20261030T194614Z-pre-fund10-paused-startup.sqlite`,
  schema 38, integrity ok. Cache configuration remains enabled, refresh 2s,
  maximum age 10s. No strategy, leader, runtime-limit or fuse changes.
- Atomically switched current and started persistent. Executable resolves to
  this release, service active, same PID throughout checks, zero restarts.
  Startup logs explicitly confirm cache warmup while ingestion/execution wait
  for explicit resume.
- Four samples from 03:52:24 through 03:52:54 CST: applied snapshot sequence
  advanced 10 -> 15 -> 19 -> 24. Observed snapshot ages 352–1646 ms; balance and
  allowance present, process session present, last failure empty. Fuse stayed
  paused, intent/attempt counters unchanged, no pending spends or open cases.
  Financial/config tables compared against backup with no row differences;
  SQLite quick_check passed.
- Notifier and book sampler remain stopped. No trading resume, PERF-03
  activation or measured BUY latency benefit. Cache is operational in paused
  warmup; the next separately authorized step is trading resume and observation.

## 834ae93 — 2026-10-31 03:25 CST (FUND-10 staged; trading remains paused)

- Owner approved controlled deployment/cache validation without trading resume.
  Built reviewed main `834ae93a202c685f4db9bc213914f730c996cf2c` locally with
  locked all-feature Linux x86_64/glibc 2.35 settings; no server compilation.
- Uploaded all 13 binaries with retained COMMIT/SHA256SUMS; server checksums and
  the no-argument lock_probe execution passed. Atomically switched current.
- Pre-migration backup: `polycopy-20261030T192232Z-pre-fund10-0038.sqlite`,
  schema 33, integrity ok. Rehearsed config apply on an isolated copy first:
  no differences in original table columns. Applied additive migrations
  0034–0038 and enabled venue cash cache (2s refresh, 10s maximum age) using
  copy_config_apply with the engine lock. Original leaders, policies, runtime
  limits and fuse retained. No shared-funding enrollment or RPC activation.
- **Startup validation blocked:** the existing `ensure_fuse_clear` call in
  copy_persistent precedes cache worker initialization. Starting with the
  operator fuse paused exits before creating any cache state. The worker-level
  paused-fuse test does not validate this startup path. No fuse was cleared.
- Persistent service remains stopped; notifier and book sampler were not
  started. Cache is configured but not initialized, healthy or operational.
  No trading was resumed and no latency benefit was measured. Next work is a
  separately reviewed startup path that permits cache warmup while admission
  remains paused, not removal of the financial safety gate.
- Local protected preparation files and apply logs remain in the server's
  `fund10-preflight-20261031` directory under the ledger directory. No credentials
  or order artifacts were added to Git. Do not restore the old schema backup
  over subsequent trading; no database rollback was performed here.

## e47e223 — 2026-10-26 14:13 (`main` through PR #28; trading resumed)

- **Authorization and source:** owner explicitly authorized deployment and
  trading resume. Deployed reviewed main
  `e47e2234fb94b76c8433474e877dc0d0dea48e4d`; its CI passed before deployment.
  PR #28 validation included 812 all-feature Rust tests, strict Clippy and the
  standalone ingest check. This operation changed no application code.
- **Installed scope:** shared-funding support and operator tools, FAK fallback
  pricing, optional direct post-only replacement, durable signal-group claims,
  three independent Activity WS connections, immediate runner wakeups and wait
  diagnostics. Installation does not activate every optional path: the account
  remains unenrolled in shared funding, its strategy override remains NULL, and
  existing per-leader strategy/risk settings and venue-balance reads remain in
  use. Signal and funding RPC settings remain unset; extra signal-group members
  stay unconfirmed and pending execution is not enabled.
- **Build/install:** the reviewed remote-release script built the exact commit
  with locked all-feature release settings in 14m 07s. Required Linux ELF
  binaries, source/build provenance and the canary binary's embedded commit were
  checked; the canary was not run. Both `current` and the live engine executable
  resolve to the exact release directory. Local tag: `prod-20261026-e47e223`.
- **Backup and migration:** before starting, the stopped database passed integrity
  checks and had no unfinished attempts, pending/in-progress intents, open cases
  or fuse. A consistent mode-0600 backup remains at
  `/var/lib/polycopy-engine/backups/polycopy-20261026T055733Z-pre-main-e47e223.sqlite`;
  configuration/unit backups are in the root-only
  `/var/lib/polycopy-engine/backups/pre-main-e47e223-config` directory.
  Startup applied additive migrations 0027–0033, upgrading schema 26 to 33;
  migration failures remain zero and the live database quick check returned OK.
- **Resume and observation:** service started at 14:13:30 CST. Through 14:20 CST,
  one engine process, zero automatic restarts, no open reconciliation cases or
  fuse, no duplicate event intents or group claims, and no queue drops or
  aggregate WS gaps were observed. One WS connection hit its no-data deadline
  and reconnected while the other two stayed connected. REST received three
  HTTP 429 responses, then recovered: both enabled leader cursors reached
  14:20:55 CST. These upstream interruptions remain observation findings rather
  than a claim of uninterrupted per-connection delivery.
- **Preserved configuration:** public environment, trading configuration and
  service-unit checksums match the backups. Original account, leader policy and
  schedule fields match the database backup; persisted lane count remains 3.
  Notifier and sampler remained running without a restart. No financial gate
  was cleared, no manual/canary order was placed and no old obligation was
  skipped.
- **Evidence boundary and rollback:** 81 historical catch-up intents were
  rejected for exceeding signal-age policy without new order attempts. No new
  live fill or execution timing sample was observed during this window, so
  live-fill correctness and latency gains are not newly demonstrated. The old
  release is retained; an old-binary rollback after these migrations requires
  the documented database recovery procedure, preserving any post-backup
  financial activity rather than blindly restoring the old snapshot.

## a877a79 — 2026-10-24 11:55 (`main`, PR #13)

- **Authorization and baseline:** owner authorized deployment after PR #13
  merged. Live checks found the previous `a2e908b` engine already running with
  admission allowed; the earlier paused-installation record was historical.
- **Change:** application-layer account identity verification now consumes the
  authenticated venue identity; the venue no longer depends on the application
  ledger. Signed-envelope imports use the venue contract. Call order, signature
  mapping, order forms, financial accounting and runtime configuration are
  unchanged. No added hot-path network call or vendor semantic change.
- **Build/install:** native Linux all-features locked release build completed
  in 9m 45s. Required ELF binaries and the embedded release commit were verified.
  `current` and the running engine executable both resolve to `a877a79`.
  Local release tag: `prod-20261024-a877a79`.
- **Cutover:** no nonterminal intents, unfinished attempts, open cases or fuse
  existed before stopping the old engine or during the stopped-state recheck.
  The new engine started at 11:55:48 CST. No fuse was cleared or manually created,
  no recovery record was rewritten, and no test/canary order was submitted.
- **Verification:** 672 local Rust tests, all-target Clippy, independent dual
  review and pre/post-merge CI passed before deployment. The new process passed
  startup identity binding, connected WS and advanced both REST cursors. One
  engine process, no automatic restart, no open cases or queue backlog were
  observed. This validates startup and feed progress, not new live-fill behavior.
- **Preserved state:** trading-config and public-environment checksums match;
  lane count remains 3 and schema remains 26. Notifier script checksum and
  notifier/sampler processes are unchanged. Previous release is retained.
- **Migration/backup:** no migration. Two consistent, integrity-checked mode-0600
  backups labeled `pre-architecture-a877a79` and `pre-architecture-cutover` remain
  in the private backup directory on the host.

## a2e908b — 2026-10-20 15:52 (trading remains paused)

- **Source:** PR #8 merged the reviewed unresolved-outcome guard and previously
  approved operations tooling. Every PR CI job and the post-merge main CI
  passed. The archived main commit has the same source tree as the reviewed
  and tested feature head; test/fix history was preserved.
- **Fix:** reject unsupported outcome indices at the shared WS/REST boundary
  before durable event/queue writes. Valid canonical keys, price precision,
  sizing, policy and order forms are unchanged. No new runtime network call.
- **Build/install:** native Linux all-features locked release build completed
  in 10m 09s; ten required ELF binaries were verified before atomically switching
  `current`. The compiled guard and embedded commit were checked. Local release
  tag: `prod-20261020-a2e908b`.
- **Pause preserved:** deployment was explicitly authorized, resuming was not.
  The engine service was not started or restarted, and its existing pause
  reason was retained. The newly installed read-only `persistent_control status`
  confirmed it is paused. No live submission or canary was attempted.
- **State checks:** fingerprints of every database table matched before/after
  installation. The trading-configuration and notifier-script checksums also
  matched; notifier and sampler kept their existing processes. No unfinished
  attempts, queue backlog or open cases. Persisted lane count stays 3.
- **Verification boundary:** local 670 Rust tests, 43 Python tests, all-target
  Clippy, dual independent review and Linux CI passed. This is verified paused
  installation, not evidence of post-deploy live fills. Existing duplicate fills
  and holdings are unchanged; legitimate-index conflicts remain outside this
  specific sentinel fix.
- **Migration/backup:** no migration, schema remains 26. Consistent,
  integrity-checked mode-0600 backup labeled `pre-outcome-guard-release` retained.

## Operations only: duplicate-signal pause — 2026-10-20 15:23

- **Owner action:** explicitly requested pausing and repairing duplicate WS/REST
  signals. `persistent_control pause` closed admission and the runner exited
  with the expected fuse status 21. No unfinished attempts or open cases
  remained; the fuse is retained and trading stays paused.
- **Cause:** outcome index 999 on some REST observations split the canonical
  identity from the same fill's valid WS index. Source code now rejects
  unresolved/unsupported indices before any event/queue write. The red-first
  regression demonstrated the additional submit on the old code and no extra
  submit with the guard. Local verification: 670 Rust tests, 43 Python tests,
  all-target Clippy, and two independent reviews pass.
- **At the pause:** the installed binary was still `10fc66e`; the repair had not
  yet been installed, pushed or merged. No automatic resume is authorized. Persisted
  lane count remains 3; no policy, reservation, receipt or lot was rewritten,
  and no corrective sale was submitted.
- **Backup:** a consistent, integrity-checked mode-0600 schema-26 snapshot
  labeled `duplicate-signal-paused` is retained on the production host.

## Configuration only: three lanes — 2026-10-20 14:57

- **Authorization:** the owner explicitly approved production database/service
  operations for this switch and requested three lanes. The existing `10fc66e`
  binary was not replaced; this is one engine with three internal lanes, not
  three processes. Shard algorithm/version remain `hash_mod_lane_count` / 1.
- **Change:** persisted `execution_schedule.lane_count` 1 → 3. Shares, pricing,
  policy/budgets and the trading-configuration file were unchanged. No schema
  migration. Notifier and sampler processes were not restarted.
- **Procedure:** made a consistent pre-pause backup, administratively paused
  admission, waited for runner exit, stopped the service, and rechecked that
  all intents/attempts were terminal with no queue or open cases. Only that
  operation's administrative pause was resumed. The reviewed offline operator
  took the engine lock, created an integrity-checked mode-0600 backup, then
  updated the schedule in one transaction. Fingerprints of every other table
  were identical before restart; neither lots nor financial history changed.
- **Verification:** engine restarted at 14:57:38 CST, active/running with one
  process and no automatic restart. Binary and trading-config checksums matched
  their pre-switch values. WS connected, both REST cursors advanced, and there
  were no new open cases, fuse or queue backlog. The initial window had no new
  order, so this proves activation/startup, not measured live three-lane overlap
  or a latency gain.
- **Local gate:** 16 offline operator tests (including live-lock/symlink-lock
  rejection, unresolved work, WAL-backed financial-table preservation, failed
  backup publication, rollback and replay), 27 notifier tests, all 668 locked
  all-features Rust tests and all-target Clippy pass. Two independent reviewers
  approved the corrected operator. No new dependency, vendor or execution-path
  code change.
- **Recovery:** backups labeled `pre-three-lanes` and `pre-three-lanes-locked`
  retained on the host. To return to one lane, drain again and use the operator
  with expected count 3 and target 1; never restore a backup over later trades.

## Notifier only: 405c532 — 2026-10-19 02:02 (`codex/notify-execution-reasons`)

- **REST participation:** cards use durable queue/intent evidence instead of treating every REST event as audit-only. Currently record-only observations can still be summarized; participating signals stay individual. This does not promise execution or infer expiry from missing work.
- **Copy refusal details:** distinguish leader/account rolling limits, single-order principal caps, collateral shortages, market minimum shares/value, same-direction duplicates and stale signals. Recorded limit amounts show required, remaining and shortfall; individual account-budget refusals are no longer intentionally suppressed. Existing global sending cap remains.
- **Context:** outcome cards include market, direction, WS/REST provenance and market links. Safe REST Activity Debug parsing and field-level fallback preserve metadata when WS fields are missing. Unknown reasons and unavailable amounts are not guessed.
- **Verification:** 27 Python tests, 668 locked all-features Rust tests, all-target Clippy, dual independent final review and PR #6 CI pass. Local final Rust verification bypassed the system proxy for loopback mock servers. Read-only production previews recovered market metadata for 50 recent events and 15 outcomes; no test messages were sent.
- **Deployment:** only the notifier script and its identical unit were installed, then `polycopy-engine-notify` was restarted. Script checksums match. Existing notification cursor was retained. The trading engine remains on `10fc66e`, with the same process and configuration; no database migration. Previous notifier script retained as `notify.py.before-405c532`. Component tag: `prod-notify-20261019-405c532`.

## 10fc66e — 2026-10-18 23:42 (`codex/gtd-pool-progress`)

- **GTD database progress:** bounded poll workers run independently of scheduler database waits. An abort-on-drop guard cancels pending poll workers when the scheduler exits. Replaces deployed `0ecd736`; the source tree matches merge `acf6edb` (PR #4).
- **Verification:** 668 locked all-features tests, all-target Clippy with warnings denied, independent dual review and PR CI passed. Native Linux release build completed in 9m 38s; the running executable resolves to this release.
- **Recovery before resuming:** the initial restart encountered an expired GTD whose live order endpoint returned 404. Complete unfiltered authenticated history identified confirmed maker fills for all four crash-left GTDs. Existing operator commands accounted each exact order, finalized its attempt and closed its case; no order was resubmitted. All four intents are completed, with no open cases or uncertain submissions before the fuse was resumed and the engine restarted at 23:42.
- **Backup:** consistent, integrity-checked `pre-gtd-pool-fix` backup before deployment and recovery.
- **Migration:** none; existing schema version 26 retained. Trading configuration checksum and lane count (1) unchanged. Notifier and book sampler were not restarted.

## 854e5f0 — 2026-10-10 23:36 (`release/runner-drain`)

- **Runner drains queued hot work:** after a round that executed a hot intent, the runner starts the next round at once if other work is queued and the executed intent has left the queue.
  - Execution stays strictly serial, one intent per round.
  - Every round still re-checks the fuse and the WS gate, and reads collateral fresh.
  - Back-to-back rounds are capped at 20.
  - Accepted-GTD polls keep a one-per-tick cadence while the queue drains.
  - Baseline before this release: `tick_wait` p90 1111 ms, p95 2129 ms, max 4271 ms (7 days, 175 BUY intents).
- **Docs:** `@docs/OPERATIONS.md` — “Operations” lists the owner's production commands.
- **Migration:** none.

## 5b15319 — 2026-10-10 17:48 (`release/reliability`)

- **Reliability batch (review H1–H4, M1, M2, M5):**
  - the decision deadline is re-checked with a fresh clock just before every submit marker;
  - a crash-left `submitting` attempt is recoverable through `persistent_control reconcile-uncertain`, query-first and never resubmitted;
  - startup refuses when the credential's signer, funder or signature type differ from the DB account;
  - `persistent_control` takes the engine lock before migrating, and `status` and `dump-trades` open read-only;
  - `pause` and `resume` work without migrating.
- **GTD zero fill:** a venue-confirmed cancelled or expired GTD with zero matched releases its budget reservation at once. A filled-class status with zero matched opens an `unknown_submission` case instead.
- **SELL sizing:** subtracts only in-flight SELL reservations.
- **Operational change:** `persistent_control status` no longer migrates. Every command other than `status`, `dump-trades`, `pause` and `resume` needs the engine stopped.
- **Migration:** none.
- **Deploy note:** the first restart's ssh was dropped before it ran, so it was repeated.

## 81a19b8 — 2026-10-10 17:10 (`release/sell-canary`)

- **Sells on the market tick:** sells are priced on the market tick through the same bounded resolver as ratio buys. A sub-cent sell is no longer lifted above the bids once the leader's `min_price` is 0.001.
- **Canary:** `canary_probe` gains `POLYCOPY_CANARY_BUY_FORM=usdc|shares` (share-capped FAK experiment). Worst-case spend is hard-capped at 5 USDC, and the duplicate submission is refused for the shares form.
- **CI:** the credential-policy step names the book sampler as the one credential-free unit.
- **Migration:** none.
- **Deploy note:** the ssh session dropped mid-build. The detached `cargo build` still finished. The binaries were verified (all ten required, plus the embedded commit), and `current` was switched by hand with the script's own `ln`/`mv`.

## d2a1e60 — 2026-10-10 05:00 (`release/market-tick`)

- **Ratio FAK buys on the market tick:** prices follow the venue's market tick (0.001 on `btc-updown-5m`), not whole cents. Only the USDC budget is cent-rounded, and the order always uses the USDC-budget form.
- **Price band floor:** `min_price` may go down to 0.001.
- **Fallback GTD:** shrinks its shares to fit the original FAK budget (for example, a capped 84 @ 0.63 rests 15.87 sh).
- **Cold tick cache:** a lookup bounded to 500 ms before rejecting.
- **Migration:** none.

## 0ce6279 — 2026-10-10 03:59 (`release/per-order-cap`)

- **Per-order cap:** the hidden 10 USDC code constant is removed. `runtime.max_order_notional_usdc` is the only per-order limit, bounded by the account rolling budget. The panel warns when any per-order cap more than doubles in one edit.
- **Docs:** current-state `AGENTS.md`, `RELEASES.md`, `docs/STATUS.md` (historical path; current work is in [`@PLAN.md` · Current work](PLAN.md#current-work)).
- **CI:** the isolated systemd unit check passes again (placeholders for `book_sampler` and `python3`, host target units copied into the isolated root).
- **Migration:** none.

## 23211e6 — 2026-10-09 12:55 (`release/fak-ratio-fees`)

- **Ratio FAK sizing:** the budget is computed at the leader's price, not at leader + tolerance. At penny prices this stops 2–4× over-sizing.
- **Taker fees:** reserved before submit at the worst case; reservations are finalised at actual principal + fee.
- **Caps:** per-order caps bound the principal only (owner option B). The collateral check and the rolling budgets include fees.
- **Recovery:**
  - operator recovery of a FAK BUY uses the real USDC principal;
  - query-first recovery of a FAK BUY without a known principal opens a case.
- **Notify:** Chinese text for the taker-fee rejection.
- **Migration:** **0022** `taker_fee_reservations` (nullable columns on `copy_intents`), with a backup beforehand (`pre-0022`).

## 9e6e4a1 — 2026-10-08 15:24 (`release/fak-fallback-retry`)

- **FAK-first fallback GTD:** priced from the live book (`min(leader, best_ask − tick)`). A crossed fallback is retried as a GTD, never as a second FAK (intent 1283).
- **Backup script:** `deploy/backup-db.sh` uses Python's sqlite3 backup and fails loudly.
- **Notify:** Chinese text for the fallback rejection reasons.
- **Migration:** none.

## c253e2a — 2026-10-08 ~01:45 (`release/maker-price-floor`)

- **Maker price floor:** per-leader `maker_floor_below_leader` / `maker_floor_mode` (shadow or enforce), for maker-only leaders.
- **Panel and notify:** the panel shows the floor and requires an explicit mode; Feishu shows the floor rejection in Chinese.
- **Migration:** **0021** `maker_price_floor`. It was applied by `persistent_control status` before the panel was opened; the panel cannot migrate.

**Config after deploy:**
- 01:58: leader 2 ratio 0.2, floor 0.015 `enforce`.
- 02:02: owner pause fuse cleared, trading resumed.
- 02:19: leader 3 enabled.
- 02:28: leader 4 added (ratio 0.2, FAK-first, sells followed).
- 11:50: leader 4 rolling budget 100 / 10 min.
- 12:25: leader 4 signal age and decision window 5 s.

## 43acbf4 — 2026-10-07 ~03:55 (`release/gtd-recovery-723`)

- **GTD recovered fills:** require expiry + 30 min before recovery may finalise.
- **New command:** `persistent_control reconcile-gtd-chain-historical-fill`, which repairs a wrong historical no-fill from two-RPC chain evidence. It was used once, for intent 723 / attempt 537 (case 12).
- **Partial fills:** a finalised partial fill no longer holds collateral headroom.
- **Migration:** none.

## d75cd44 — 2026-10-02 (`release/order-latency-2`)

- **Latency round 2:** cached maker markets, book read overlapped with sizing, immediate crossing retry.

## da69e1d — 2026-10-01 21:29 (`release/order-latency`)

- **Latency round 1:** wake-up on ingest, hot path first, one balance snapshot, warmed metadata.

## ac74276 — 2026-09-30 (`release/ratio-fak`)

- **Ratio sizing on the FAK path.**

## 101d6cb — 2026-09-30 (`release/account-budget-notify`)

- **Budget exhaustion:** an exhausted account budget skips signals instead of halting the engine.
- **Ops panel and notifier:** the panel budget line and the Feishu notifier.

## Book sampler: c0cd23d — 2026-09-26 22:43

- **Separate unit:** `polycopy-engine-book-sampler` still runs from this release directory. Keep it when pruning old releases.
- **Migration:** **0020** `intent_book_snapshots`.
