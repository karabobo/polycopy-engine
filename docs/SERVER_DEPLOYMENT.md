# Server deployment

## Purpose and scope

项目支持多服务器独立部署，每个部署使用各自的配置、账本、服务及版本目录。
目前已核验：`47.238.228.42`（`ali-47`）已按用户要求暂停并停止引擎；`8.220.180.39` 已部署 `6571a61`，新账本使用原账户，两名指定 Leader 配置保留，2026-11-03 16:42 CST 本地构建部署，REST v2 回填和运行已恢复。
主机与命令目标见 `@docs/OPERATIONS.md` — “服务器与命令目标”，核验记录见
`@RELEASES.md` — “47.238.228.42 暂停运行待滑点修复部署 — 2026-11-03 13:10 CST”和
“8.220.180.39 REST v2 修复部署 — 2026-11-03 16:42 CST”。
本页现有 `deploy/` 远程脚本仍固定连接服务器 `8.220.180.39`。

Each deployment runs on its selected execution server. Local development
uses offline tests; read-only diagnosis and production operations follow
[`@AGENTS.md` · 安全与操作权限](../AGENTS.md#安全与操作权限). Persistent execution starts according to its
explicit runtime configuration.

The repository contains a bounded copy-execution binary, including a real
`submit_exact_envelope` adapter. It refuses to write unless its runtime
configuration is present, and the systemd unit is static. Do not create an
automatic timer for copy execution.

## Layout and ownership

Production paths on the execution server's local block storage:

```text
/opt/polycopy-engine/
  releases/<immutable-git-commit>/   verified binaries and checksum manifest
  current -> releases/<commit>       atomically selected release
/etc/polycopy-engine/                root-only configuration; never in Git
/var/lib/polycopy-engine/             future SQLite database and lock file
/var/log/polycopy-engine/             future non-secret operational logs
```

The database must never be stored on NFS, SMB, a shared folder, or another
host. Only one copy-engine process may use it; the database-side `EngineLock`
is an additional guard, not a substitute for one systemd owner.

Runtime services run as the fixed unprivileged `polycopy-engine` system
account. Only `/var/lib/polycopy-engine` and `/var/log/polycopy-engine` are
owned by that account. `/etc/polycopy-engine` and its credential sources stay
`root:root` mode `0700`/`0600`: PID 1 reads them and supplies a per-service
private credential through `LoadCredential`, so the runtime process never
needs read access to the source secrets.

## Release procedure

生产发布在本地构建 Linux x86-64 程序；服务器不编译源码，也不需要 Rust 工具链。
从通过 CI 并合并 main 的提交导出源码，使用 `deploy/local-linux-build.sh`
生成完整发布包，再上传到选定服务器的新版本目录。

命令、构建依赖、目标选择、校验和及启动核验步骤统一见
`@docs/OPERATIONS.md` — “Deploy a release”和“Local Linux artifact upload (FUND-10)”。
上传不会切换版本或启动服务；校验通过后再原子切换 `current`，核验配置及资金缓存，
并保持部署前的运行或暂停状态。各服务器使用各自的配置、账本和备份。

`deploy/bootstrap-rust-toolchain.sh` 与 `deploy/remote-release.sh` 保留为
固定指向 `8.220.180.39` 的旧远程构建工具，不用于当前发布流程。

## Read-only GHOST unit

After a verified release has been uploaded, install the intentionally
disabled unit:

```sh
deploy/install-ghost-unit.sh
```

This only installs `polycopy-engine-ghost.service`, reloads systemd metadata,
and creates root-only empty configuration/state directories. It refuses to
overwrite a pre-existing unit. It never creates a configuration or credential
file and never starts or enables the unit.

Before a manual GHOST run, create the following two files on the server,
each with root-only mode `0600`. Do not paste any private key, L2
secret, passphrase, signed order, or full wallet address into chat, Git, shell
history, or deployment logs.

`/etc/polycopy-engine/ghost-public.env` contains only non-secret runtime
settings: signature type, optional funder address, timestamp, collateral, and
expected token balances. It is loaded with `EnvironmentFile`.

`/etc/polycopy-engine/credentials/ghost-secrets.env` contains only the signing
key plus an optional complete set of existing L2 fields. It is supplied via
systemd `LoadCredential`, so the process reads the service-private credential
file through `CREDENTIALS_DIRECTORY`; none of its values become systemd
environment variables. The GHOST process rejects snapshot or other runtime
values in this credential file. Leaving the three L2 values out keeps the
derive-only existing-credential path.

Run GHOST manually only after the snapshot is ready:

```sh
systemctl start polycopy-engine-ghost.service
systemctl status --no-pager polycopy-engine-ghost.service
journalctl -u polycopy-engine-ghost.service --since '-10 min' --no-pager
```

The unit has no `[Install]` section; its systemd state is `static`.

## Disabled execution and GHOST operations

After a release, `deploy/install-production-units.sh` may install the static
copy unit and the disabled GHOST timer. It refuses to replace an existing unit,
never creates either configuration file, never creates credentials, and never
starts or enables anything. See
[`@docs/LIVE_PROGRESSION_RUNBOOK.md` · Persistent execution and optional live-progression runbook](LIVE_PROGRESSION_RUNBOOK.md#persistent-execution-and-optional-live-progression-runbook) for runtime configuration and diagnostics.

The copy unit reads public, non-secret bounds from
`/etc/polycopy-engine/copy-public.env` and signing/L2 material only through
`LoadCredential=polycopy-copy-secrets`. In its bounded-progression mode it
requires exactly one enabled leader, exactly one attempted order per process,
and a per-order maximum no greater than 5 USDC. Schedule mismatches and open
reconciliation cases block execution. A connected WS or a recently successful
REST supervisor can admit ledger work; one failed source does not stop its
healthy sibling. If neither source is healthy, admission pauses. See
`@docs/DUAL_ACTIVITY_EXECUTION.md` — “Availability and rollout”.

The persistent runner is a separate static unit,
`polycopy-engine-persistent.service`, using
`/etc/polycopy-engine/persistent-public.env`. Its database runtime configuration must be initialized before startup;
see `@docs/LIVE_PROGRESSION_RUNBOOK.md` — “Persistent runtime configuration”. The service is restartable only
for transient crashes; systemd is configured not to restart after lock,
configuration, fuse, recovery, or rolling-budget safe-stop exit codes.

旧远程构建及单元安装脚本固定使用 SSH 别名 `aliyun-8-220-180-39`，
设置其他 `POLYCOPY_DEPLOY_HOST` 会被拒绝。本地构建产物的多服务器上传使用
`@docs/OPERATIONS.md` — “Local Linux artifact upload (FUND-10)”中的显式目标命令。

## Phase 0.5 signing dry run

The server also supports one manually started, static canary unit. Its default
path authenticates, constructs an FAK order, signs it twice, and records the
locally precomputed order ID. It makes no `POST /order` call. Install it after
a release with:

```sh
deploy/install-canary-unit.sh
```

Create `/etc/polycopy-engine/canary-public.env` as root with mode `0600`. It
contains only the wallet mode, funder, one currently tradable outcome token,
FAK fields, an artifact directory, and a unique label. Do not set either
`POLYCOPY_CANARY_CONFIRM_SUBMIT` or
`POLYCOPY_CANARY_CONFIRM_DUPLICATE` for a dry run. The existing root-only
`ghost-secrets.env` is loaded as a service-private systemd credential; the
canary process accepts only signing/L2 fields from it.

Run and inspect the dry run:

```sh
systemctl start polycopy-engine-canary.service
systemctl status --no-pager polycopy-engine-canary.service
journalctl -u polycopy-engine-canary.service --since '-10 min' --no-pager
```

Success must explicitly include `DRY RUN: no order was submitted to
Polymarket.` plus a byte-identical-signature result and an expected order ID.
The unit has no `[Install]` section, so it cannot be enabled as a timer. A
successful signing dry run is optional diagnostic evidence; it does not alter
persistent-service configuration.

## Evidence, backups, and operation

Keep production canary artifacts and the SQLite database in protected runtime
storage with access restricted to the required operator and service accounts.
Retain backups separately as needed. Before each migration or release promotion,
make a timestamped, SQLite-consistent backup using SQLite's `.backup` command; verify
the copied database opens and run an integrity check before relying on it.
Do not copy a live WAL database with a plain file copy.

Canary artifacts, GHOST records, verified SQLite backups, and historical replay
results are retained as operational evidence.

Any query failure, uncertain submission, balance mismatch, or unresolved
reconciliation case freezes the affected account/token. It is never repaired
by restarting a service or by automatic resubmission.

## 2026-11-03 信号源只读核验

16:03–16:06 CST 核验 8.220.180.39：引擎与飞书通知均 active/running，未暂停、自动重启 0；规划队列、活动等待任务、非终态订单、未关闭对账事项、非零意图预留及未覆盖支出均为 0，现金缓存持续刷新。

REST 回填并不正常：两名 Leader 的 `/activity` 返回 `410 Gone / Data API v1 has been retired`。本次保留日志中首条明确 410 为 12:35:59 CST，最近 30 分钟合计 60 次失败；回填游标未推进。此前仅凭进程存活和回填日志输出认定整体正常不成立。

三条 WS 连接有新数据与 pong，无队列丢弃，但本进程 watched_frames/enqueued 均为 0。只读 curl 查询 `/v2/activity` 两个地址均 HTTP 200，返回钱包匹配；最新交易为 Leader2（内部 4）12:40:37 CST、Leader1（内部 5）05:46:07 CST，均早于 13:20 部署。因此部署后无新意图与查询到的最新交易时间一致，尚无证据证明部署后漏单。Gamma 预热另有请求失败，需继续定位。

[官方 v2 文档](https://docs.polymarket.com/api-reference/data-api/overview)要求适配 data/pagination 响应封装、字段及游标分页，不能只替换地址。后续应迁移 REST，并补充信号源退化告警；现有进程存活告警未覆盖此故障。本轮只读诊断，未修改生产服务、策略或账本。


OPS-09 本地修复：回填改读 v2 envelope 与 snake_case 字段，以不透明 cursor 翻页；不再依靠短页判断结束。保留既有窗口暂存、去重及信号有效期，未知/不一致分页拒绝推进完成游标。飞书新增回填落后与恢复提醒。生产部署结果另见 RELEASES。

16:42 CST 已部署 `6571a61`；恢复后两名 Leader 的完成游标追上当前时间，11 条历史信号按时效拒绝，未增加订单。告警脚本更新且通知游标保留。验证数据见 `@RELEASES.md` — “8.220.180.39 REST v2 修复部署 — 2026-11-03 16:42 CST”。
